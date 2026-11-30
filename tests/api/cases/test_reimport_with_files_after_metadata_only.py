# Part of Knowledge Commons Works
# Copyright (C) 2024-2026 MESH Research
#
# KCWorks is free software; you can redistribute it and/or modify it
# under the terms of the MIT License; see LICENSE file for more details.

"""Re-import with files after metadata-only draft or published record."""

from __future__ import annotations

import copy

from flask_login import login_user
from invenio_access.permissions import authenticated_user, system_identity
from invenio_access.utils import get_identity
from invenio_rdm_records.proxies import current_rdm_records_service as records_service
from invenio_rdm_records.records.api import RDMDraft, RDMRecord
from invenio_search.proxies import current_search_client

from invenio_record_importer_kcworks.record_loader import RecordLoader
from invenio_record_importer_kcworks.services.records import RecordsHelper
from invenio_record_importer_kcworks.types import FileData
from tests.helpers.sample_records import sample_metadata_journal_article_pdf


def _refresh_draft_search() -> None:
    """Make newly created drafts visible to DOI / source-id lookup."""
    RDMDraft.index.refresh()
    current_search_client.indices.refresh(index="*rdm*")


def _refresh_record_search() -> None:
    """Make newly published records visible to DOI / source-id lookup."""
    RDMRecord.index.refresh()
    current_search_client.indices.refresh(index="*rdmrecords*")


def _build_metadata_only_payload(*, import_recid: str, doi: str) -> dict:
    """Return import metadata with files disabled and stable identifiers."""
    metadata_in = copy.deepcopy(sample_metadata_journal_article_pdf)
    metadata_in["files"] = {"enabled": False}
    metadata_in["metadata"]["identifiers"] = [
        {"identifier": import_recid, "scheme": "import-recid"},
    ]
    metadata_in["pids"] = {
        "doi": {
            "client": "datacite",
            "identifier": doi,
            "provider": "datacite",
        }
    }
    metadata_in["access"] = {"record": "public", "files": "public"}
    metadata_in["parent"] = {
        "access": {"owned_by": [{"email": "test@example.com"}]},
    }
    return metadata_in


def _build_with_files_payload(
    *,
    file_key: str,
    file_size: int,
    import_recid: str,
    doi: str,
) -> dict:
    """Return the same identifiers with files enabled and one file entry."""
    metadata_in = _build_metadata_only_payload(import_recid=import_recid, doi=doi)
    metadata_in["files"] = {
        "enabled": True,
        "entries": {
            file_key: {
                "key": file_key,
                "mimetype": "application/pdf",
                "size": file_size,
            }
        },
    }
    return metadata_in


def _file_data(path, *, key: str) -> FileData:
    """Build a `FileData` whose stream reads from `path`.

    Returns:
        A `FileData` with `filename` set to `key` for entry matching.
    """
    return FileData(
        filename=key,
        stream=open(path, "rb"),
        content_type="application/pdf",
        mimetype="application/pdf",
        mimetype_params={},
    )


def test_reimport_with_files_after_metadata_only(
    db,
    running_app,
    search_clear,
    minimal_community_factory,
    user_factory,
    mock_send_remote_api_update_fixture,
    celery_worker,
    mailbox,
    test_sample_files_folder,
    reindex_resource_types,
    reindex_date_types,
):
    """Test the ability to properly add files to a metadata record.

    This is an edge case that can arise when we need to update a record
    that was originally imported (or a draft that was originally created)
    as metadata-only, but for which we now want to upload files.
    """
    test_import_recid = "same-id"
    doi = "10.17613/reimport-metadata-only-then-files"
    file_key = "sample.pdf"
    file_path = test_sample_files_folder / file_key
    file_size = file_path.stat().st_size

    u = user_factory(email="test@example.com", token=True, oauth_id=None)
    user_id = u.user.id
    identity = get_identity(u.user)
    identity.provides.add(authenticated_user)
    login_user(u.user)

    # create a sample community for the import and get its id
    community = minimal_community_factory(owner=user_id, slug="neh").to_dict()

    # create import metadata for metadata-only record
    # ensure it has the same import-recid identifier
    metadata_only = _build_metadata_only_payload(
        import_recid=test_import_recid,
        doi=doi,
    )

    # create the draft (unpublished, metadata-only — not a full import/publish)
    created = RecordsHelper().create_invenio_record(
        {
            "access": metadata_only["access"],
            "custom_fields": metadata_only.get("custom_fields", {}),
            "metadata": metadata_only["metadata"],
            "pids": metadata_only["pids"],
            "files": {"enabled": False},
        },
        no_updates=False,
    )
    assert created["status"] == "new_record"
    draft_id = created["record_data"]["id"]
    draft = records_service.read_draft(system_identity, id_=draft_id).to_dict()
    assert draft["is_published"] is False
    assert draft["is_draft"] is True
    assert draft["files"]["enabled"] is False
    assert draft["access"]["status"] == "metadata-only"
    assert draft["files"]["entries"] == {}

    _refresh_draft_search()

    # update a copy of the same metadata payload with files entries
    metadata_with_files = _build_with_files_payload(
        file_key=file_key,
        file_size=file_size,
        import_recid=test_import_recid,
        doi=doi,
    )

    # instantiate the record loader and load (import) the record
    # again using the updated payload and files from our sample files.
    # Use the sample community.
    upload = _file_data(file_path, key=file_key)
    try:
        second = RecordLoader(user_id=user_id, community_id=community["id"]).load(
            index=0,
            import_data=copy.deepcopy(metadata_with_files),
            files=[upload],
            notify_record_owners=False,
        )
    finally:
        upload.stream.close()

    # assert the success messages in the output
    assert second.errors == []
    assert second.status in (
        "updated_published",
        "updated_draft",
        "new_record",
        "unchanged_existing_draft",
        "unchanged_existing_published",
    )
    assert file_key in second.uploaded_files
    assert second.uploaded_files[file_key]["status"] == "uploaded"
    assert second.uploaded_files[file_key]["messages"] == []

    _refresh_record_search()

    # check for the published record using the rdmrecords service read
    published = records_service.read(system_identity, id_=draft_id).to_dict()
    assert published["is_published"] is True
    assert published["deletion_status"]["is_deleted"] is False
    assert published["files"]["enabled"] is True
    assert published["access"]["status"] != "metadata-only"
    assert file_key in published["files"]["entries"]
    assert published["files"]["entries"][file_key]["size"] == file_size


def test_reimport_with_files_after_published_metadata_only(
    db,
    running_app,
    search_clear,
    minimal_community_factory,
    user_factory,
    mock_send_remote_api_update_fixture,
    celery_worker,
    mailbox,
    test_sample_files_folder,
    reindex_resource_types,
    reindex_date_types,
):
    """Add files to a published metadata-only record without sync 403.

    Covers the post-upload published `files.sync` path: published still has
    `files.enabled` False, so sync must be skipped until publish brings files
    over from the draft.
    """
    test_import_recid = "published-meta-only-then-files"
    doi = "10.17613/reimport-published-metadata-only-then-files"
    file_key = "sample.pdf"
    file_path = test_sample_files_folder / file_key
    file_size = file_path.stat().st_size

    u = user_factory(email="test@example.com", token=True, oauth_id=None)
    user_id = u.user.id
    identity = get_identity(u.user)
    identity.provides.add(authenticated_user)
    login_user(u.user)

    community = minimal_community_factory(owner=user_id, slug="neh").to_dict()

    metadata_only = _build_metadata_only_payload(
        import_recid=test_import_recid,
        doi=doi,
    )

    # Full import: publish a metadata-only record into the community
    first = RecordLoader(user_id=user_id, community_id=community["id"]).load(
        index=0,
        import_data=copy.deepcopy(metadata_only),
        files=[],
        notify_record_owners=False,
    )
    assert first.status == "new_record"
    assert first.errors == []
    record_id = first.record_created["record_data"]["id"]

    published_meta_only = records_service.read(system_identity, id_=record_id).to_dict()
    assert published_meta_only["is_published"] is True
    assert published_meta_only["files"]["enabled"] is False
    assert published_meta_only["access"]["status"] == "metadata-only"
    assert published_meta_only["files"]["entries"] == {}

    _refresh_record_search()

    metadata_with_files = _build_with_files_payload(
        file_key=file_key,
        file_size=file_size,
        import_recid=test_import_recid,
        doi=doi,
    )
    upload = _file_data(file_path, key=file_key)
    try:
        second = RecordLoader(user_id=user_id, community_id=community["id"]).load(
            index=0,
            import_data=copy.deepcopy(metadata_with_files),
            files=[upload],
            notify_record_owners=False,
        )
    finally:
        upload.stream.close()

    assert second.errors == []
    assert second.status in (
        "updated_published",
        "updated_draft",
        "unchanged_existing_published",
    )
    assert file_key in second.uploaded_files
    assert second.uploaded_files[file_key]["status"] == "uploaded"
    assert second.uploaded_files[file_key]["messages"] == []

    _refresh_record_search()

    published = records_service.read(system_identity, id_=record_id).to_dict()
    assert published["is_published"] is True
    assert published["deletion_status"]["is_deleted"] is False
    assert published["files"]["enabled"] is True
    assert published["access"]["status"] != "metadata-only"
    assert file_key in published["files"]["entries"]
    assert published["files"]["entries"][file_key]["size"] == file_size
