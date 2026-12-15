# Part of Knowledge Commons Works
# Copyright (C) 2024-2026 MESH Research
#
# KCWorks is free software; you can redistribute it and/or modify it
# under the terms of the MIT License; see LICENSE file for more details.

"""Re-import of records with an active embargo through the record loader."""

import copy

from flask_login import login_user
from invenio_access.permissions import authenticated_user, system_identity
from invenio_access.utils import get_identity
from invenio_rdm_records.proxies import current_rdm_records_service as records_service
from invenio_rdm_records.records.api import RDMDraft, RDMRecord
from invenio_search.proxies import current_search_client

from invenio_record_importer_kcworks.record_loader import RecordLoader
from tests.fixtures.records import TestRecordMetadata
from tests.helpers.sample_records import sample_metadata_journal_article_pdf

IMPORT_RECID = "embargo-reimport-1"


def _refresh_search() -> None:
    """Make drafts and published records visible to DOI / source-id lookup."""
    RDMDraft.index.refresh()
    RDMRecord.index.refresh()
    current_search_client.indices.refresh(index="*rdm*")


def _build_embargoed_metadata(
    record_metadata, *, until: str, doi: str
) -> TestRecordMetadata:
    """Return metadata-only import data with an active embargo until `until`.

    Args:
        record_metadata: The `record_metadata` fixture factory.
        until: The embargo end date (ISO date string).
        doi: The DOI to assign to the record.

    Returns:
        The test metadata object; pass its `metadata_in` to the loader.
    """
    test_metadata = record_metadata(metadata_in=sample_metadata_journal_article_pdf)
    test_metadata.update_metadata({
        "files": {"enabled": False},
        "metadata|identifiers": [
            {"identifier": IMPORT_RECID, "scheme": "import-recid"},
        ],
        "pids": {
            "doi": {
                "client": "datacite",
                "identifier": doi,
                "provider": "datacite",
            }
        },
        "access": {
            "record": "public",
            "files": "restricted",
            "embargo": {"active": True, "reason": None, "until": until},
        },
        "parent": {
            "access": {"owned_by": [{"email": "test@example.com"}]},
        },
    })
    return test_metadata


def _load(community_id: str, user_id: int, payload: dict):
    """Import one record through the record loader.

    Returns:
        The `LoaderResult` for the import.
    """
    return RecordLoader(user_id=user_id, community_id=community_id).load(
        index=0,
        import_data=copy.deepcopy(payload),
        notify_record_owners=False,
    )


def _setup_user_and_community(user_factory, minimal_community_factory):
    """Create the owning user, log them in, and create the target community.

    Returns:
        A tuple of (user_id, community dict).
    """
    u = user_factory(email="test@example.com", token=True, oauth_id=None)
    user_id = u.user.id
    identity = get_identity(u.user)
    identity.provides.add(authenticated_user)
    login_user(u.user)
    community = minimal_community_factory(owner=user_id, slug="neh").to_dict()
    return user_id, community


def test_reimport_identical_embargo_is_unchanged(
    db,
    running_app,
    search_clear,
    minimal_community_factory,
    user_factory,
    record_metadata,
    mock_send_remote_api_update_fixture,
    celery_worker,
    mailbox,
    reindex_resource_types,
    reindex_date_types,
):
    """Re-importing identical embargoed metadata should report no change.

    This is the baseline: the existing record is matched by DOI and the
    metadata compares equal, so the loader reports an `unchanged_existing_*`
    status with no errors.
    """
    doi = "10.17613/reimport-embargo-identical"
    user_id, community = _setup_user_and_community(
        user_factory, minimal_community_factory
    )
    test_metadata = _build_embargoed_metadata(
        record_metadata, until="2030-11-25", doi=doi
    )

    first = _load(community["id"], user_id, test_metadata.metadata_in)
    assert first.errors == []
    assert first.status == "new_record"
    _refresh_search()

    second = _load(community["id"], user_id, test_metadata.metadata_in)
    assert second.errors == []
    assert second.status in (
        "unchanged_existing_published",
        "unchanged_existing_draft",
    )

    record_id = first.record_created["record_data"]["id"]
    published = records_service.read(system_identity, id_=record_id).to_dict()
    assert published["access"]["embargo"]["active"] is True
    assert published["access"]["embargo"]["until"] == "2030-11-25"


def test_reimport_changed_embargo_date_is_applied(
    db,
    running_app,
    search_clear,
    minimal_community_factory,
    user_factory,
    record_metadata,
    mock_send_remote_api_update_fixture,
    celery_worker,
    mailbox,
    reindex_resource_types,
    reindex_date_types,
):
    """Re-importing with a new embargo end date should update the record.

    The embargo is still active in both imports; only the `until` date
    changes. The record is already in the community, so the community step
    does not publish; the loader must publish the updated edit draft itself
    or the new date stays in an unpublished draft.
    """
    doi = "10.17613/reimport-embargo-date-change"
    user_id, community = _setup_user_and_community(
        user_factory, minimal_community_factory
    )
    test_metadata = _build_embargoed_metadata(
        record_metadata, until="2030-11-25", doi=doi
    )

    first = _load(community["id"], user_id, test_metadata.metadata_in)
    assert first.errors == []
    assert first.status == "new_record"
    _refresh_search()

    test_metadata.update_metadata({"access|embargo|until": "2031-06-30"})
    second = _load(community["id"], user_id, test_metadata.metadata_in)
    assert second.errors == []
    assert second.status in ("updated_published", "updated_draft")
    _refresh_search()

    record_id = first.record_created["record_data"]["id"]
    published = records_service.read(system_identity, id_=record_id).to_dict()
    assert published["access"]["embargo"]["active"] is True
    assert published["access"]["embargo"]["until"] == "2031-06-30"


def test_reimport_changed_title_is_published(
    db,
    running_app,
    search_clear,
    minimal_community_factory,
    user_factory,
    record_metadata,
    mock_send_remote_api_update_fixture,
    celery_worker,
    mailbox,
    reindex_resource_types,
    reindex_date_types,
):
    """Re-importing a published record with only a new title should publish it.

    Same path as the embargo date change, but the only changed field is the
    title, to show the publish step applies to any metadata-only update.

    The reimport DOI supplies `identifier` only (no `provider`/`client`),
    matching real import payloads against a stored datacite PID shape.
    """
    doi = "10.17613/reimport-title-change"
    user_id, community = _setup_user_and_community(
        user_factory, minimal_community_factory
    )
    test_metadata = _build_embargoed_metadata(
        record_metadata, until="2030-11-25", doi=doi
    )

    first = _load(community["id"], user_id, test_metadata.metadata_in)
    assert first.errors == []
    assert first.status == "new_record"
    _refresh_search()

    test_metadata.update_metadata({"metadata|title": "A Changed Title For Re-import"})
    # Import payloads often omit provider/client; identifier-only compare
    # must not treat that as a DOI change.
    reimport_payload = copy.deepcopy(test_metadata.metadata_in)
    reimport_payload["pids"] = {"doi": {"identifier": doi}}
    second = _load(community["id"], user_id, reimport_payload)
    assert second.errors == []
    assert second.status in ("updated_published", "updated_draft")
    _refresh_search()

    record_id = first.record_created["record_data"]["id"]
    published = records_service.read(system_identity, id_=record_id).to_dict()
    assert published["metadata"]["title"] == "A Changed Title For Re-import"
    assert published["pids"]["doi"]["identifier"] == doi
    assert published["pids"]["doi"]["provider"] == "datacite"
