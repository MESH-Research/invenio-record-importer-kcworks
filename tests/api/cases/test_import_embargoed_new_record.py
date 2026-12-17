# Part of Knowledge Commons Works
# Copyright (C) 2024-2026 MESH Research
#
# KCWorks is free software; you can redistribute it and/or modify it
# under the terms of the MIT License; see LICENSE file for more details.

"""Import of new records through `load_all`, as the API does.

Covers a thesis whose `access` block carries only an `embargo` (the shape
sent for Bucknell theses), which was previously dropped from the import
response.
"""

import copy

import pytest
from flask_login import login_user
from invenio_access.permissions import authenticated_user, system_identity
from invenio_access.utils import get_identity
from invenio_rdm_records.proxies import current_rdm_records_service as records_service

from invenio_record_importer_kcworks.record_loader import RecordLoader
from invenio_record_importer_kcworks.types import APIResponsePayload, FileData
from tests.helpers.sample_records import sample_metadata_thesis_pdf

FILE_KEY = "system-dynamics-growth-distribution-and-financialization.pdf"
SOURCE_ID = "38087505"
EXTERNAL_DOI = "10.1234/restricted-import-external"
EMBARGO_ONLY_ACCESS = {
    "embargo": {
        "active": True,
        "until": "2027-12-19",
    }
}


@pytest.fixture
def run_import(
    db,
    running_app,
    search_clear,
    minimal_community_factory,
    user_factory,
    record_metadata,
    mock_send_remote_api_update_fixture,
    celery_worker,
    mailbox,
    test_sample_files_folder,
    reindex_resource_types,
    reindex_date_types,
):
    """Return a function that imports one thesis via `load_all`.

    The function takes an `access` block (or `None` to omit it) and optional
    extra metadata overlays, and uses the API's default flags.
    """
    u = user_factory(email="test@example.com", token=True, oauth_id=None)
    user_id = u.user.id
    identity = get_identity(u.user)
    identity.provides.add(authenticated_user)
    login_user(u.user)
    community = minimal_community_factory(owner=user_id, slug="neh").to_dict()
    file_path = test_sample_files_folder / FILE_KEY

    def _run(
        access: dict | None,
        metadata_updates: dict | None = None,
        publish: bool = True,
        review_required: bool = False,
    ) -> APIResponsePayload:
        test_metadata = record_metadata(
            metadata_in=sample_metadata_thesis_pdf,
            community_list=[community],
            owner_id=user_id,
        )
        test_metadata.update_metadata({
            # The sample gives `size` as a string; the loader compares it to
            # the uploaded byte count.
            f"files|entries|{FILE_KEY}|size": file_path.stat().st_size,
            "metadata|identifiers": [
                {"identifier": SOURCE_ID, "scheme": "import-recid"}
            ],
        })
        if access is not None:
            test_metadata.update_metadata({"access": copy.deepcopy(access)})
        if metadata_updates:
            test_metadata.update_metadata(copy.deepcopy(metadata_updates))

        # Seed linked group collections for `hclegacy:groups_for_deposit` so
        # the loader does not call Profiles to create them. Under requests_mock
        # that path raises NoMockAddress, which `_handle_raised_exception`
        # re-raises (not in its allowlist) and fails the test.
        for group in test_metadata.metadata_in.get("custom_fields", {}).get(
            "hclegacy:groups_for_deposit", []
        ):
            minimal_community_factory(
                slug=group["group_name"].lower().replace(" ", "-"),
                custom_fields={
                    "kcr:commons_group_id": group["group_identifier"],
                    "kcr:commons_group_name": group["group_name"],
                },
            )

        upload = FileData(
            filename=FILE_KEY,
            stream=open(file_path, "rb"),
            content_type="application/pdf",
            mimetype="application/pdf",
            mimetype_params={},
        )
        try:
            return RecordLoader(
                user_id=user_id,
                community_id=community["id"],
                sourceid_schemes=["import-recid", ""],
                persist_status_logs=False,
            ).load_all(
                files=[upload],
                metadata=[test_metadata.metadata_in],
                no_updates=False,
                review_required=review_required,
                strict_validation=True,
                all_or_none=False,
                notify_record_owners=False,
                publish=publish,
            )
        finally:
            upload.stream.close()

    return _run


@pytest.mark.parametrize("with_embargo", [True, False])
def test_import_new_embargoed_record_is_reported(run_import, with_embargo):
    """Every submitted record must appear in `imported_records` or `errors`."""
    response = run_import(EMBARGO_ONLY_ACCESS if with_embargo else None)

    reported = len(response.imported_records) + len(response.errors)
    assert reported == 1, (
        f"record missing from response: status={response.status!r} "
        f"message={response.message!r} errors={response.errors!r}"
    )


def test_import_embargo_only_access_gets_default_protection(run_import):
    """An `access` block with only an `embargo` imports with defaults filled.

    `record` defaults to `public` and `files` to `restricted` because the
    embargo is active.
    """
    response = run_import(EMBARGO_ONLY_ACCESS)

    assert response.errors == []
    assert len(response.imported_records) == 1
    record_id = response.imported_records[0]["record_id"]
    record = records_service.read(system_identity, id_=record_id).to_dict()
    assert record["access"]["record"] == "public"
    assert record["access"]["files"] == "restricted"
    assert record["access"]["embargo"]["active"] is True
    assert record["access"]["embargo"]["until"] == "2027-12-19"
    assert record["access"]["status"] == "embargoed"


def test_import_invalid_access_is_reported_as_validation_error(run_import):
    """An access `ValidationError` raised during create is reported per record."""
    response = run_import({"record": "public", "files": "nonsense"})

    assert response.imported_records == []
    assert len(response.errors) == 1
    error = response.errors[0]
    assert error["source_id"] == SOURCE_ID
    assert any("validation_error" in e for e in error["errors"])


def test_import_restricted_record_publishes_then_includes(run_import):
    """Restricted records publish directly, then join the community.

    Community-submission cannot register a DataCite DOI for restricted
    access, so the loader publishes first and uses community-inclusion.
    Uses an external DOI (typical import shape), not the sample's managed
    `10.17613` datacite DOI.
    """
    response = run_import(
        {"record": "restricted", "files": "restricted"},
        metadata_updates={
            "pids": {
                "doi": {
                    "identifier": EXTERNAL_DOI,
                    "provider": "external",
                }
            }
        },
    )

    assert response.errors == []
    assert len(response.imported_records) == 1
    record_id = response.imported_records[0]["record_id"]
    record = records_service.read(system_identity, id_=record_id).to_dict()
    assert record["access"]["record"] == "restricted"
    assert record["access"]["files"] == "restricted"
    assert record["status"] == "published"
    assert record["parent"]["communities"]["ids"]
    assert record["pids"]["doi"]["identifier"] == EXTERNAL_DOI
    assert record["pids"]["doi"]["provider"] == "external"


def test_import_publish_false_leaves_unpublished_draft(run_import):
    """`publish=False` creates a draft and skips community publish/include."""
    response = run_import(None, publish=False)

    assert response.errors == []
    assert len(response.imported_records) == 1
    record_id = response.imported_records[0]["record_id"]
    draft = records_service.read_draft(system_identity, id_=record_id).to_dict()
    assert draft["is_draft"] is True
    assert draft["is_published"] is False
    assert draft["status"] in ["draft", "draft_with_review"]
    assert not (draft.get("parent", {}).get("communities") or {}).get("ids")
    assert not (draft.get("parent") or {}).get("review")
    assert draft["files"]["enabled"] is True
    assert FILE_KEY in (draft.get("files", {}).get("entries") or {})


def test_import_review_required_leaves_submitted_draft(run_import):
    """`review_required=True` submits community review and does not accept."""
    response = run_import(None, review_required=True)

    assert response.errors == []
    assert len(response.imported_records) == 1
    record_id = response.imported_records[0]["record_id"]
    draft = records_service.read_draft(system_identity, id_=record_id).to_dict()
    assert draft["is_draft"] is True
    assert draft["is_published"] is False
    assert draft["status"] == "draft_with_review"
    assert (draft.get("parent") or {}).get("review")
    assert not (draft.get("parent", {}).get("communities") or {}).get("ids")
