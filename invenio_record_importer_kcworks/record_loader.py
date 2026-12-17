#! /usr/bin/env python
#
# Copyright (C) 2023-2024 Mesh Research
#
# invenio-record-importer-kcworks is free software; you can redistribute it
# and/or modify it under the terms of the MIT License; see LICENSE file for
# more details.

"""High-level record importer class for invenio-record-importer-kcworks."""

import copy
import itertools
import json
import os
from pathlib import Path
from pprint import pformat
from traceback import format_exc, print_exc
from typing import Any, TypedDict
from uuid import UUID

import arrow
import jsonlines
from flask import current_app as app
from flask_principal import Identity
from invenio_access.permissions import system_identity
from invenio_db import db
from invenio_drafts_resources.resources.records.errors import DraftNotCreatedError
from invenio_pidstore.errors import PIDDoesNotExistError
from invenio_rdm_records.proxies import current_rdm_records_service as records_service
from invenio_rdm_records.records.models import RDMParentMetadata
from invenio_records_resources.services.uow import (
    UnitOfWork,
    unit_of_work,
)
from marshmallow import ValidationError
from sqlalchemy.exc import NoResultFound
from sqlalchemy.orm.exc import StaleDataError

from invenio_record_importer_kcworks.errors import (
    DeletedRecordExistsError,
    DraftValidationError,
    FileUploadError,
    InvalidParametersError,
    NoAvailableRecordsError,
    PublicationValidationError,
    SkipRecord,
    normalize_validation_errors,
)
from invenio_record_importer_kcworks.services.communities import (
    CommunitiesHelper,
)
from invenio_record_importer_kcworks.services.files import FilesHelper
from invenio_record_importer_kcworks.services.records import RecordsHelper
from invenio_record_importer_kcworks.services.stats.stats import (
    AggregationFabricator,
    StatsFabricator,
)
from invenio_record_importer_kcworks.types import (
    APIResponsePayload,
    FileData,
    ImportedRecord,
    LoaderResult,
)
from invenio_record_importer_kcworks.utils.utils import (
    replace_value_in_nested_dict,
)
from invenio_stats_dashboard.services.components import (
    update_community_events_created_date,
)


def _strip_exported_parent_id_if_absent(parent: dict) -> None:
    """Drop `parent['id']` when it is not a row in `rdm_parents_metadata`.

    Export/API payloads reuse the internal parent UUID. If that UUID is absent
    in this database, passing it into `records_service.create` makes
    `ParentField` skip creating a parent while the draft still references the
    id, causing an FK violation. When the row exists locally, keep `id`.

    Args:
        parent: Parent payload (mutated in place).
    """
    raw_id = parent.get("id")
    if raw_id is None:
        return
    try:
        uid = UUID(str(raw_id))
    except (TypeError, ValueError):
        parent.pop("id", None)
        return
    if db.session.get(RDMParentMetadata, uid) is None:
        parent.pop("id", None)


def _with_default_access_protection(access: dict) -> dict:
    """Fill in `record` and `files` missing from a partial `access` block.

    RDM rejects an `access` block that lacks either key (for example one
    carrying only an `embargo`), while an absent block defaults to public.
    `record` defaults to `public`. `files` defaults to `restricted` while an
    embargo is active, so the embargo withholds them, and to `public`
    otherwise.

    Args:
        access: The `access` block from the import payload.

    Returns:
        A copy of `access` with `record` and `files` set, or `access`
        unchanged if it is empty.
    """
    if not access:
        return access
    filled = copy.deepcopy(access)
    filled.setdefault("record", "public")
    embargo_active = bool((filled.get("embargo") or {}).get("active"))
    filled.setdefault("files", "restricted" if embargo_active else "public")
    return filled


class RecordListsDict(TypedDict):
    """Type definition for the lists dictionary used in record loading."""

    successful_records: list[LoaderResult]
    failed_records: list[LoaderResult]
    skipped_records: list[dict]
    no_updates_records: list[dict]
    repaired_failed: list[dict]


class RecordLoader:
    """Record loader."""

    def __init__(
        self,
        user_id: int,
        community_id: str = "",
        sourceid_schemes: list[str] | None = None,
        views_field: str = "",
        downloads_field: str = "",
        persist_status_logs: bool = True,
        importer_identity: Identity | None = None,
    ):
        """Initialize the instance.

        Set `persist_status_logs=False` for API imports that return the
        report in the response and should not write created/failed JSONL
        status files under `RECORD_IMPORTER_LOGS_LOCATION`.

        `importer_identity` is used only to evaluate community
        `include_directly` when `review_required` is false. Community
        mutations still run as `system_identity`. CLI imports omit it and
        the policy check treats the caller as system.

        Raises:
            ValueError: Raised when the operation fails.
        """
        if sourceid_schemes is None:
            # Primary + optional secondary (empty = unused). Matches
            # `service.py`, which always passes `[id_scheme, alternate_id_scheme]`.
            sourceid_schemes = ["import-recid", ""]
        self.user_id = user_id
        self.community_id = community_id
        self.importer_identity = importer_identity
        self.import_identifier = community_id or user_id
        self.persist_status_logs = persist_status_logs
        self.metadata_overrides_folder = Path(
            f"{app.config.get('RECORD_IMPORTER_OVERRIDES_FOLDER', '')}/"
            f"{self.import_identifier}"
        )
        self.metadata_overrides_file = Path(
            f"{self.metadata_overrides_folder}/"
            f"record-importer-overrides_{self.import_identifier}.jsonl"
        )
        self.failed_log_path = Path(
            f"{app.config.get('RECORD_IMPORTER_LOGS_LOCATION')}/"
            f"record_importer_failed_log_{self.import_identifier}.jsonl"
        )
        self.created_log_path = Path(
            f"{app.config.get('RECORD_IMPORTER_LOGS_LOCATION')}/"
            f"record_importer_created_log_{self.import_identifier}.jsonl"
        )
        if self.persist_status_logs:
            if not os.path.exists(os.path.dirname(self.failed_log_path)):
                os.makedirs(os.path.dirname(self.failed_log_path), exist_ok=True)
            if not os.path.exists(os.path.dirname(self.created_log_path)):
                os.makedirs(os.path.dirname(self.created_log_path), exist_ok=True)
        schemes = list(sourceid_schemes) + [""]
        self.sourceid_scheme, self.sourceid_scheme2 = schemes[0], schemes[1]

        self.created_records = self._get_created_records()
        (
            self.existing_failed_records,
            self.residual_failed_records,
            self.existing_failed_indices,
            self.existing_failed_sourceids,
            self.existing_failed_invenioids,
        ) = self._load_prior_failed_records()

        if not self.user_id:
            raise ValueError("user_id is required")
        if not self.community_id:
            raise ValueError("community_id is required")
        self.views_field = views_field
        self.downloads_field = downloads_field

    def _prepare_incoming_metadata(
        self, import_data: dict[str, Any], result: LoaderResult
    ) -> LoaderResult:
        """Build the initial metadata to be submitted for an import.

        Modifies the incoming metadata by:
        - temporarily removing and separating out "files"
        - collecting an override timestamp if present
        - removing any parent absent from the target system
        - removing the access.owned_by field since we'll re-assign ownership later
          and this is a dump-only field. We also accept a shape that
          invenio-rdm-records does not support multiple owners, so we will later
          transform some owners into access grants.
        - filling default values if missing for:
            - access.record
            - access.files

        The prepared data is carried by the returned `result` object:
        - files to be submitted: `result.submitted["files"]`
        - record metadata: `result.submitted["data"]`
        - record owners: `result.submitted["owners"]`
        - created timestamp to override current datetime:
            `result.submitted["created_timestamp_override"]`

        Args:
            import_data: The raw incoming metadata for the record import.
            result: The `LoaderResult` for this record, updated in place.

        Returns:
            LoaderResult: the mutated `result` data object.
        """
        result.submitted["files"] = copy.deepcopy(import_data["files"])

        created_timestamp_override = import_data.get("created", None)
        # Exported/API payloads often include parent.id (internal UUID). If that
        # parent row is not in this DB, passing it into records_service.create
        # causes an FK violation on rdm_parents_metadata; strip only then.
        parent_src = import_data.get("parent", {})
        if parent_src:
            parent_for_submit = copy.deepcopy(parent_src)
            _strip_exported_parent_id_if_absent(parent_for_submit)
        else:
            parent_for_submit = {}
        submitted_data = {
            "access": _with_default_access_protection(import_data.get("access", {})),
            "custom_fields": import_data.get("custom_fields", {}),
            "metadata": import_data["metadata"],
            "pids": import_data.get("pids", {}),
            "parent": parent_for_submit,
        }
        result.submitted["data"] = submitted_data
        result.submitted["created_timestamp_override"] = created_timestamp_override

        # Remove the owned_by field from the access dictionary because we
        # will be adding it back in later
        result.submitted["owners"] = copy.deepcopy(
            submitted_data["parent"].get("access", {}).get("owned_by", [])
        )
        if isinstance(result.submitted["owners"], dict):
            result.submitted["owners"] = [result.submitted["owners"]]
        if "access" in result.submitted["data"]["parent"].keys():
            result.submitted["data"]["parent"]["access"] = {
                k: v
                for k, v in result.submitted["data"]["parent"]["access"].items()
                if k != "owned_by"
            }

        # Keep file data separate from other metadata, but enable files if
        # there are files in the metadata
        if len(result.submitted["files"].get("entries", [])) > 0:
            result.submitted["data"]["files"] = {"enabled": True}
        else:
            result.submitted["data"]["files"] = {"enabled": False}

        return result

    def _apply_overrides_to_incoming_metadata(
        self, import_data: dict[str, Any], overrides: dict[str, Any]
    ) -> dict[str, Any]:
        """Apply any available metadata overrides to the incoming metadata.

        Args:
            import_data (dict[str, Any]): initial raw metadata dictionary for the
                record import.
            overrides (dict[str, Any]): dictionary of overrides to be
                applied (may be empty).

        Returns:
            dict[str, Any]: overridden metadata for import

        Raises:
            ValueError: Raised when the operation fails.
        """
        if not overrides:
            return import_data

        for key, val in overrides.items():
            updated_data = replace_value_in_nested_dict(import_data, key, val)
            if isinstance(updated_data, dict):
                import_data = updated_data
            else:
                raise ValueError(
                    f"failed to update metadata key {key} with value {val}"
                )
        return import_data

    @unit_of_work()
    def _override_created_timestamp(
        self,
        draft_id: str,
        created_timestamp_override: str,
        uow: UnitOfWork | None = None,
    ) -> None:
        """Override the created timestamp of a draft or published record.

        If we want to override the created timestamp, we need to do it
        manually here because normal record API object operations don't
        have access to that model field. Community-event backdating happens
        later, after the record has been added to every community.
        """
        if (
            created_timestamp_override
            and RecordsHelper._validate_timestamp(created_timestamp_override)
            and uow
        ):
            try:
                record = records_service.read_draft(
                    system_identity, id_=draft_id
                )._record
            except (NoResultFound, DraftNotCreatedError):
                record = records_service.read(system_identity, id_=draft_id)._record

            # Use the shared helper method to update the created date
            if not RecordsHelper._update_record_created_date(
                record, created_timestamp_override, uow
            ):
                # Parsing failed (shouldn't happen since we validated, but handle it)
                app.logger.error(
                    f"Failed to parse timestamp: {created_timestamp_override}"
                )
                return

    def load(
        self,
        index: int = 0,
        log_object: dict | None = None,
        import_data: dict | None = None,
        files: list[FileData] | None = None,
        no_updates: bool = False,
        user_system: str = "knowledgeCommons",
        overrides: dict | None = None,
        strict_validation: bool = True,
        notify_record_owners: bool = False,
        clean_filenames: bool = True,
        publish: bool = True,
        review_required: bool = False,
    ) -> LoaderResult:
        """Create an invenio record with file uploads, ownership, communities.

        Note that the owners list identified in the submitted data's
        parent.access.owned_by list will not be included in the record metadata
        during record creation. It will be removed and the record ownership
        updated after record creation.

        Likewise, any file data in the submitted data's files.entries list will be
        removed and the files will be uploaded after record creation.

        Note that if an owner does not already have a Knowledge Commons account,
        KCWorks will create an internal KCWorks account for them. This KCWorks
        account is distinct from the Knowledge Commons account they will need
        to create in order to manage their works on Knowledge Commons. The accounts
        will be automatically linked after the owner creates their Knowledge Commons
        account, provided that the owner provides an identifier in their Knowledge
        Commons account that matches an identifier provided for them in the
        `owned_by` property of the work's metadata object.

        Owners will also be added to the collection's membership with the "reader"
        role, which allows them access to any records restricted to the collection's
        membership, but does not afford them any additional permissions. What it does
        mean is that collection managers will be able to see all of the work owners
        in the list of collection members on the collection's landing page.

        Parameters:
            import_data : dict
                The data to import into Invenio. This should be a dictionary
                with the following keys:
                - custom_fields: a dictionary of custom metadata fields
                - metadata: a dictionary of standard metadata fields
                - pids: a dictionary of PID values
                - files: a dictionary of file uploads
            files : list[FileData]
                A list of FileData objects. Each FileData object should have
                the following properties:
                - filename: the name of the file
                - content_type: the MIME type of the file
                - mimetype: the MIME type of the file
                - mimetype_params: the MIME type parameters of the file
                - stream: the file stream (a file-like object)
            no_updates : bool
                If True, do not update existing records
            user_system : str
                The name of the system in which the user is/will be registered.
                Defaults to "knowledgeCommons".
            overrides : dict
                A dictionary of metadata fields to override in the import data
                if manual corrections are necessary
            strict_validation : bool
                If True, raise a DraftValidationError if there are validation
                errors in the record metadata, even if they do not prevent record
                creation. If False, add the errors to the errors list and continue
                with the import.
            notify_record_owners : bool
                If True, notify the owners of the records by email when their records
                are created. If False, do not notify the owners of the records.
                Defaults to True.
            clean_filenames : bool
                If True, sanitize filenames before uploading. Defaults to True.
            publish : bool
                If True (default), submit the draft to the primary community
                (and, when the record is published, group collections). If
                False, leave the record as an unpublished draft with no
                community connection: skip community submission, inclusion,
                and group-collection attach. The import community is still
                required for permissions and import identity.
            review_required : bool
                Ignored when `publish` is False. When True, submit a
                community-submission and leave it unaccepted. When False
                (default), accept only if the importing identity has
                `include_directly` for the community.

        Returns:
            LoaderResult
                A LoaderResult object with the results of the import. It has the
                following properties:
                - index: the index of the record in the source file
                - source_id: the ID of the record in the source system, using the
                    first sourceid_scheme specified in the RecordLoader constructor
                - primary_community: the community data dictionary for the record's
                    primary community
                - record_created: the metadata record creation result.
                    This is not just the metadata record, but the dictionary
                    returned by the create_invenio_record method of RecordsHelper.
                    It contains the following keys:
                    - record_data: the metadata record
                    - record_uuid: the UUID of the metadata record
                    - status: the status of the metadata record
                - existing_record: the existing metadata record if it exists
                    (after updating)
                - uploaded_files: the file upload results
                - community_review_result: the community review acceptance result
                    as a dictionary
                - assigned_ownership: the record ownership assignment result
                - added_to_collections: the group collection addition
                - submitted: the submitted data
                    - data: the submitted data
                    - files: the submitted files
                    - owners: the submitted owners

        Raises:
            DraftValidationError: Raised when the operation fails.
            FileUploadError: Raised when the operation fails.
        """
        if overrides is None:
            overrides = {}
        if files is None:
            files = []
        if import_data is None:
            import_data = {}
        if log_object is None:
            log_object = {}
        result = LoaderResult(
            index=index,
            source_id="",
            log_object=log_object,
            primary_community={},
            record_created={},
            uploaded_files={},
            community_review_result={},
            assigned_owners={},
            added_to_collections=[],
            existing_record={},
            errors=[],
            submitted={},
        )

        app.logger.debug(f"import_data data in loader: {pformat(import_data)}")

        result.source_id = next(
            (
                i.get("identifier")
                for i in import_data.get("metadata", {}).get("identifiers", [])
                if i.get("scheme") == self.sourceid_scheme
            ),
            "",
        )

        import_data = self._apply_overrides_to_incoming_metadata(import_data, overrides)
        result = self._prepare_incoming_metadata(import_data, result)

        try:
            # Create/find the necessary primary community
            # We aren't yet placing the record in the community, just making sure
            # the community exists
            app.logger.info("    finding or creating primary community...")
            if self.community_id:
                result.primary_community = (
                    CommunitiesHelper().prepare_invenio_community(
                        record_source=user_system,
                        community_string=self.community_id,
                    )
                )

            # Create the basic metadata record
            # This tries to recover (or if necessary, delete) existing draft or
            # published records *unless* the no_updates flag is set
            app.logger.info("    finding or creating draft metadata record...")
            app.logger.debug(f"    submitted_data: {pformat(result.submitted['data'])}")
            result.record_created = RecordsHelper().create_invenio_record(
                result.submitted["data"],
                no_updates,
                result.submitted["created_timestamp_override"],
                source_id_schemes=[
                    s for s in (self.sourceid_scheme, self.sourceid_scheme2) if s
                ],
            )
            app.logger.debug(
                f"result.record_created in loader: {pformat(result.record_created)}"
            )
            validation_errors = (
                result
                .record_created["record_data"]
                .get("metadata", {})
                .get("errors", [])
            )
            if strict_validation and len(validation_errors) > 0:
                raise DraftValidationError(
                    normalize_validation_errors(validation_errors)
                )
            elif validation_errors:
                result.errors.append({
                    "validation_error": normalize_validation_errors(validation_errors)
                })
            result.status = result.record_created["status"]
            if result.record_created["status"] in [
                "updated_published",
                "updated_draft",
                "unchanged_existing_draft",
                "unchanged_existing_published",
            ]:
                result.existing_record = result.record_created["record_data"]
            # NOTE: this "is_draft" logic will be True for new drafts for unpublished
            # versions of published records, but *not* for drafts editing
            # already published versions
            is_draft = (
                False
                if result.existing_record
                and result.existing_record["is_published"]
                and not result.existing_record["is_draft"]
                else True
            )
            draft_id = result.record_created["record_data"]["id"]

            # Upload the files
            if len(result.submitted["files"].get("entries", [])) > 0:
                app.logger.info("    uploading files for draft...")
                result.uploaded_files = FilesHelper(
                    is_draft=is_draft
                ).handle_record_files(
                    result.record_created["record_data"],
                    result.submitted["files"]["entries"],
                    files=files,
                    existing_record=result.existing_record,
                    clean_filenames=clean_filenames,
                )
            else:
                FilesHelper(is_draft=is_draft).set_to_metadata_only(draft_id)
                result.record_created["record_data"]["files"]["enabled"] = False
                if result.existing_record:
                    result.existing_record["files"]["enabled"] = False
            failed_files = [
                k for k, f in result.uploaded_files.items() if f["status"] == "failed"
            ]
            if any(failed_files):
                app.logger.error(f"failed files: {pformat(result.uploaded_files)}")
                raise FileUploadError({
                    "file upload failures": {
                        k: result.uploaded_files[k] for k in failed_files
                    }
                })

            app.logger.debug(
                f"record before publication by community: "
                f"{pformat(result.record_created['record_data'])}"
            )

            if publish:
                communities = CommunitiesHelper()
                accept_submission = (not review_required) and (
                    communities.caller_can_include_directly(
                        result.primary_community["id"],
                        self.importer_identity or system_identity,
                    )
                )
                # Attach the record to the communities
                result.community_review_result = (
                    communities.publish_record_to_community(
                        draft_id,
                        community_id=result.primary_community["id"],
                        accept=accept_submission,
                    )
                )
                # Publishing the record happens during community acceptance
                # If the record already belongs to the community...
                # - if the record has no changes, we do nothing
                # - if the metadata was not changed, but there are new files, we
                #   create and publish a new draft of the record with the new files
                # - if the metadata and/or files were changed, a new draft of the
                #   record should already exist and we publish that
                if result.community_review_result["status"] == "already_published":
                    files_uploaded = any(
                        f.get("status") != "skipped"
                        for f in result.uploaded_files.values()
                    )
                    metadata_updated = result.status in [
                        "updated_published",
                        "updated_draft",
                    ]
                    if files_uploaded or metadata_updated:
                        app.logger.info("    publishing new draft record version...")
                        try:
                            check_rec = records_service.read_draft(
                                system_identity, id_=draft_id
                            )._record
                            print(check_rec.files.bucket)
                            print(check_rec.files.entries)
                        except Exception:
                            # edit method creates a new draft of the published
                            # record if one doesn't already exist
                            records_service.edit(system_identity, id_=draft_id)
                        published = records_service.publish(
                            system_identity, id_=draft_id
                        )
                        assert published.data["status"] == "published"
            else:
                app.logger.info(
                    "    leaving record as unpublished draft "
                    "(skipping community submission and publish)..."
                )
                result.community_review_result = {"status": "left_as_draft"}

            left_in_review = (
                publish
                and (result.community_review_result or {}).get("status")
                == "submitted"
            )
            published_path = publish and not left_in_review

            self._override_created_timestamp(
                draft_id, result.submitted["created_timestamp_override"]
            )

            # Assign ownership of the record
            result.assigned_owners = RecordsHelper.assign_record_ownership(
                draft_id=draft_id,
                submitted_data=result.submitted["data"],
                user_id=self.user_id,
                submitted_owners=result.submitted["owners"],
                user_system=user_system,
                collection_id=self.community_id,
                existing_record=result.existing_record,
                notify_record_owners=notify_record_owners,
            )

            if published_path:
                # Add the record to the appropriate group collections
                result.added_to_collections = (
                    CommunitiesHelper().add_record_to_group_collections(
                        result.record_created["record_data"],
                        record_source=user_system,
                    )
                )

                created_timestamp_override = result.submitted[
                    "created_timestamp_override"
                ]
                if created_timestamp_override and RecordsHelper._validate_timestamp(
                    created_timestamp_override
                ):
                    update_community_events_created_date(
                        record_id=draft_id,
                        new_created_date=created_timestamp_override,
                    )

            # Retrieve final metadata record
            if published_path:
                final_metadata_record = records_service.read(
                    system_identity, id_=draft_id
                )
            else:
                final_metadata_record = records_service.read_draft(
                    system_identity, id_=draft_id
                )
            result.record_created["record_data"] = final_metadata_record.to_dict()

            # Create fictional usage events to generate correct usage stats
            # FIXME: Change the stats fields or make them configurable
            if published_path and (self.views_field or self.downloads_field):
                StatsFabricator().create_stats_events(
                    draft_id,
                    downloads_field=self.downloads_field,
                    views_field=self.views_field,
                    date_field="metadata.publication_date",
                    views_count=result.submitted["data"]["custom_fields"].get(
                        self.views_field, 0
                    ),
                    downloads_count=result.submitted["data"]["custom_fields"].get(
                        self.downloads_field, 0
                    ),
                    publication_date=result.submitted["data"]["metadata"].get(
                        "publication_date"
                    ),
                    eager=True,
                    verbose=True,
                )
        except (
            PublicationValidationError,
            DraftValidationError,
            ValidationError,
        ) as e:
            app.logger.error(f"{e.__class__.__name__}: {e}")
            messages = (
                e.normalized_messages() if isinstance(e, ValidationError) else e.message
            )
            result.errors.append({
                "validation_error": normalize_validation_errors(messages)
            })
            result.status = "error"

            # Cleanup only for drafts created in this import. Deleting on
            # reused published/existing drafts would soft-delete live works
            # (same guard as FileUploadError below).
            if (
                result.record_created
                and result.record_created.get("status") == "new_record"
            ):
                record_id = result.record_created.get("record_data", {}).get("id")
                if record_id:
                    try:
                        RecordsHelper().delete_invenio_record(record_id)
                        app.logger.error(f"Deleted draft record {record_id}")
                    except (NoResultFound, PIDDoesNotExistError):
                        app.logger.error(
                            f"No draft record found to delete: {record_id}"
                        )
                    except Exception as cleanup_err:
                        app.logger.error(
                            f"Could not delete draft record {record_id} after "
                            f"validation failure: {cleanup_err}"
                        )
                result.record_created["record_data"] = {}
                result.record_created["record_uuid"] = (
                    ""  # FIXME: Can we search by UUID?
                )
                result.record_created["status"] = "deleted"
            elif result.record_created:
                record_id = result.record_created.get("record_data", {}).get("id", "")
                app.logger.error(
                    f"Validation failed for existing record {record_id} "
                    f"(status={result.record_created.get('status')}); "
                    "not deleting the existing record."
                )
            else:
                result.record_created["status"] = "not_created"
        except DeletedRecordExistsError as e:
            app.logger.error(f"DeletedRecordExistsError: {e}")
            result.errors.append({"deleted_record_error": e.message})
            result.status = "error"
            if not result.record_created:
                result.record_created = {
                    "record_data": {},
                    "record_uuid": "",
                    "status": "not_created",
                }
            else:
                result.record_created["status"] = "not_created"
        except FileUploadError as e:
            app.logger.error(f"FileUploadError: {e}")
            result.errors.append({"file_upload_error": e.message})
            result.status = "error"
            # Only delete a draft we created in this import. Deleting on
            # unchanged/updated existing published (or draft) records
            # soft-deletes live works.
            if (
                result.record_created
                and result.record_created.get("status") == "new_record"
            ):
                try:
                    record_id = result.record_created["record_data"]["id"]
                    RecordsHelper().delete_invenio_record(record_id)
                    app.logger.error(f"Deleted draft record {record_id}")
                except (NoResultFound, PIDDoesNotExistError):
                    app.logger.error(f"No draft record found to delete: {record_id}")
                result.record_created["record_data"] = {}
                result.record_created["record_uuid"] = (
                    ""  # FIXME: Can we search by UUID?
                )
                result.record_created["status"] = "deleted"
            elif result.record_created:
                record_id = result.record_created.get("record_data", {}).get("id", "")
                app.logger.error(
                    f"File upload failed for existing record {record_id} "
                    f"(status={result.record_created.get('status')}); "
                    "not deleting the existing record."
                )

        result.log_object = self._update_record_log_object(result)

        return result

    def _log_success(
        self,
        load_result: LoaderResult,
        lists: RecordListsDict,
    ) -> RecordListsDict:
        """Log a created record to the created records log file.

        This does not update the log file if the record has already been
        created. If the record does not appear in the log file, it is added at
        the end.

        :param index: the index of the record in the source file
        :param record_log_object: the record log object
        :param load_result: The result object returned from the load operation
        :param successful_records: The list of successful records (LoaderResult objects)

        :returns: the updated list of successful records (LoaderResult objects)

        Returns:
            Description of the return value.
        """
        success_list = lists["successful_records"]
        rec_log_object = load_result.log_object
        rec_log_object["timestamp"] = arrow.utcnow().format()
        existing_lines = [
            (idx, t)
            for idx, t in enumerate(self.created_records)
            if t["source_id"]
            and t["source_id"] == rec_log_object["source_id"]
            and t["invenio_id"]
            and t["invenio_id"] == rec_log_object["invenio_id"]
        ]
        if not existing_lines:
            self.created_records.append(rec_log_object)
            if self.persist_status_logs:
                with jsonlines.open(self.created_log_path, "a") as created_writer:
                    created_writer.write(rec_log_object)
        elif (
            existing_lines
            and existing_lines[0][1]["invenio_recid"] != rec_log_object["invenio_recid"]
        ):
            i = existing_lines[0][0]
            self.created_records = [
                *self.created_records[:i],
                *self.created_records[i + 1 :],  # noqa: E203
                rec_log_object,
            ]
            if self.persist_status_logs:
                with jsonlines.open(self.created_log_path, "w") as created_writer:
                    for t in self.created_records:
                        created_writer.write(t)

        # Append the full result object to the successful records
        success_list.append(load_result)
        lists["successful_records"] = success_list

        return lists

    def _log_failed_record(
        self,
        result: LoaderResult,
        lists: RecordListsDict,
        reason: str = "",
    ) -> RecordListsDict:
        """Log a failed record to the failed records log file.

        Returns:
            Description of the return value.
        """
        failed_list = lists["failed_records"]
        index = result.log_object.get("index", -1)
        failed_obj = result.log_object.copy()
        failed_obj.update({
            "reason": reason,
            "datestamp": arrow.now().format(),
        })

        if index > -1:
            failed_list.append(result)
        self._update_failed_logfile(lists)

        lists["failed_records"] = failed_list

        return lists

    def _update_failed_logfile(self, lists: RecordListsDict) -> None:
        """Update the failed records logfile."""
        if not self.persist_status_logs:
            return
        failed_list = lists["failed_records"]
        skipped_ids = []
        if len(lists["skipped_records"]) > 0:
            skipped_ids = [r["source_id"] for r in lists["skipped_records"] if r]
        with jsonlines.open(
            self.failed_log_path,
            "w",
        ) as failed_writer:
            total_failed = [
                r.log_object for r in failed_list if r.source_id not in skipped_ids
            ]
            failed_ids = [r.source_id for r in failed_list if r]
            for e in [r for r in self.residual_failed_records if isinstance(r, dict)]:
                if e["source_id"] not in failed_ids and e not in total_failed:
                    total_failed.append(e)
            ordered_failed_records = sorted(total_failed, key=lambda r: r["index"])
            for o in ordered_failed_records:
                failed_writer.write(o)

    def _log_repaired_record(
        self,
        result: LoaderResult,
        lists: RecordListsDict,
    ) -> RecordListsDict:
        """Log a repaired record.

        Returns:
            Description of the return value.
        """
        app.logger.info("repaired previously failed record...")
        app.logger.info(
            f"    {result.log_object.get('doi')} {result.log_object.get('source_id')}"
            f" {result.log_object.get('source_id_2')}"
        )
        self.residual_failed_records = [
            d
            for d in self.residual_failed_records
            if isinstance(d, dict) and d["source_id"] != result.log_object["source_id"]
        ]
        lists["repaired_failed"].append(result.log_object)
        self._update_failed_logfile(lists)
        return lists

    def _load_prior_failed_records(
        self,
    ) -> tuple[list[dict], list[dict], list[int], list[str], list[str]]:
        """Load the prior failed records.

        :returns: a tuple of lists which contain:
            - the existing failed records
            - the residual failed records (these will be removed as repaired)
            - the existing failed indices
            - the existing failed source ids (using the import identifier scheme)
            - the existing failed invenio ids (using the InvenioRDM record ID scheme)


        Returns:
            Description of the return value.
        """
        existing_failed_records: list[dict] = []
        if self.persist_status_logs:
            try:
                with jsonlines.open(
                    self.failed_log_path,
                    "r",
                ) as reader:
                    existing_failed_records = [obj for obj in reader]
            except FileNotFoundError:
                app.logger.info("**no existing failed records log file found...**")
        existing_failed_indices = [r["index"] for r in existing_failed_records]
        existing_failed_sourceids = [r["source_id"] for r in existing_failed_records]
        existing_failed_invenioids = [
            r["invenio_recid"] for r in existing_failed_records
        ]
        residual_failed_records = [*existing_failed_records]

        return (
            existing_failed_records,
            residual_failed_records,
            existing_failed_indices,
            existing_failed_sourceids,
            existing_failed_invenioids,
        )

    def _get_record_set(
        self,
        metadata: list[dict] | None = None,
        flags: dict[str, bool] | None = None,
        range_args: list[int] | None = None,
        nonconsecutive: list[int] | None = None,
    ) -> list[dict]:
        """Get the record set from the metadata.

        Returns:
            Description of the return value.

        Raises:
            InvalidParametersError: Raised when the operation fails.
            NoAvailableRecordsError: Raised when the operation fails.
            ValueError: Raised when the operation fails.
        """
        if nonconsecutive is None:
            nonconsecutive = []
        if range_args is None:
            range_args = []
        if flags is None:
            flags = {}
        if metadata is None:
            metadata = []
        retry_failed = flags.get("retry_failed")
        no_updates = flags.get("no_updates")
        use_sourceids = flags.get("use_sourceids")

        if range_args[1] == -1:
            range_args[1] = len(metadata)

        if no_updates:
            app.logger.info(
                "    **no-updates flag is set, so skipping updating existing"
                " records...**"
            )
        if not nonconsecutive:
            stop_string = "" if len(range_args) == 1 else f" to {range_args[1]}"
            app.logger.info(
                f"Loading records from {str(range_args[0]) + stop_string}..."
            )
        else:
            id_type = "source record id" if use_sourceids else "index in import file"
            app.logger.info(
                f"Loading records {' '.join([str(s) for s in nonconsecutive])}"
                f" (by {id_type})..."
            )
        app.logger.info("Loading records from json data: ")

        record_data_source = metadata
        record_set = []
        if not record_data_source:
            pathstring = app.config.get(
                "RECORD_IMPORTER_SERIALIZED_PATH",
                "record_importer_source_data_{}.jsonl",
            ).format(self.import_identifier)
            serialized_path = Path(pathstring)
            if not serialized_path:
                raise ValueError(
                    "RECORD_IMPORTER_SERIALIZED_PATH config value is required"
                )
            record_data_source = jsonlines.open(serialized_path, mode="r")
            app.logger.info(f"Loading records from file in {serialized_path}...")

        try:
            # decide how to determine the record set
            if retry_failed:
                if no_updates:
                    raise InvalidParametersError(
                        "Cannot retry failed records with no-updates flag set."
                    )
                if not self.existing_failed_records:
                    raise NoAvailableRecordsError(
                        "No previously failed records to retry."
                    )
                line_num = 1
                for j in record_data_source:
                    if line_num in self.existing_failed_indices:
                        j["jsonl_index"] = line_num
                        record_set.append(j)
                    line_num += 1
            elif nonconsecutive:
                record_set = []
                if use_sourceids:
                    for j in record_data_source:
                        if [
                            i["identifier"]
                            for i in j["metadata"]["identifiers"]
                            if i["identifier"] in nonconsecutive
                            and i["scheme"] == self.sourceid_scheme
                        ]:
                            record_set.append(j)
                else:
                    line_num = 1
                    for j in record_data_source:
                        if line_num in nonconsecutive:
                            j["jsonl_index"] = line_num
                            record_set.append(j)
                        line_num += 1
        finally:
            record_set = list(itertools.islice(record_data_source, *range_args))

        if isinstance(record_data_source, jsonlines.Reader):
            record_data_source.close()

        if len(record_set) == 0:
            raise NoAvailableRecordsError("No records found to load.")

        return record_set

    def _get_log_object(
        self,
        current_record_index: int,
        record: dict,
    ) -> dict[str, str | int]:
        """Get the record ids from the record.

        Returns:
            Description of the return value.
        """
        rec_doi = record.get("pids", {}).get("doi", {}).get("identifier", "")
        scheme_ids = []
        for scheme in [self.sourceid_scheme, self.sourceid_scheme2]:
            scheme_matches = [
                r
                for r in record["metadata"].get("identifiers", [])
                if r["scheme"] == scheme
            ]
            if scheme_matches:
                scheme_ids.append(scheme_matches[0].get("identifier", ""))
            else:
                scheme_ids.append("")
        rec_invenioid = record.get("id", "")
        app.logger.info(f"....starting to load record {current_record_index}")

        rec_log_object: dict[str, str | int] = {
            "index": current_record_index,
            "invenio_recid": rec_invenioid,
            "invenio_id": rec_doi,
            "source_id": scheme_ids[0],
            "source_id_2": scheme_ids[1],
        }

        return rec_log_object

    def _handle_raised_exception(
        self,
        e: Exception,
        result: LoaderResult,
        lists: RecordListsDict,
    ) -> RecordListsDict:
        """Handle a raised exception and log the error.

        :param e: the raised exception
        :param current_index: the index of the record in the source file
        :param current_record: the record
        :param record_log_object: the record log object
        :param failed_records: the list of previously failed records
        :param skipped_records: the list of skipped records
        :param no_updates_records: the list of no-updates records

        :returns: the updated lists of failed, and no-updates records

        Returns:
            Description of the return value.
        """
        print_exc()
        app.logger.error(f"ERROR: {e}")
        msg = str(e)

        if hasattr(e, "messages"):
            msg = e.messages  # type: ignore
        elif hasattr(e, "message"):
            msg = e.message  # type: ignore

        error_reasons = {
            "CommonsGroupNotFoundError": msg,
            "CommonsGroupServiceError": msg,
            "DeletedRecordExistsError": msg,
            "DraftDeletionFailedError": msg,
            "ExistingRecordNotUpdatedError": msg,
            "FileKeyNotFoundError": msg,
            "FailedCreatingUsageEventsError": msg,
            "FileUploadError": msg,
            "UploadFileNotFoundError": msg,
            "InvalidKeyError": msg,
            "InvalidParametersError": msg,
            "MissingNewUserEmailError": msg,
            "MissingParentMetadataError": msg,
            "MultipleActiveCollectionsError": msg,
            "NoAvailableRecordsError": msg,
            "PublicationValidationError": msg,
            "RestrictedRecordPublicationError": msg,
            "StaleDataError": msg,
            "TooManyViewEventsError": msg,
            "TooManyDownloadEventsError": msg,
            "UpdateValidationError": msg,
            "NoUpdatesError": msg,
            "ValidationError": (
                f"There was a problem validating the record related to these "
                f"fields: {msg}",
            ),
            "ValidationErrorWithMessageAsList": msg,
        }
        if e.__class__.__name__ in error_reasons.keys():
            result.log_object.update({"reason": error_reasons[e.__class__.__name__]})
        else:
            app.logger.error(format_exc())
            app.logger.error(e)
            raise e

        if e.__class__.__name__ not in ["SkipRecord", "NoUpdates"]:
            validation_exception_names = {
                "DraftValidationError",
                "PublicationValidationError",
                "UpdateValidationError",
                "ValidationError",
                "ValidationErrorWithMessageAsList",
            }
            if e.__class__.__name__ in validation_exception_names:
                result.errors.append({
                    "validation_error": normalize_validation_errors(msg)
                })
            else:
                result.errors.append({
                    "message": error_reasons[e.__class__.__name__],
                })
            lists = self._log_failed_record(result=result, lists=lists)
        elif e.__class__.__name__ == "NoUpdates":
            lists["no_updates_records"].append(result.log_object)

        return lists

    def _get_created_records(self) -> list[dict]:
        if not self.persist_status_logs:
            return []
        created_records = []
        try:
            with jsonlines.open(self.created_log_path, "r") as reader:
                created_records = [obj for obj in reader]
        except FileNotFoundError:
            app.logger.info("**no existing created records log file found...**")
        return created_records

    def _get_overrides(self, record: dict) -> tuple[bool, dict]:
        """Get any metadata overrides for a record.

        :param record: the record to get overrides for
        :returns: a tuple containing a boolean indicating whether the record
            should be skipped and a dictionary containing any overrides

        Returns:
            Description of the return value.
        """
        overrides = {}
        skip = False  # allow skipping records in the source record list
        try:
            with jsonlines.open(self.metadata_overrides_file, "r") as override_reader:
                for o in override_reader:
                    if o["source_id"] in [
                        i["identifier"]
                        for i in record["metadata"]["identifiers"]
                        if i["scheme"] == self.sourceid_scheme
                    ]:
                        overrides = o.get("overrides")
                        skip = (
                            True
                            if o.get("skip") in [True, "True", "true", 1, "1"]
                            else False
                        )
        except FileNotFoundError:
            app.logger.info("**no existing metadata overrides file found...**")
        return skip, overrides

    def _update_counts(self, counts: dict, result: LoaderResult) -> dict:
        """Update the counts based on the result of the load operation.

        Returns:
            Description of the return value.
        """
        if not result.existing_record:
            counts["new_records"] += 1
        if "unchanged_existing" in result.status:
            counts["unchanged_existing"] += 1
        if result.status == "updated_published":
            counts["updated_published"] += 1
        if result.status == "updated_draft":
            counts["updated_drafts"] += 1

        return counts

    def _report_counts(
        self,
        counts: dict | None = None,
        lists: RecordListsDict | None = None,
        nonconsecutive: list[int] | None = None,
        start_index: int = 0,
    ) -> None:
        """Log and report the final counts of the load operation."""
        if nonconsecutive is None:
            nonconsecutive = []
        if counts is None:
            counts = {}
        if lists is None:
            lists = {
                "successful_records": [],
                "failed_records": [],
                "skipped_records": [],
                "no_updates_records": [],
                "repaired_failed": [],
            }
        counter = counts["record_counter"]
        app.logger.info("All done loading records into InvenioRDM")
        set_string = ""
        if nonconsecutive:
            set_string = f"{' '.join([str(n) for n in nonconsecutive])}"
        else:
            target_string = f" to {start_index + counter - 1}" if counter > 1 else ""
            set_string = f"{start_index}{target_string}"

        counts["unchanged_existing"] += len(lists["no_updates_records"])
        successes = len(lists["successful_records"]) + len(lists["no_updates_records"])
        message = (
            f"Processed {str(counter)} records in "
            f"InvenioRDM ({set_string})\n"
            f"    {str(successes)} successful \n"
            f"    {str(counts['new_records'])} new records created \n"
            f"    {str(successes - counts['new_records'])} already "
            f"existed \n"
            f"        {str(counts['updated_published'])} updated published "
            f"records \n"
            f"        {str(counts['updated_drafts'])} updated existing draft records \n"
            f"        {str(counts['unchanged_existing'])} unchanged existing records \n"
            f"        {str(len(lists['repaired_failed']))} previously failed records "
            f"repaired \n"
            f"   {str(len(lists['failed_records']))} failed \n"
            f"   {str(len(lists['skipped_records']))} records skipped (as marked in "
            f"overrides)"
            f"\n"
        )
        if len(lists["no_updates_records"]) > 0:
            message += (
                f"   {str(len(lists['no_updates_records']))} records not updated "
                f"because 'no updates' flag was set \n"
            )
        app.logger.info(message)

        if lists["repaired_failed"] or (
            lists["failed_records"] and not self.residual_failed_records
        ):
            app.logger.info("Previously failed records repaired:")
            for r in lists["repaired_failed"]:
                app.logger.info(r)

        if lists["failed_records"]:
            app.logger.info("Failed records:")
            for r in lists["failed_records"]:
                app.logger.info(r)
            app.logger.info(f"Failed records written to {self.failed_log_path}")

    def _update_record_log_object(self, result: LoaderResult) -> dict:
        """Update the record log object with the result of the load operation.

        Returns:
            The updated log object dict.
        """
        result.log_object["invenio_recid"] = result.record_created.get(
            "record_data", {}
        ).get("id")
        result.log_object["doi"] = (
            result.record_created
            .get("record_data", {})
            .get("pids", {})
            .get("doi", {})
            .get("identifier", "")
        )
        return result.log_object

    def _roll_back_created_records(self, records: list[LoaderResult]) -> None:
        """Delete successfully created new records and drafts when `all_or_none` aborts.

        This function aims to clean up as much as possible after an `all_or_none`
        import fails. For published records, we only delete them if there was no
        prior published version. We do not try to revert any changes made
        and re-published for records that did complete successfully during this
        import. For drafts, we distinguish import-created vs pre-existing drafts.

        We distinguish between import-created and pre-existing records/drafts via
        **loader status** from `_reconcile_existing_record` (not from the record's
        `is_draft`/`is_published` fields alone):

        - `new_record`: this is a batch-created work — delete it (draft or
          published).
        - `updated_published`: reconcile found a published work with **no**
          open draft, called `edit()`, then updated that new edit draft.
          If it is still a draft at rollback time, `delete_draft` only
          (live published version remains). If this load already
          re-published it, skip.
        - `updated_draft` / `unchanged_existing_*`: a draft or published
          work already existed before this batch — never delete on rollback.

        Args:
            records (list[LoaderResult]): the list of records to roll back
        """
        for record in records:
            created = record.record_created or {}
            record_data = created.get("record_data") or {}
            record_id = record_data.get("id")
            loader_status = created.get("status")
            if not record_id:
                continue

            is_draft = bool(record_data.get("is_draft"))
            is_published = bool(record_data.get("is_published"))

            if loader_status == "new_record":
                # Unpublished new create → draft delete; published new → soft-delete.
                record_type = "draft" if (is_draft and not is_published) else None
            elif loader_status == "updated_published" and is_draft:
                # Import opened this edit draft via edit(); discard it only.
                record_type = "draft"
            else:
                app.logger.error(
                    f"Skipping rollback for record {record_id} "
                    f"(status={loader_status}, is_draft={is_draft}, "
                    f"is_published={is_published}); cannot undo "
                    "update/unchanged import without a prior snapshot."
                )
                continue

            try:
                RecordsHelper().delete_invenio_record(
                    record_id, record_type=record_type
                )
                app.logger.error(
                    f"Rolled back record {record_id} "
                    f"(loader_status={loader_status}, "
                    f"record_type={record_type or 'published'})"
                )
            except Exception as rollback_err:
                app.logger.error(
                    f"Could not roll back record {record_id}: {rollback_err}"
                )

    def _aggregate_stats(
        self,
        start_date: str = "",
        end_date: str = "",
    ) -> list | bool:
        """Aggregate the stats for the load operation.

        Returns:
            Description of the return value.
        """
        start_date = (
            start_date
            if start_date
            else arrow.utcnow().shift(days=-1).naive.date().isoformat()
        )
        end_date = (
            end_date
            if end_date
            else arrow.utcnow().shift(days=1).naive.date().isoformat()
        )
        aggregations = AggregationFabricator().create_stats_aggregations(
            start_date=arrow.get(start_date).naive,
            end_date=arrow.get(end_date).naive,
            bookmark_override=arrow.get(start_date).naive,
            eager=True,
        )

        return aggregations

    def load_all(
        self,
        start_index: int = 0,
        stop_index: int = -1,
        nonconsecutive: list | None = None,
        no_updates: bool = False,
        use_sourceids: bool = False,
        retry_failed: bool = False,
        aggregate: bool = False,
        start_date: str = "",
        end_date: str = "",
        clean_filenames: bool = True,
        verbose: bool = False,
        stop_on_error: bool = False,
        files: list[FileData] | None = None,
        metadata: list[dict] | None = None,
        review_required: bool = False,
        strict_validation: bool = True,
        all_or_none: bool = True,
        notify_record_owners: bool = True,
        publish: bool = True,
    ) -> APIResponsePayload:
        """Create new InvenioRDM records and upload files for serialized deposits.

        params:
            start_index (int): the starting index of the records to load in the
                source jsonl file
            stop_index (int): the stopping index of the records to load in the
                source jsonl file (inclusive)
            nonconsecutive (list): a list of nonconsecutive indices to load
                from the source jsonl file
            no_updates (bool): when True, refuse to change an existing matched
                record if metadata differs. Default False (updates allowed).
            use_sourceids (bool): whether to use ids from the record source's
                id system for identification of records to load
            retry_failed (bool): whether to retry failed records from a prior
                run
            aggregate (bool): whether to aggregate usage stats for the records
                after loading. This may take a long time.
            start_date (str): the starting date of usage events to aggregate if
                aggregate is True
            end_date (str): the ending date of usage events to aggregate if
                aggregate is True
            clean_filenames (bool): whether to sanitize filenames. Defaults to
                True. Directory sanitization under
                `RECORD_IMPORTER_FILES_LOCATION` is only for CLI/disk-backed
                imports (no in-memory `metadata`, no `FileData`). API uploads
                are sanitized per record in `handle_record_files` when `load()`
                finds `files.entries`.
            verbose (bool): whether to print and log verbose output during the
                loading process
            stop_on_error (bool): whether to stop the loading process if an
                error is encountered is encountered
            files (list[dict]): the list of files to upload
            metadata (list[dict]): the list of metadata objects for the records
                to load
            review_required (bool): when True, submit community review and
                leave the draft unaccepted. When False (default), accept only
                if the importing identity has `include_directly`. Ignored when
                `publish` is False.
            strict_validation (bool): whether to strictly validate the records
                against the InvenioRDM metadata schema
            all_or_none (bool): whether to stop the loading process if an
                error is encountered
            notify_record_owners (bool): whether to notify the owners of the records
                by email when their records are created
            publish (bool): when True (default), publish each draft and attach
                it to the community. When False, leave records as unpublished
                drafts and skip community submission/inclusion.

            files (list[dict]): the list of files to upload
            metadata (list[dict]): the list of metadata objects for the records
                to load
        returns:
            None

        Returns:
            Description of the return value.

        Raises:
            SkipRecord: Raised when the operation fails.
        """
        if metadata is None:
            metadata = []
        if files is None:
            files = []
        if nonconsecutive is None:
            nonconsecutive = []
        counts: dict[str, int] = {
            "record_counter": 0,
            "updated_drafts": 0,
            "updated_published": 0,
            "unchanged_existing": 0,
            "new_records": 0,
        }
        lists: RecordListsDict = {
            "successful_records": [],
            "failed_records": [],
            "skipped_records": [],
            "no_updates_records": [],
            "repaired_failed": [],
        }
        flags: dict[str, bool] = {
            "no_updates": no_updates,
            "retry_failed": retry_failed,
            "use_sourceids": use_sourceids,
            "aggregate": aggregate,
            "verbose": verbose,
            "stop_on_error": stop_on_error,
            "clean_filenames": clean_filenames,
            "review_required": review_required,
            "strict_validation": strict_validation,
            "all_or_none": all_or_none,
            "notify_record_owners": notify_record_owners,
            "publish": publish,
        }

        # Directory sanitize is CLI/disk-only. API imports pass `metadata`
        # and/or `FileData`; per-file sanitization for uploads is gated in
        # `load()` on `files.entries` (same check as upload vs metadata-only).
        if clean_filenames and not files and not metadata:
            app.logger.info("Sanitizing file names...")
            FilesHelper.sanitize_filenames(app.config["RECORD_IMPORTER_FILES_LOCATION"])

        app.logger.info("Starting to load records into Invenio...")
        record_set = self._get_record_set(
            metadata=metadata,
            flags=flags,
            range_args=[start_index, stop_index],
            nonconsecutive=nonconsecutive,
        )

        for record_metadata in record_set:
            current_record_index = (
                record_metadata.get("jsonl_index")
                or start_index + counts["record_counter"]
            )

            skip, overrides = self._get_overrides(record_metadata)
            rec_log_object = self._get_log_object(current_record_index, record_metadata)
            # Match files by checking both the entry dictionary keys and the 'key' field
            # within each entry, since the dictionary key may not
            # include the file extension.
            # Order current_files to match the metadata entries order so
            # that the record's file order is determined by the metadata,
            # not the order in which files were
            # sent (e.g. multipart form data order can differ from metadata order).
            entries = record_metadata.get("files", {}).get("entries", {})
            entry_keys = set(entries.keys())
            entry_key_values = {entry.get("key", key) for key, entry in entries.items()}
            all_possible_keys = {
                FilesHelper.sanitize_filename(k) for k in entry_keys | entry_key_values
            }
            # Build a list of (basename, FileData) for quick lookup; basename from path
            files_by_basename = {}
            for f in files:
                basename = FilesHelper.sanitize_filename(f.filename.split("/")[-1])
                if basename in all_possible_keys:
                    files_by_basename[basename] = f
            current_files = []
            for key in entries:
                file_key = entries[key].get("key", key)
                basename = file_key.split("/")[-1] if "/" in file_key else file_key
                basename = FilesHelper.sanitize_filename(basename)
                if basename in files_by_basename:
                    current_files.append(files_by_basename[basename])

            try:
                # Carries the log object so a failure raised out of `load()`
                # is still recorded by `_log_failed_record`.
                result = LoaderResult(
                    index=current_record_index,
                    source_id=str(rec_log_object.get("source_id", "")),
                    log_object=rec_log_object,
                )
                if skip:
                    lists["skipped_records"].append(rec_log_object)
                    raise SkipRecord("Record marked for skipping in override file")
                try:
                    result = self.load(
                        index=current_record_index,
                        log_object=rec_log_object,
                        import_data=record_metadata,
                        files=current_files,
                        no_updates=flags["no_updates"],
                        overrides=overrides,
                        strict_validation=flags["strict_validation"],
                        notify_record_owners=flags["notify_record_owners"],
                        clean_filenames=flags["clean_filenames"],
                        publish=flags["publish"],
                        review_required=flags["review_required"],
                    )
                # FIXME: This is a hack to handle StaleDataError which
                # is consistently resolved on a second attempt -- seems
                # to arise when a record is being added to several
                # communities at once
                except StaleDataError:
                    result = self.load(
                        index=current_record_index,
                        log_object=rec_log_object,
                        import_data=record_metadata,
                        files=files,
                        no_updates=flags["no_updates"],
                        overrides=overrides,
                        strict_validation=flags["strict_validation"],
                        notify_record_owners=flags["notify_record_owners"],
                        publish=flags["publish"],
                        review_required=flags["review_required"],
                    )
                if result.status in [
                    "new_record",
                    "updated_published",
                    "updated_draft",
                    "unchanged_existing_draft",
                    "unchanged_existing_published",
                ]:
                    lists = self._log_success(result, lists)
                    counts = self._update_counts(counts, result)
                    if (
                        result.record_created.get("record_data", {}).get("id")
                        in self.existing_failed_invenioids
                    ):
                        lists = self._log_repaired_record(result, lists)
                else:
                    reason = "|".join(json.dumps(e, default=str) for e in result.errors)
                    lists = self._log_failed_record(result, lists, reason)
                    if flags["all_or_none"]:
                        self._roll_back_created_records(lists["successful_records"])
                        break
                    elif stop_on_error:
                        break
            except Exception as e:
                lists = self._handle_raised_exception(e, result, lists)
                if flags["all_or_none"] and lists["failed_records"]:
                    self._roll_back_created_records(lists["successful_records"])
                    break
                elif stop_on_error and lists["failed_records"]:
                    break

            app.logger.info(
                f"....done with record {current_record_index}, {rec_log_object}"
            )
            counts["record_counter"] += 1

        # Report the overall counts to the log
        self._report_counts(
            counts=counts,
            lists=lists,
            nonconsecutive=nonconsecutive,
            start_index=start_index,
        )

        # Aggregate the imported records stats if requested
        if aggregate:
            self._aggregate_stats(start_date=start_date, end_date=end_date)
        else:
            app.logger.warning(
                "    Skipping usage stats aggregation. Usage stats "
                "for the imported records will not be visible "
                "until an aggregation is performed."
            )

        success_list = [
            ImportedRecord(
                item_index=r.index,
                record_id=r.record_created.get("record_data", {}).get("id", ""),
                source_id=r.source_id,
                record_url=r.record_created
                .get("record_data", {})
                .get("links", {})
                .get("self_html", ""),
                metadata=r.record_created.get("record_data", {}),
                files=r.uploaded_files,
                collection_id=r.primary_community["id"],
                errors=r.errors,
            ).model_dump()
            for r in lists["successful_records"]
        ]
        error_list = [
            ImportedRecord(
                item_index=r.index,
                record_id=r.record_created.get("record_data", {}).get("id", ""),
                source_id=r.source_id,
                record_url=r.record_created
                .get("record_data", {})
                .get("links", {})
                .get("self_html", ""),
                metadata=r.record_created.get("record_data", {}),
                files=r.uploaded_files,
                collection_id=r.primary_community.get("id", ""),
                errors=r.errors,
            ).model_dump()
            for r in lists["failed_records"]
        ]

        # Determine the overall status of the import operation
        if success_list and not error_list:
            overall_status = "success"
            message = "All records were successfully imported"
        elif success_list and not flags["all_or_none"]:
            overall_status = "partial_success"
            message = "Some records were successfully imported, but some failed"
        elif error_list and flags["all_or_none"]:
            overall_status = "error"
            message = (
                "Some records could not be imported, and the 'all_or_none' flag "
                "was set to True, so the import was aborted and no records "
                "were created. Please check the list of failed records in the "
                "'errors' field for more information. Each failed item should have "
                "its own list of specific errors."
            )
        else:
            overall_status = "error"
            message = (
                "No records were successfully imported. Please check the list "
                "of failed records in the 'errors' field for more information. "
                "Each failed item should have its own list of specific errors."
            )

        return APIResponsePayload(
            status=overall_status,
            message=message,
            errors=error_list,
            imported_records=success_list,
        )
