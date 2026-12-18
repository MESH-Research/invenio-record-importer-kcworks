#! /usr/bin/env python
# Part of invenio-record-importer-kcworks
# Copyright (C) 2023-2024 Mesh Research
#
# invenio-record-importer-kcworks is free software; you can redistribute it
# and/or modify it under the terms of the MIT License; see LICENSE file for
# more details.

"""Helper class to perform operations on Records."""

import datetime
from copy import deepcopy
from pprint import pformat
from typing import Any

import arrow
from flask import current_app as app
from invenio_access.permissions import system_identity
from invenio_access.utils import get_identity
from invenio_accounts.models import User
from invenio_accounts.proxies import current_accounts
from invenio_db import db
from invenio_i18n.proxies import current_i18n
from invenio_pidstore.errors import PIDDoesNotExistError, PIDUnregistered
from invenio_rdm_records.proxies import current_rdm_records_service as records_service
from invenio_rdm_records.records.api import RDMRecord
from invenio_rdm_records.records.systemfields.access.owners import Owner
from invenio_rdm_records.records.systemfields.deletion_status import (
    RecordDeletionStatusEnum,
)
from invenio_rdm_records.resources.serializers.csl import (
    CSLJSONSerializer,
    get_citation_string,
    get_style_location,
)
from invenio_rdm_records.services.errors import RecordDeletedException
from invenio_rdm_records.services.pids.providers.base import PIDProvider
from invenio_records.systemfields.relations.errors import InvalidRelationValue
from invenio_records_resources.services.uow import (
    RecordCommitOp,
    UnitOfWork,
    unit_of_work,
)
from invenio_search import current_search_client
from invenio_search.utils import prefix_index
from marshmallow.exceptions import ValidationError
from opensearchpy.exceptions import ConnectionError, ConnectionTimeout
from sqlalchemy import select
from sqlalchemy.exc import NoResultFound

from invenio_record_importer_kcworks.errors import (
    DeletedRecordExistsError,
    DraftDeletionFailedError,
    ExistingRecordNotUpdatedError,
    NoUpdates,
    OwnershipChangeFailedError,
    PublicationValidationError,
    UpdateValidationError,
)
from invenio_record_importer_kcworks.services.communities import (
    CommunityRecordHelper,
)
from invenio_record_importer_kcworks.services.reviews import ReviewsHelper
from invenio_record_importer_kcworks.services.users import UsersHelper
from invenio_record_importer_kcworks.utils.utils import (
    compare_metadata,
)


class RecordsHelper:
    """A helper class for working with Invenio records during record imports.

    Includes public methods for creating/updating records from metadata and for
    deleting records.
    """

    def __init__(self):
        """Initialize the RecordsHelper."""
        pass

    @staticmethod
    def change_record_ownership(
        record_id: str,
        new_owners: list[User],
    ) -> Owner:
        """Change the owner of the specified record to a new user.

        Returns:
            Description of the return value.
        """
        app.logger.debug(f"Changing ownership of record {record_id}")

        is_draft = False
        try:
            record = records_service.read(
                id_=record_id, identity=system_identity
            )._record
        except PIDUnregistered:
            is_draft = True
            record = records_service.read_draft(
                id_=record_id, identity=system_identity
            )._record

        parent = record.parent
        # FIXME: Currently ParentAccessSchema requires a single owner
        parent.access.owned_by = new_owners[0]
        parent.commit()
        db.session.commit()

        indexer = (
            records_service.draft_indexer if is_draft else records_service.indexer
        )
        if indexer:
            indexer.index(record)
        if is_draft:
            result = records_service.read_draft(
                id_=record_id, identity=system_identity
            )._record
        else:
            result = records_service.read(
                id_=record_id, identity=system_identity
            )._record

        return result.parent.access.owned_by

    @staticmethod
    def _find_existing_users(
        submitted_owners: list[dict], user_system: str = "knowledgeCommons"
    ) -> tuple[list[User], list[dict]]:
        """Find the users in the submitted_owners list matching submitted_data.

        Tries to find the user by email, then by kcworks username (username with
        'kcworks' idp string), then by simple kc username.

        TODO: Add support for finding by NEH user ID and ORCID.

        Returns a tuple of two lists:
        - The first list contains the users that already exist in KCWorks
        - The second list contains the supplied metadata dicts for the owners
            that do not exist in KCWorks

        Returns:
            Description of the return value.
        """
        existing_users = []
        missing_owners = []
        for _index, owner in enumerate(submitted_owners):
            existing_user = None
            user_email = owner.get("email")
            user_id = owner.get("user")
            user_username = next(
                (
                    i.get("identifier")
                    for i in owner.get("identifiers", [])
                    if i.get("scheme") == "kc_username"
                ),
                None,
            )
            try:
                if user_id:
                    existing_user = current_accounts.datastore.get_user_by_id(
                        int(user_id)
                    )
                elif user_email:
                    existing_user = current_accounts.datastore.get_user_by_email(
                        user_email
                    )
            except NoResultFound:
                pass
            if not existing_user and user_username:
                try:
                    stmt = select(User).where(
                        User._user_profile.op("->>")("identifier_kc_username")
                        == user_username
                    )
                    existing_user_result = db.session.execute(stmt).scalar_one_or_none()
                    if existing_user_result is not None:
                        existing_user = current_accounts.datastore.get_user_by_id(
                            existing_user_result.id
                        )
                except NoResultFound:
                    pass
            if not existing_user:
                missing_owners.append(owner)
            else:
                existing_users.append(existing_user)

        return existing_users, missing_owners

    @staticmethod
    def assign_record_ownership(
        draft_id: str,
        submitted_data: dict,
        user_id: int,
        submitted_owners: list[dict] | None = None,
        user_system: str = "knowledgeCommons",
        collection_id: str = "",
        existing_record: dict | None = None,
        notify_record_owners: bool = True,
    ) -> dict[str, Any]:
        """Assign the ownership of the record.

        Assigns ownership to the users specified in the submitted_owners list.
        If no users are specified in submitted_owners, assigns ownership to
        the user specified by the user_id parameter as a fallback.

        IMPORTANT: Argument semantics:
        - user_id: The ID of the user PERFORMING THE ACTION (e.g., the user
          initiating the import or CLI operation). This is used as a fallback
          owner only if submitted_owners is None or empty, or if user creation
          fails. For system operations, this may be 0 or a system user ID.
        - submitted_owners: The list of users who should OWN THE RECORD. Each
          user dict should contain at minimum email and full_name. The first
          user in the list becomes the primary owner; additional users are
          added as access grants.

        Note that only one user can be assigned ownership of a record. If
        more than one owner is specified, only the first will be assigned
        ownership. Additional users listed will be added as access grants.

        Params:
            draft_id: the ID of the draft record to assign ownership to
            submitted_data: the submitted metadata for the record
            user_id: the ID of the user performing the action (e.g., the
                importer or CLI operator). Used as a fallback owner only if
                submitted_owners is None/empty or if user creation fails.
                For system operations, use 0 or a system user ID.
            submitted_owners: a list of users to assign ownership to. Each
                user is a dict with the following keys:
                - user: the user ID as a string (optional, fastest lookup for existing
                    users)
                - email: the email address of the user (required for user creation,
                    optional but recommended for existing user lookup)
                - full_name: the full name of the user (required only for user creation,
                    not needed for existing users)
                - identifiers: a list of identifiers for the user (optional, helps with
                    lookup by username or other identifiers)
                    - scheme: the scheme of the identifier
                    - identifier: the identifier

                For existing users, only "user" (ID) is required. "email" is recommended
                as a fallback. "full_name" and "identifiers" are only needed if the
                user doesn't exist and needs to be created.
            user_system: the source system of the user
            existing_record: the existing record to assign ownership to (as a
                dict, typically from record.to_dict())
            collection_id: the ID of the collection to add the owner to as a member.
                This must be a UUID, not the collection's slug. If not provided,
                the owner will not be added to any collection.
            notify_record_owners: whether to notify the owners of the record of
                the work's creation. Defaults to True.

        Returns:
            A dict with the following keys:
            - owner_id: the ID of the user that was assigned ownership to the record
            - owner_type: the type of the user that was assigned ownership to the record
            - access_grants: a list of access grants for the record

        Raises:
            OwnershipChangeFailedError: Raised when the operation fails.
        """
        # Create/find the necessary user account
        app.logger.info("creating or finding the user (submitter)...")
        idp = user_system
        if user_system == "knowledgeCommons":
            idp = app.config.get("KC_REMOTE_IDPS", [])[0]
        new_owners = []
        new_grants = []
        missing_owners: list[dict] = []
        if not submitted_owners:
            new_owners = [current_accounts.datastore.get_user(user_id)]
            app.logger.warning(
                "No submitter email or username found in source metadata. "
                "Assigning ownership to the currently active user..."
            )
        else:
            owners_with_accounts, missing_owners = RecordsHelper._find_existing_users(
                submitted_owners
            )
            new_owners.extend(owners_with_accounts)

        for missing_owner in missing_owners:
            missing_owner_kcid = next(
                (
                    i.get("identifier")
                    for i in missing_owner.get("identifiers", [])
                    if i.get("scheme") == "kc_username"
                ),
                "",
            )
            missing_owner_orcid = next(
                (
                    i.get("identifier")
                    for i in missing_owner.get("identifiers", [])
                    if i.get("scheme") == "orcid"
                ),
                "",
            )
            other_user_ids = [
                d
                for d in missing_owner.get("identifiers", [])
                if d.get("scheme") not in ["kc_username", "orcid"]
            ]
            try:
                new_owner_result = UsersHelper().create_invenio_user(
                    user_email=missing_owner["email"],
                    idp_username=missing_owner_kcid,
                    full_name=missing_owner.get("full_name", ""),
                    idp=idp,
                    orcid=missing_owner_orcid,
                    other_user_ids=other_user_ids,
                )
                new_owners.append(new_owner_result["user"])
            except KeyError as e:
                app.logger.error(f"Error creating user for {missing_owner}: {str(e)}")
                new_owners = [current_accounts.datastore.get_user(user_id)]
                app.logger.error(
                    f"Assigning ownership to the currently active user: {new_owners}"
                )

        new_owner = new_owners[0]
        new_grant_holders = new_owners[1:]

        # Check to make sure the record is not already owned by the new owners
        existing_owner_id = (
            existing_record
            .get("parent", {})
            .get("access", {})
            .get("owned_by", {})
            .get("user")
            if existing_record
            else None
        )
        # owned_by.user may be an int, numeric string, or system_user_id
        # ("system"); compare as strings so system ownership does not crash.
        if (
            existing_owner_id is not None
            and str(new_owner.id) == str(existing_owner_id)
        ):
            app.logger.info("skipping re-assigning ownership of the record ")
            app.logger.info(f"(already belongs to owner {new_owner.id})")
            try:
                record: RDMRecord = records_service.read(
                    id_=draft_id, identity=system_identity
                )._record
            except PIDUnregistered:
                record = records_service.read_draft(
                    id_=draft_id, identity=system_identity
                )._record
            changed_ownership = record.parent.access.owned_by
        else:
            # Change the ownership of the record
            try:
                changed_ownership = RecordsHelper.change_record_ownership(
                    draft_id, [new_owner]
                )
                # Remember: changed_ownership is a list of Owner systemfield objects,
                # not User objects
                # FIXME: The ParentAccessSchema requires a single owner, but we are
                # passing in a list of users as if multiple owners are allowed.
                assert changed_ownership.owner_id == new_owner.id
                assert changed_ownership.owner_type == "user"

                # Add the member to the appropriate group collection
                if collection_id:
                    CommunityRecordHelper.add_member(
                        community_id=collection_id,
                        member_id=new_owner.id,
                        role="reader",
                    )

                    if notify_record_owners:
                        UsersHelper().send_welcome_email(
                            new_owner.email,
                            new_owner,
                            collection_id,
                            draft_id,
                        )

            except AttributeError as e:
                raise OwnershipChangeFailedError(
                    f"Error changing ownership of the record. Could not "
                    f"assign ownership to {new_owner}"
                ) from e

        if new_grant_holders:
            new_grants_result = records_service.access.bulk_create_grants(
                system_identity,
                draft_id,
                {
                    "grants": [
                        {
                            "subject": {"id": str(grant_holder.id), "type": "user"},
                            "permission": "manage",
                        }
                        for grant_holder in new_grant_holders
                    ]
                },
            )
            assert len(new_grants_result) == len(new_grant_holders)
            for grant in new_grants_result:
                grant_holder = [
                    g for g in new_grant_holders if str(g.id) == grant["subject"]["id"]
                ][0]
                new_grants.append({
                    "subject": {
                        "id": str(grant_holder.id),
                        "type": "user",
                        "email": grant_holder.email,
                    },
                    "permission": "manage",
                })

                # Add the member to the appropriate group collection
                if collection_id:
                    CommunityRecordHelper.add_member(
                        community_id=collection_id,
                        member_id=grant_holder.id,
                        role="reader",
                    )

                    if notify_record_owners:
                        UsersHelper().send_welcome_email(
                            grant_holder.email,
                            grant_holder,
                            collection_id,
                            draft_id,
                        )

        return {
            "owner_id": changed_ownership.owner_id,
            "owner_email": new_owner.email,
            "owner_type": changed_ownership.owner_type,
            "access_grants": new_grants,
        }

    @staticmethod
    def _coerce_types(metadata: dict) -> dict:
        """Coerce metadata values to the correct types.

        This is necessary for integer fields, since the metadata
        is stored as a JSON string and so all values are strings.

        Returns:
            Description of the return value.
        """
        # FIXME: Replace this with a proper loader
        if metadata["custom_fields"].get("hclegacy:total_downloads"):
            metadata["custom_fields"]["hclegacy:total_downloads"] = int(
                metadata["custom_fields"]["hclegacy:total_downloads"]
            )
        if metadata["custom_fields"].get("hclegacy:total_views"):
            metadata["custom_fields"]["hclegacy:total_views"] = int(
                metadata["custom_fields"]["hclegacy:total_views"]
            )
        return metadata

    @staticmethod
    def _parse_timestamp(timestamp: str) -> datetime.datetime | None:
        """Parse a string timestamp into a datetime object using arrow.

        Arrow can handle various timestamp formats including:
        - 'YYYY-MM-DDTHH:mm:ssZ' (ISO 8601 with Z for UTC)
        - 'YYYY-MM-DDTHH:mm:ss.SSSSSS+00:00' (with microseconds and explicit timezone)
        - And many other common formats

        Returns:
            Description of the return value.
        """
        try:
            # Parse with arrow and convert to UTC
            dt = arrow.get(timestamp).to("UTC").datetime
            return dt
        except (ValueError, arrow.parser.ParserError) as e:
            app.logger.error(f"error parsing timestamp {timestamp}: {str(e)}")
            return None

    @staticmethod
    def _validate_timestamp(timestamp: str) -> bool:
        """Validate if a string is a valid UTC timestamp.

        The timestamp can be in formats:
        - 'YYYY-MM-DDTHH:mm:ssZ' (ISO 8601 with Z for UTC)
        - 'YYYY-MM-DDTHH:mm:ss.SSSSSS+00:00' (with microseconds and explicit timezone)

        Returns:
            Description of the return value.
        """
        return RecordsHelper._parse_timestamp(timestamp) is not None

    @staticmethod
    def _update_record_created_date(
        record: RDMRecord,
        new_created_date: datetime.datetime | str,
        uow: UnitOfWork,
    ) -> bool:
        """Core helper to update a record's created date.

        This is the shared logic used by all methods that update record created dates.
        It updates the record model and registers the change with the UOW.

        Args:
            record: The RDMRecord object to update
            new_created_date: New created date as datetime or ISO string
            uow: Unit of work instance to register the change

        Returns:
            bool: True if successful (updated or already correct),
                False if parsing failed
        """
        # Convert string to datetime if needed
        if isinstance(new_created_date, str):
            parsed = RecordsHelper._parse_timestamp(new_created_date)
            if not parsed:
                app.logger.error(f"Failed to parse timestamp: {new_created_date}")
                return False
            new_created_date = parsed

        # Check if update is needed
        if record.model.created == new_created_date:
            return True  # Already correct, that's success

        # Update the record
        try:
            record.model.created = new_created_date
            uow.register(RecordCommitOp(record))
            return True
        except Exception as e:
            app.logger.error(f"Failed to update record created date: {str(e)}")
            raise

    @staticmethod
    def _source_ids_from_metadata(
        metadata: dict, schemes: list[str]
    ) -> list[tuple[str, str]]:
        """Return `(scheme, identifier)` pairs present for the given schemes.

        Args:
            metadata: Full record metadata payload.
            schemes: Identifier schemes to look for (e.g. `import-recid`).

        Returns:
            List of matching `(scheme, identifier)` pairs in scheme order.
        """
        identifiers = metadata.get("metadata", {}).get("identifiers", []) or []
        found: list[tuple[str, str]] = []
        for scheme in schemes:
            for item in identifiers:
                if (
                    isinstance(item, dict)
                    and item.get("scheme") == scheme
                    and item.get("identifier")
                ):
                    found.append((scheme, str(item["identifier"])))
                    break
        return found

    @staticmethod
    def _record_has_identifier(record: dict, scheme: str, identifier: str) -> bool:
        """Return True if `record` has the given scheme/identifier pair."""
        for item in record.get("metadata", {}).get("identifiers", []) or []:
            if (
                isinstance(item, dict)
                and item.get("scheme") == scheme
                and item.get("identifier") == identifier
            ):
                return True
        return False

    @staticmethod
    def _is_deleted_record_hit(record: dict) -> bool:
        """Return True if record has been soft-deleted."""
        deletion_status = record.get("deletion_status")
        published = RecordDeletionStatusEnum.PUBLISHED.value
        if deletion_status and deletion_status != published:
            return True
        return bool(record.get("tombstone"))

    @staticmethod
    def _deleted_record_error_message(
        record: Any,
        *,
        match_label: str,
        match_value: str,
    ) -> str:
        """Build a message for a soft-deleted identifier match.

        Args:
            record: Soft-deleted record API object or dump dict.
            match_label: Human-readable match key (e.g. `DOI`, `import-recid`).
            match_value: Matched identifier value.

        Returns:
            Message with restore and new-identifier guidance.
        """
        recid: str | None = None
        if hasattr(record, "pid"):
            recid = getattr(record.pid, "pid_value", None)
        if recid is None and isinstance(record, dict):
            recid = record.get("id")
        if recid is None:
            recid = str(getattr(record, "id", "unknown"))

        removal_reason: str | None = None
        removal_date: str | None = None
        tombstone = (
            record.get("tombstone")
            if isinstance(record, dict)
            else getattr(record, "tombstone", None)
        )
        if tombstone is not None:
            if isinstance(tombstone, dict):
                reason = tombstone.get("removal_reason") or {}
                removal_reason = (
                    reason.get("id") if isinstance(reason, dict) else reason
                )
                removal_date = tombstone.get("removal_date")
            else:
                reason = getattr(tombstone, "removal_reason", None)
                if isinstance(reason, dict):
                    removal_reason = reason.get("id")
                elif reason is not None:
                    removal_reason = getattr(reason, "id", str(reason))
                removal_date = getattr(tombstone, "removal_date", None)
                if removal_date is not None:
                    removal_date = str(removal_date)

        details: list[str] = []
        if removal_reason:
            details.append(f"removal reason: {removal_reason}")
        if removal_date:
            details.append(f"removal date: {removal_date}")
        detail_suffix = f" ({'; '.join(details)})" if details else ""

        return (
            f"A deleted record (id={recid}) already exists with the same "
            f"{match_label} ({match_value!r}){detail_suffix}. "
            "Restore that record before re-importing if you intend to update it. "
            "To create a separate work instead, import with a new identifier "
            "(and a new DOI, if one is set)."
        )

    def _find_existing_by_source_id(self, scheme: str, identifier: str) -> dict | None:
        """Find a published or draft record matching a source identifier.

        Searches published records then drafts (including soft-deleted published
        hits via `include_deleted`), verifies the scheme/identifier pair on
        the hit (OpenSearch object fields are not nested, so query hits can be
        false positives), then reloads via `read` / `read_draft` so callers
        get the same full dump shape as DOI lookup (includes `status`).

        Parameters:
            scheme: Identifier scheme (e.g. `import-recid`).
            identifier: Identifier value.

        Returns:
            Full record dict for the best match (published preferred), or
            `None`.

        Raises:
            DeletedRecordExistsError: When the only matches are soft-deleted.
        """
        escaped = identifier.replace("\\", "\\\\").replace('"', '\\"')
        q = (
            f"metadata.identifiers.scheme:{scheme} AND "
            f'metadata.identifiers.identifier:"{escaped}"'
        )
        candidates: list[dict] = []

        def _extend_from_results(results) -> None:
            for hit in results:
                data = hit.to_dict() if hasattr(hit, "to_dict") else dict(hit)
                if not self._record_has_identifier(data, scheme, identifier):
                    continue
                if data.get("id") in {c.get("id") for c in candidates}:
                    continue
                candidates.append(data)

        try:
            # include_deleted so soft-deleted published matches are visible;
            # otherwise service search filters them out and re-import can 500
            # later on DOI PID conflicts (or miss the deleted match entirely).
            published = records_service.search(
                system_identity, q=q, include_deleted=True
            )
            _extend_from_results(published._results)
        except Exception as e:
            app.logger.error(f"error checking for existing record with same {scheme}:")
            raise e

        try:
            drafts = records_service.search_drafts(system_identity, q=q)
            _extend_from_results(drafts._results)
        except Exception as e:
            app.logger.error(
                f"error checking drafts for existing record with same {scheme}:"
            )
            raise e

        if not candidates:
            return None

        if len(candidates) > 1:
            app.logger.warning(
                f"found {len(candidates)} records with {scheme}={identifier!r}; "
                "using published match if available, otherwise the first draft"
            )

        live_candidates = [c for c in candidates if not self._is_deleted_record_hit(c)]
        deleted_candidates = [c for c in candidates if self._is_deleted_record_hit(c)]
        if not live_candidates:
            raise DeletedRecordExistsError(
                self._deleted_record_error_message(
                    deleted_candidates[0],
                    match_label=scheme,
                    match_value=identifier,
                )
            )

        published_matches = [
            c
            for c in live_candidates
            if c.get("is_published") and not c.get("is_draft")
        ]
        hit = (published_matches or live_candidates)[0]
        rec_id = hit["id"]

        # Match DOI lookup: reconcile expects a service read/read_draft dump,
        # not a thinner search hit (e.g. top-level `status`).
        try:
            loaded = records_service.read(system_identity, id_=rec_id).to_dict()
        except RecordDeletedException as e:
            raise DeletedRecordExistsError(
                self._deleted_record_error_message(
                    e.record,
                    match_label=scheme,
                    match_value=identifier,
                )
            ) from e
        except PIDUnregistered:
            loaded = records_service.read_draft(system_identity, id_=rec_id).to_dict()

        if not self._record_has_identifier(loaded, scheme, identifier):
            app.logger.warning(
                f"source id {scheme}={identifier!r} matched search hit "
                f"{rec_id} but was missing after read/read_draft; ignoring"
            )
            return None
        return loaded

    def _find_existing_by_doi(self, doi: str) -> list[dict[str, Any]] | None:
        """Find published or draft records matching a DOI.

        Uses raw OpenSearch on the rdmrecords index (soft-deleted hits are
        included there). Loads each hit via `read` / `read_draft` for the full
        dump shape (includes `status`). Deletes extra same-DOI drafts when
        more than one live match exists.

        Parameters:
            doi: DOI value (`prefix/suffix`). Blank or malformed values skip
                lookup.

        Returns:
            Deduplicated list of live record dicts (published preferred ahead
            of drafts), or `None` if there is nothing to look up or no hits.

        Raises:
            DeletedRecordExistsError: When the only matches are soft-deleted.
            DraftDeletionFailedError: When cleaning up an extra same-DOI draft
                fails.
        """
        if not doi or not isinstance(doi, str):
            return None
        doi = doi.strip()
        if not doi or "/" not in doi:
            return None
        prefix, suffix = doi.split("/", 1)
        if not prefix or not suffix:
            return None
        try:
            print(f"searching for existing record with DOI: {doi}")
            print(f'query: q=f\'pids.doi.identifier:"{prefix}/{suffix}"\'')

            index = prefix_index("rdmrecords")
            same_doi = current_search_client.search(
                index=index,
                q=f'pids.doi.identifier:"{prefix}/{suffix}"',
            )
            app.logger.debug(f"same_doi: {pformat(same_doi)}")
        except Exception as e:
            app.logger.error("error checking for existing record with same DOI:")
            raise e
        if same_doi["hits"]["total"]["value"] == 0:
            return None

        draft_recs = []
        published_recs = []
        deleted_recs: list[Any] = []
        rec_ids = [r["_source"]["id"] for r in same_doi["hits"]["hits"]]
        for rec_id in rec_ids:
            try:
                published_rec = records_service.read(
                    system_identity, id_=rec_id
                ).to_dict()
                if published_rec["pids"]["doi"]["identifier"] != doi:
                    published_doi = published_rec["pids"]["doi"]["identifier"]
                    print(
                        f"published rec doi for {rec_id} ("
                        f"{published_doi}) does not actually match "
                        f"doi for new record ({doi}). "
                        "draft was corrupted."
                    )
                    pass  # Don't use this record
                else:
                    published_recs.append(published_rec)
            except RecordDeletedException as e:
                deleted_recs.append(e.record)
            except PIDUnregistered:
                draft_recs.append(
                    records_service.read_draft(
                        system_identity, id_=rec_id
                    ).to_dict()
                )
            except KeyError:
                try:
                    # FIXME: indicates missing published record for
                    # registered PID; we try to delete PID locally
                    # and ignore the corrupted draft
                    provider = PIDProvider("base", client=None, pid_type="doi")
                    stranded_pid = provider.get(doi)
                    stranded_pid.status = "N"
                    stranded_pid.delete()
                except NoResultFound:
                    # FIXME: happens for duplicate record ID with
                    # same DOI??
                    pass
        raw_recs = published_recs + draft_recs
        recs: list[dict] = []
        # deduplicate based on invenio record id and prefer published
        # records over drafts
        for r in raw_recs:
            if r["id"] not in [p["id"] for p in recs]:
                recs.append(r)

        app.logger.info(
            f"found {same_doi['hits']['total']['value']} existing"
            " records with same DOI..."
        )
        # Soft-deleted DOI matches (raw OpenSearch still finds them)
        # must not fall through to create — that previously 500'd.
        if not recs and deleted_recs:
            raise DeletedRecordExistsError(
                self._deleted_record_error_message(
                    deleted_recs[0],
                    match_label="DOI",
                    match_value=doi,
                )
            )
        # check for corrupted draft with different DOI and add to recs
        # so that we can delete it
        try:
            existing_draft_hit = records_service.search_drafts(
                system_identity,
                q=f"id:{rec_ids[0]}",
            )._results[0]
            if (
                existing_draft_hit.to_dict()
                .get("pids", {})
                .get("doi", {})
                .get("identifier")
                != doi
            ):
                recs.append(existing_draft_hit.to_dict())
        except IndexError:
            pass
        # delete extra records with the same doi
        if len(recs) > 1:
            rec_list = [
                (
                    r["id"],
                    ("published" if r["is_published"] else "draft"),
                )
                for r in recs
            ]
            app.logger.info(
                f"found more than one existing record with same DOI: {rec_list}"
            )
            app.logger.info("deleting extra records...")
            for r in recs[1:]:
                try:
                    self.delete_invenio_record(r["id"], record_type="draft")
                except PIDUnregistered as e:
                    app.logger.error(
                        f"error deleting extra record with same "
                        f"DOI: {r['id']} was unregistered: {str(e)}"
                    )
                    raise DraftDeletionFailedError(
                        f"Draft deletion failed because PID for "
                        f"record {r['id']} was unregistered: {str(e)}"
                    ) from None
                except Exception as e:
                    if r["is_published"] and not r["is_draft"]:
                        app.logger.error(
                            f"error deleting extra published "
                            f"record {r['id']} with same DOI: {str(e)}"
                        )
                        raise DraftDeletionFailedError(
                            f"Draft deletion failed for published "
                            f"record {r['id']} with same DOI: {str(e)}"
                        ) from None
                    else:
                        app.logger.info(
                            f"could not delete draft record "
                            f"{r['id']} with same DOI. It will be "
                            "cleaned up by the system later."
                        )
                        pass

        return recs or None

    def _reconcile_existing_record(
        self,
        existing_metadata: dict,
        metadata: dict,
        no_updates: bool = False,
        uow: UnitOfWork | None = None,
        match_label: str = "identifier",
    ) -> dict:
        """Reuse or update an existing record found by DOI or source id.

        Parameters:
            existing_metadata: Existing published/draft record as a dict.
            metadata: Incoming import metadata.
            no_updates: When True, refuse to update if metadata differs.
            uow: Unit of work for draft file bucket commits.
            match_label: Label for log messages (e.g. `DOI`, `import-recid`).

        Returns:
            Status dict with `status`, `record_data`, and `record_uuid`.

        Raises:
            NoUpdates: When metadata differs and `no_updates` is True.
            ExistingRecordNotUpdatedError: When an update attempt still differs.
            UpdateValidationError: When draft update validation fails.

            RuntimeError: Raised when the operation fails.
        """
        differences = compare_metadata(existing_metadata, metadata)
        if differences:
            app.logger.info(
                f"existing record with same {match_label} has different"
                f" metadata: existing record: {differences['A']}"
                f"; new record: {differences['B']}"
            )
            if no_updates:
                raise NoUpdates(
                    "no_updates flag is set, so not updating "
                    "existing record with changed metadata..."
                )
            # Deep copy so nested mutations (e.g. rights sanitize) do not
            # alter the existing record dump used for comparison / logging.
            update_payload = deepcopy(existing_metadata)
            for key, val in differences["B"].items():
                if key in [
                    "access",
                    "custom_fields",
                    "files",
                    "metadata",
                    "pids",
                ]:
                    for k2 in val.keys():
                        if val[k2] is None:
                            update_payload.setdefault(key, {}).pop(k2)
                        else:
                            # DOI: copy the full incoming pid object when the
                            # identifier changed. Same-identifier shape noise
                            # is filtered in compare_metadata, so existing
                            # provider/client on the deepcopy are preserved.
                            update_payload.setdefault(key, {})[k2] = metadata[key][k2]
            app.logger.info("updating existing record with new metadata...")
            # Confirm the merged payload matches the import source for the
            # fields compare_metadata cares about (not existing vs payload —
            # those differ by construction whenever an update is needed).
            new_comparison = compare_metadata(update_payload, metadata)
            if new_comparison:
                raise ExistingRecordNotUpdatedError(
                    "    metadata still does not match migration "
                    "source after update attempt..."
                )
            else:
                update_payload = {
                    k: v
                    for k, v in update_payload.items()
                    if k
                    in [
                        "access",
                        "custom_fields",
                        "files",
                        "metadata",
                        "pids",
                    ]
                }
                # TODO: Check whether this is the right way
                # to update
                if existing_metadata["files"].get("enabled") and (
                    len(existing_metadata["files"]["entries"].keys()) > 0
                ):
                    # update_draft below will copy files from the
                    # existing draft's file manager over to the new
                    # draft's file manager. We need *some* files in
                    # the metadata here to avoid a validation
                    # error, but it will be overwritten by the
                    # files in the file manager. We have to use
                    # the existing draft's files here to avoid
                    # problems setting the default files for the
                    # new draft in
                    # BaseRecordFilesComponent.update_draft
                    app.logger.info("existing record has files attached...")
                    update_payload["files"] = existing_metadata["files"]
                    # update_payload["files"] = metadata["files"]
                    print(
                        f"update_payload['files']: {pformat(update_payload['files'])}"
                    )
                # Vocab rights often carry dump-only fields (title/icon/…) that
                # the draft validator rejects; keep free-text rights intact.
                rights = update_payload.get("metadata", {}).get("rights")
                if rights:
                    update_payload["metadata"]["rights"] = [
                        {"id": r["id"]} if r.get("id") else r for r in rights
                    ]
                app.logger.info("metadata updated to match migration source")
                try:
                    # If there is an existing draft for a
                    # published record, or an unpublished draft,
                    # we update the draft
                    result = records_service.update_draft(
                        system_identity,
                        id_=existing_metadata["id"],
                        data=update_payload,
                    )
                    app.logger.info(
                        "continuing with existing draft record (new metadata)..."
                    )
                    if not result._record.files.bucket:
                        result._record.files.create_bucket()
                        uow.register(RecordCommitOp(result._record))  # type:ignore

                    return {
                        "status": "updated_draft",
                        "record_data": result.to_dict(),
                        "record_uuid": result._record.id,
                    }
                except (PIDDoesNotExistError, NoResultFound):
                    # If there is no existing draft for the
                    # published record, we create a new draft
                    # to edit
                    app.logger.info(
                        "creating new draft of published "
                        "record or recovering unpublished draft..."
                    )
                    create_draft_result = records_service.edit(
                        system_identity,
                        id_=existing_metadata["id"],
                    )
                    app.logger.info(
                        "updating new draft of published record with new metadata..."
                    )
                    result = records_service.update_draft(
                        system_identity,
                        id_=create_draft_result.id,
                        data=update_payload,
                    )
                    result = records_service.update_draft(
                        system_identity,
                        id_=create_draft_result.id,
                        data=update_payload,
                    )
                    if result.to_dict().get("errors"):
                        # NOTE: some validation errors don't
                        # prevent the update and aren't indicative
                        # of actual problems
                        errors = [
                            e
                            for e in result.to_dict()["errors"]
                            if e.get("field") != "metadata.rights.0.icon"
                            and e.get("messages") != ["Unknown field."]
                            and "Missing uploaded files" not in e.get("messages")[0]
                        ]
                        if errors:
                            raise UpdateValidationError(
                                f"Validation error when trying to "
                                f"update existing record: "
                                f"{pformat(errors)}"
                            ) from None
                    app.logger.info(
                        f"updated new draft of published: {pformat(result.to_dict())}"
                    )
                    return {
                        "status": "updated_published",
                        "record_data": result.to_dict(),
                        "record_uuid": result._record.id,
                    }

        if not differences:
            record_type = (
                "draft" if existing_metadata["status"] != "published" else "published"
            )
            app.logger.info(
                f"continuing with existing {record_type} record (same metadata)..."
            )
            existing_record_id = ""
            try:
                existing_record_hit = records_service.search_drafts(
                    system_identity,
                    q=f"id:{existing_metadata['id']}",
                )._results[0]
                print(
                    f"existing_record_hit draft: "
                    f"{pformat(existing_record_hit.to_dict()['pids'])}"  # noqa: E501
                )
                existing_record_id = existing_record_hit.to_dict()["uuid"]
            except IndexError:
                existing_record_hit = records_service.read(
                    system_identity, id_=existing_metadata["id"]
                )
                existing_record_id = existing_record_hit.id
            result = {
                "record_data": existing_metadata,
                "status": f"unchanged_existing_{record_type}",
                "record_uuid": existing_record_id,
            }
            return result

        raise RuntimeError("unreachable: reconcile did not return a status")

    @unit_of_work()
    def create_invenio_record(
        self,
        metadata: dict,
        no_updates: bool = False,
        created_timestamp_override: str | None = None,
        source_id_schemes: list[str] | None = None,
        uow: UnitOfWork | None = None,
    ) -> dict:
        """Create a new Invenio record from the provided dictionary of metadata.

        Looks for an existing published or draft record by:

        1. DOI in `pids.doi` (when present), then
        2. source identifiers in `metadata.identifiers` for each scheme in
           `source_id_schemes` (default: `import-recid`).

        If a match is found, compares metadata and either reuses the existing
        record, updates it, or raises `NoUpdates` when `no_updates` is set.
        Otherwise a new draft is created.

        Note that we assume any overrides to the metadata have already been
        applied before this function is called.

        params:
            metadata (dict): the metadata for the new record
            no_updates (bool): whether to update an existing record if it
                exists and metadata differs (default: False)
            source_id_schemes (list[str] | None): identifier schemes to use
                for duplicate detection after DOI. Defaults to
                `["import-recid"]`.

        Returns:
            dict: a dictionary containing the status of the record creation
                and the record data. The keys are

                'status': The kind of record operation that produced the new/
                    current metadata record. Possible values: 'new_record',
                    'updated_draft', 'updated_published',
                    'unchanged_existing_draft',
                    'unchanged_existing_published'
                'record_data': The metadata record created or updated
                    by the operation.
                'recid': The record internal UUID for the created record

            It contains the following keys:
            - record_data: the metadata record
            - record_uuid: the UUID of the metadata record
            - status: the status of the metadata record

        Raises:
            PublicationValidationError: When draft create fails validation.

        Existing-record lookup/reconcile may also raise
        `DeletedRecordExistsError`, `DraftDeletionFailedError`, or `NoUpdates`.
        """
        metadata = RecordsHelper._coerce_types(metadata)
        app.logger.debug("metadata for new record:")
        app.logger.debug(pformat(metadata))

        if source_id_schemes is None:
            source_id_schemes = ["import-recid"]
        source_id_schemes = [s for s in source_id_schemes if s]

        # Blank DOI identifier means none supplied: drop it and skip lookup.
        doi_pid = metadata.get("pids", {}).get("doi")
        if isinstance(doi_pid, dict):
            my_doi = doi_pid.get("identifier")
            if my_doi is None or not str(my_doi).strip():
                metadata.setdefault("pids", {}).pop("doi", None)
            else:
                recs = self._find_existing_by_doi(str(my_doi).strip())
                if recs:
                    return self._reconcile_existing_record(
                        recs[0],
                        metadata,
                        no_updates,
                        uow,
                        match_label="DOI",
                    )

        # Check for existing record by configured source id scheme(s)
        # (e.g. import-recid), when DOI lookup did not find a match.
        for scheme, source_id in self._source_ids_from_metadata(
            metadata, source_id_schemes
        ):
            existing_by_source = self._find_existing_by_source_id(scheme, source_id)
            if existing_by_source is not None:
                app.logger.info(
                    f"found existing record with same {scheme} "
                    f"({source_id!r}): {existing_by_source.get('id')}"
                )
                return self._reconcile_existing_record(
                    existing_by_source,
                    metadata,
                    no_updates,
                    uow,
                    match_label=scheme,
                )

        # Make draft and publish
        app.logger.info("creating new draft record...")
        try:
            result = records_service.create(system_identity, data=metadata)
        except InvalidRelationValue as e:
            raise PublicationValidationError(
                f"Validation error while creating new record: {str(e)}"
            ) from e
        result_recid = result._record.id

        # If we want to override the created timestamp, we need to do it
        # manually here because normal record api objects operations don't
        # have access to that model field.
        if (
            created_timestamp_override
            and RecordsHelper._validate_timestamp(created_timestamp_override)
            and uow
        ):
            self._apply_artificial_created_date(result, created_timestamp_override, uow)

        return {
            "status": "new_record",
            "record_data": result.to_dict(),
            "record_uuid": result_recid,
        }

    def _apply_artificial_created_date(self, result, created_timestamp_override, uow):
        """Set the artificial created date on the record model.

        This updates only the record model's created timestamp. Community-event
        backdating is handled later in the loader, after the record has been
        added to every community.
        """
        RecordsHelper._update_record_created_date(
            result._record, created_timestamp_override, uow
        )

    def delete_invenio_record(
        self, record_id: str, record_type: str | None = None
    ) -> bool:
        """Delete an Invenio record with the provided Id.

        params:
            record_id (str): the id string for the Invenio record
            record_type (str): the type of record to delete (default: None)

        Since drafts cannot be deleted if they have an associated review
        request, this function first deletes any existing review request for
        the draft record.

        Returns:
            bool: True if the record was deleted, False otherwise
        """
        result = None
        app.logger.info(
            f"deleting {record_type if record_type else ''} record {record_id}..."
        )

        def inner_delete_draft(record_id: str) -> dict:
            try:  # unregistered DOI can be deleted
                result = records_service.delete_draft(system_identity, id_=record_id)
            # TODO: if DOI is registered or reserved, but no published version
            # exists, the draft can't be manually deleted (involves deleting
            # DOI from PID registry). We let the draft be cleaned up by the
            # system after a period of time.
            except ValidationError as e:
                if (
                    "Cannot discard a reserved or registered persistent "
                    "identifier" in str(e)
                ):
                    app.logger.warning(
                        f"Cannot delete draft record {record_id} "
                        "immediately because its DOI is reserved "
                        "or registered. It will be left for later "
                        "cleanup."
                    )
                else:
                    raise e
            return result  # type:ignore

        ReviewsHelper().clear_draft_review(record_id)

        if record_type == "draft":
            result = inner_delete_draft(record_id)
        else:
            try:  # In case the record is actually published
                result = records_service.delete_record(
                    system_identity,
                    id_=record_id,
                    data={"note": "duplicate record for same DOI"},
                )
            except PIDUnregistered:  # this draft not published
                result = inner_delete_draft(record_id)

        return result  # type:ignore

    def delete_records_from_invenio(self, record_ids, visible, reason, note):
        """Delete the selected records from the invenioRDM instance.

        FIXME: Amalgamate with delete_invenio_record

        Returns:
            Description of the return value.

        Raises:
            Exception: Raised when the operation fails.
        """
        deleted_records = {}
        for record_id in record_ids:
            admin_email = app.config["RECORD_IMPORTER_ADMIN_EMAIL"]
            admin_identity = get_identity(
                current_accounts.datastore.get_user(admin_email)
            )
            service = records_service
            record = service.read(id_=record_id, identity=system_identity)._record
            siblings = list(RDMRecord.get_records_by_parent(record.parent))
            # remove the 0th (latest) version to leave the previous version(s):
            siblings.pop(0)
            # already deleted previous versions will have nothing for metadata
            # (sibling.get('id') will return nothing)
            has_versions = any([sibling.get("id") for sibling in siblings])

            if record.versions.is_latest and has_versions:
                raise Exception(
                    "Cannot delete the latest version without first deleting "
                    "previous versions"
                )

            payload = {
                "removal_reason": {"id": reason},
                "is_visible": visible,
            }

            default_citation_style = app.config.get(
                "RDM_CITATION_STYLES_DEFAULT", "apa"
            )
            serializer = CSLJSONSerializer()
            style = get_style_location(default_citation_style)
            default_citation = get_citation_string(
                serializer.dump_obj(record),
                record.pid.pid_value,
                style,
                locale=current_i18n.language,
            )
            payload["citation_text"] = default_citation

            if note:
                payload["note"] = note

            deleted = service.delete_record(admin_identity, id_=record_id, data=payload)
            deleted_records[record_id] = deleted

        return deleted_records

    def check_opensearch_health(self) -> dict:
        """Check OpenSearch cluster health.

        Returns:
            dict: Health check result with keys:
                - is_healthy (bool): Whether the cluster is healthy
                - reason (str): Explanation of health status
                - status (str): Cluster status (green/yellow/red) if available
        """
        try:
            health = current_search_client.cluster.health(timeout=5)
            status = health.get("status", "unknown")

            if status == "red":
                return {
                    "is_healthy": False,
                    "reason": "Cluster status is RED",
                    "status": status,
                }
            elif status == "yellow":
                # Yellow is acceptable but log a warning
                app.logger.warning("OpenSearch cluster status is YELLOW")
                return {
                    "is_healthy": True,
                    "reason": "Cluster status is YELLOW (acceptable)",
                    "status": status,
                }
            else:  # green
                return {
                    "is_healthy": True,
                    "reason": "Cluster status is GREEN",
                    "status": status,
                }

        except (ConnectionTimeout, ConnectionError) as e:
            return {
                "is_healthy": False,
                "reason": f"OpenSearch not responsive: {str(e)}",
                "status": "unreachable",
            }
        except Exception as e:
            app.logger.error(f"Error checking OpenSearch health: {str(e)}")
            return {
                "is_healthy": False,
                "reason": f"Health check error: {str(e)}",
                "status": "error",
            }

    @unit_of_work()
    def update_single_record_created_date(
        self,
        record_id: str,
        new_created_date: str | None,
        new_publication_date: str | None = None,
        uow: UnitOfWork | None = None,
    ) -> bool:
        """Update the created date for a single record.

        Uses the Invenio unit of work pattern to ensure the database change
        is committed and the search index is automatically updated.
        Also updates metadata.publication_date if new_publication_date is provided.

        Args:
            record_id: UUID of the record to update
            new_created_date: New created timestamp in ISO format with timezone
            new_publication_date: New publication_date in YYYY-MM-DD format
            uow: Unit of work instance (injected by decorator)

        Returns:
            bool: True if any field was updated, False if no changes were made

        Raises:
            ValueError: If timestamp format is invalid
        """
        if new_created_date and not RecordsHelper._validate_timestamp(new_created_date):
            raise ValueError(
                f"Invalid timestamp format for created date: {new_created_date}"
            )
        if new_publication_date and not RecordsHelper._validate_timestamp(
            new_publication_date
        ):
            raise ValueError(
                f"Invalid timestamp format for publication date: {new_publication_date}"
            )

        record = records_service.read(system_identity, id_=record_id)._record

        updated = False
        already_registered = False

        if new_created_date:
            # Store original date to check if it changed
            original_created = record.model.created
            assert uow is not None
            if not RecordsHelper._update_record_created_date(
                record, new_created_date, uow
            ):
                # Parsing failed (shouldn't happen since we validated)
                raise ValueError(f"Failed to parse created date: {new_created_date}")
            updated = True
            # Check if the date actually changed
            if record.model.created != original_created:
                already_registered = True

        if new_publication_date:
            current_publication_date = record["metadata"].get("publication_date")
            if current_publication_date != new_publication_date:
                record["metadata"]["publication_date"] = new_publication_date
                updated = True
                # Only register if we haven't already registered for created_date
                if not already_registered:
                    uow.register(RecordCommitOp(record))  # type:ignore

        return updated
