#! /usr/bin/env python
#
# Copyright (C) 2023 MESH Research
#
# invenio-record-importer-kcworks is free software; you can redistribute it and/or
# modify it under the terms of the MIT License; see LICENSE file for more
# details.

"""Utility functions for invenio-record-importer-kcworks."""

import random
import re
import string
import unicodedata
from datetime import datetime
from typing import Any

from flask import current_app as app
from flask_security.utils import hash_password
from invenio_search.proxies import current_search_client
from isbnlib import clean, is_isbn10, is_isbn13


def get_by_dot_string(obj: Any, dot_string: str) -> Any:
    """Get a value from a nested dict by a dotted path (e.g. `type.id`).

    Returns:
        The value at the path, or `None` if any segment is missing.
    """
    for key in dot_string.split("."):
        if not isinstance(obj, dict):
            return None
        obj = obj.get(key)
    return obj


def deep_compare(a: Any, b: Any) -> bool:
    """Recursively compare values, with i18n maps reduced to `en` when present.

    Returns:
        True when `a` and `b` are considered equal for metadata comparison.
    """
    if type(a) in [str, int, float, bool]:
        return a == b
    if a is None:
        return a is b
    if type(a) is list:
        if type(b) is not list or len(a) != len(b):
            return False
        return all(deep_compare(a[i], b[i]) for i in range(len(a)))
    if type(a) is dict:
        # If either side looks like an i18n title map, only compare `en`.
        # Invenio often adds other locales (e.g. `de`) on the stored
        # record; callers may pass (incoming, existing) or the reverse,
        # so both sides must be normalized.
        if isinstance(b, dict) and ("en" in a or "en" in b):
            if "en" in a:
                a = {"en": a["en"]}
            if "en" in b:
                b = {"en": b["en"]}
        if set(a.keys()) != set(b.keys()):
            return False
        return all(deep_compare(a[k], b[k]) for k in a.keys())
    return a == b


def normalized_equal(a: Any, b: Any) -> bool:
    """Compare values after `_normalize_punctuation`.

    Returns:
        True when the normalized values are equal via `deep_compare`.
    """
    return deep_compare(_normalize_punctuation(a), _normalize_punctuation(b))


def normalized_path_value(obj: Any, path: str) -> Any:
    """Read a dotted path and apply `_normalize_punctuation`.

    Returns:
        The normalized value at `path`, or a normalized `None` when missing.
    """
    return _normalize_punctuation(get_by_dot_string(obj, path))


class IndexHelper:
    """A helper class for working with OpenSearch domains."""

    def __init__(self, client=current_search_client):
        """Initialize the IndexHelper instance."""
        self.client = client

    def list_indices(self):
        """List indices in search domain.

        Returns:
            Description of the return value.
        """
        return self.client.indices.get_alias().keys()

    def delete_index(self, index):
        """Delete a search index.

        Returns:
            Description of the return value.
        """
        return self.client.indices.delete(index)

    def drop_event_indices(self, index_strings: list | None = None):
        """Delete the usage event indices."""
        if not index_strings:
            index_strings = [
                "kcworks-events-stats-record-view",
                "kcworks-events-stats-file-download",
            ]
        indices = self.list_indices()
        for i in indices:
            if any(s for s in index_strings if s in i):
                self.delete_index(i)

    def empty_indices(self):
        """Old utility method.

        # FIXME: deprecate

        """
        views_query = {
            "query": {
                "exists": {
                    "field": "record_id",
                }
            }
        }
        for t in [
            "2011-01",
            "2016-12",
            "2022-12",
            "2019-12",
            "2020-08",
            "2012-06",
            "2015-06",
            "2021-06",
            "2018-06",
            "2024-04",
            "2024-05",
            "2013-01",
            "2013-12",
            "2016-10",
        ]:
            old_formatted = current_search_client.search(
                index=f"kcworks-events-stats-record-view-{t}", body=views_query
            )
            for hit in old_formatted["hits"]["hits"]:
                current_search_client.delete(
                    index=f"kcworks-events-stats-record-view-{t}",
                    id=hit["_id"],
                )


def generate_random_string(length):
    """Generate a random string of lowercase letters and integer numbers.

    Returns:
        Description of the return value.

    """
    res = "".join(random.choices(string.ascii_lowercase + string.digits, k=length))
    return res


def generate_password(length):
    """Generate a hashed password.

    Returns:
        The hashed password string.
    """
    return hash_password(generate_random_string(48))


def flatten_list(list_of_lists, flat_list=None):
    """Flatten a list of lists.

    Returns:
        Description of the return value.

    """
    if flat_list is None:
        flat_list = []
    if not list_of_lists:
        return flat_list
    else:
        for item in list_of_lists:
            if type(item) is list:
                flatten_list(item, flat_list)
            else:
                flat_list.append(item)

    return flat_list


def valid_isbn(isbn: str) -> bool | str:
    """Check isbn for validity.

    Returns:
        The ISBN string if valid, otherwise False.
    """
    if is_isbn10(isbn) or (is_isbn13(isbn)):
        return isbn
    elif is_isbn10(clean(isbn)) or is_isbn13(clean(isbn)):
        return clean(isbn)
    else:
        return False


def valid_date(datestring: str) -> bool:
    """Return true if the supplied string is a valid iso8601 date.

    If it is, then this will also generally be valid for w3c and for LOC's
    Extended Date Time Format Level 0. The latter also requires hyphens
    and colons where appropriate.

    This function allows for truncated dates (just year, year-month,
    year-month-day)

    Returns:
        Description of the return value.
    """
    try:
        datetime.fromisoformat(datestring.replace("Z", "+00:00"))
    except Exception:
        try:
            dtregex = (
                r"^(?P<year>[0-9]{4})(-(?P<month>1[0-2]|0[1-9])"
                r"(-(?P<day>3[0-1]|0[1-9]|[1-2][0-9]))?)?$"
            )
            assert re.search(dtregex, datestring)
        except Exception:
            return False
    return True


def compare_metadata(A: dict, B: dict) -> dict:
    """Compare two Invenio records and return a dictionary of differences.

    param A: The first record to compare (typically the existing record
             prior to migration)
    param B: The second record to compare (typically the record being migrated)
    return: A dictionary of differences between the two records
    rtype: dict

    Returns:
        Description of the return value.
    """
    VERBOSE = False
    output: dict[str, dict] = {"A": {}, "B": {}}

    def _identity_key(item: dict, key: str | list | tuple):
        """Build a match key from one field or a junction of fields/paths.

        Returns:
            A normalized scalar, or a tuple of normalized values for junctions.
        """
        if isinstance(key, (list, tuple)):
            return tuple(normalized_path_value(item, part) for part in key)
        return normalized_path_value(item, key)

    def obj_list_compare(list_name, key, a, b, comparators):
        """Compare two lists of objects.

        `key` may be a single field name, a dotted path (e.g. `type.id`), or a
        junction (list/tuple of fields/paths) used together as the identity.

        `comparators` entries may likewise be dotted paths so nested vocab
        objects can be compared on `id` only (e.g. `relation_type.id`).

        Returns:
            A dict of differences under keys `A` and `B`, if any.
        """
        out = {}
        if list_name not in a.keys():
            a[list_name] = []
        if list_name not in b.keys():
            b[list_name] = []
        existing_items = [_identity_key(i, key) for i in a[list_name]]
        for i in b[list_name]:
            item_key = _identity_key(i, key)
            if item_key not in existing_items:
                out.setdefault("A", []).append({})
                out.setdefault("B", []).append(i)
            else:
                same = True
                i_2 = [i2 for i2 in a[list_name] if _identity_key(i2, key) == item_key][
                    0
                ]
                for k in comparators:
                    if not normalized_equal(
                        get_by_dot_string(i, k),
                        get_by_dot_string(i_2, k),
                    ):
                        same = False
                if not same:
                    out.setdefault("A", []).append(i_2)
                    out.setdefault("B", []).append(i)
        if len(a[list_name]) != len(b[list_name]):
            out.setdefault("A", []).append(a[list_name])
            out.setdefault("B", []).append(b[list_name])

        return out

    def compare_people(list_a, list_b):
        people_diff = {}
        if not list_a:
            if not list_b:
                return {}
            else:
                people_diff["A"] = list_a
                people_diff["B"] = list_b
                return people_diff
        for idx, c in enumerate(list_b):
            same = True
            try:
                c_2 = list_a[idx]  # order should be the same
            except IndexError:
                people_diff.setdefault("A", []).append(c)
                people_diff.setdefault("B", []).append(None)
                break
            if not normalized_equal(
                c_2["person_or_org"].get("name"),
                c["person_or_org"].get("name"),
            ):
                same = False
            for k in c["person_or_org"].keys():
                if k == "identifiers":
                    if (
                        k not in c_2["person_or_org"].keys()
                        or c["person_or_org"][k] != c_2["person_or_org"][k]
                    ):
                        same = False
                else:
                    if k not in c_2["person_or_org"].keys() or not normalized_equal(
                        c["person_or_org"][k],
                        c_2["person_or_org"][k],
                    ):
                        same = False
            if "role" not in c_2.keys() or c["role"]["id"] != c_2["role"]["id"]:
                same = False
            # Affiliations: ROR `id` or free-text `name` (server may fill name
            # for an id). Only compare when the incoming person supplies them.
            if "affiliations" in c:
                aff_a = c_2.get("affiliations") or []
                aff_b = c.get("affiliations") or []
                vocab_a = {"affiliations": [a for a in aff_a if a.get("id")]}
                vocab_b = {"affiliations": [a for a in aff_b if a.get("id")]}
                free_a = {"affiliations": [a for a in aff_a if not a.get("id")]}
                free_b = {"affiliations": [a for a in aff_b if not a.get("id")]}
                if obj_list_compare(
                    "affiliations", "id", vocab_a, vocab_b, ["id"]
                ) or obj_list_compare("affiliations", "name", free_a, free_b, ["name"]):
                    same = False
            if not same:
                people_diff.setdefault("A", []).append(c_2)
                people_diff.setdefault("B", []).append(c)
        return people_diff

    def compare_funding(list_a, list_b) -> bool:
        """Compare funding via `obj_list_compare` on shape-specific slices.

        Splits on funder `id` vs `name` and award `id` vs free-text so
        server-filled labels do not false-diff (same idea as rights).

        Returns:
            True when any slice differs.
        """
        list_a = list_a or []
        list_b = list_b or []

        def funder_id(item: dict) -> bool:
            return bool((item.get("funder") or {}).get("id"))

        def free_award(item: dict) -> bool:
            award = item.get("award") or {}
            return bool(award) and not award.get("id")

        def no_or_id_award(item: dict) -> bool:
            award = item.get("award") or {}
            return not award or bool(award.get("id"))

        slices = [
            (
                lambda i: funder_id(i) and no_or_id_award(i),
                ("funder.id", "award.id"),
                ["funder.id", "award.id"],
            ),
            (
                lambda i: funder_id(i) and free_award(i),
                ("funder.id", "award.number", "award.title"),
                [
                    "funder.id",
                    "award.title",
                    "award.number",
                    "award.identifiers",
                    "award.acronym",
                    "award.program",
                ],
            ),
            (
                lambda i: not funder_id(i) and no_or_id_award(i),
                ("funder.name", "award.id"),
                ["funder.name", "award.id"],
            ),
            (
                lambda i: not funder_id(i) and free_award(i),
                ("funder.name", "award.number", "award.title"),
                [
                    "funder.name",
                    "award.title",
                    "award.number",
                    "award.identifiers",
                    "award.acronym",
                    "award.program",
                ],
            ),
        ]
        for pred, key, comparators in slices:
            wrap_a = {"funding": [i for i in list_a if pred(i)]}
            wrap_b = {"funding": [i for i in list_b if pred(i)]}
            if obj_list_compare("funding", key, wrap_a, wrap_b, comparators):
                return True
        return False

    def compare_locations(loc_a, loc_b):
        """Compare locations features on import keys only (like journal subkeys).

        Compares `geometry`, `place`, `description`, and `identifiers` when
        present on the incoming feature; ignores GeoJSON `type` / `properties`.

        Returns:
            A dict of differences under keys `A` and `B`, if any.
        """
        feats_a = (loc_a or {}).get("features") or []
        feats_b = (loc_b or {}).get("features") or []
        if not feats_a:
            if not feats_b:
                return {}
            return {"A": loc_a, "B": loc_b}
        if len(feats_a) != len(feats_b):
            return {"A": loc_a, "B": loc_b}
        for a_feat, b_feat in zip(feats_a, feats_b, strict=True):
            for k in ("geometry", "place", "description", "identifiers"):
                if k not in b_feat:
                    continue
                if not normalized_equal(b_feat.get(k), a_feat.get(k)):
                    return {"A": loc_a, "B": loc_b}
        return {}

    if "files" in B.keys():
        if VERBOSE:
            app.logger.debug("comparing files")
            app.logger.debug(A.get("files", {}))
            app.logger.debug(B["files"])
        a_enabled = A.get("files", {}).get("enabled")
        b_enabled = B["files"].get("enabled")
        if a_enabled != b_enabled:
            output["A"].setdefault("files", {})["enabled"] = a_enabled
            output["B"].setdefault("files", {})["enabled"] = b_enabled

    if "access" in B.keys():
        if VERBOSE:
            app.logger.debug("comparing access")
            app.logger.debug(A.get("access", {}))
            app.logger.debug(B["access"])
        # Only compare fields supplied by the incoming record so system-
        # enriched keys (e.g. embargo, status) do not count as diffs.
        access_a = A.get("access", {})
        access_b = B["access"]
        same_access = all(deep_compare(access_a.get(k), v) for k, v in access_b.items())
        app.logger.debug(same_access)
        if not same_access:
            output["A"]["access"] = A.get("access", {})
            output["B"]["access"] = B["access"]

    if "pids" in B.keys():
        # Compare DOI on identifier only. Provider/client are system
        # enrichment; treating the whole object as a diff rewrote draft
        # pids on reimport (e.g. slim `{identifier}` payloads) and broke
        # publish. An empty `pids` map must not look like clearing a DOI.
        doi_b = B.get("pids", {}).get("doi", {}).get("identifier")
        if doi_b is not None:
            doi_a = A.get("pids", {}).get("doi", {}).get("identifier")
            if doi_a != doi_b:
                pids_diff: dict[str, dict] = {"A": {}, "B": {}}
                if doi_a is not None:
                    pids_diff["A"].setdefault("doi", {})["identifier"] = doi_a
                pids_diff["B"].setdefault("doi", {})["identifier"] = doi_b
                output["A"]["pids"] = pids_diff["A"]
                output["B"]["pids"] = pids_diff["B"]

    if "metadata" in B.keys():
        meta_diff: dict[str, dict] = {"A": {}, "B": {}}
        meta_a = A["metadata"]
        meta_b = B["metadata"]

        simple_fields = [
            "title",
            "publication_date",
            "version",
            "description",
            "publisher",
            "copyright",
        ]
        for s in simple_fields:
            if VERBOSE:
                app.logger.debug(f"comparing {s}")
                app.logger.debug(meta_a.get(s))
                app.logger.debug(meta_a.get(s))
            if s in meta_a.keys():
                if s in meta_b.keys():
                    if not normalized_equal(meta_b[s], meta_a[s]):
                        meta_diff["A"][s] = meta_a[s]
                        meta_diff["B"][s] = meta_b[s]
                else:
                    meta_diff["A"][s] = meta_a[s]
                    meta_diff["B"][s] = None
            elif s in meta_b.keys():
                meta_diff["A"][s] = None
                meta_diff["B"][s] = meta_b[s]

        if meta_b["resource_type"]["id"] != meta_a["resource_type"]["id"]:
            meta_diff["A"]["resource_type"] = meta_a["resource_type"]
            meta_diff["B"]["resource_type"] = meta_b["resource_type"]

        creators_comp = compare_people(meta_a.get("creators"), meta_b.get("creators"))
        if creators_comp:
            meta_diff["A"]["creators"] = creators_comp["A"]
            meta_diff["B"]["creators"] = creators_comp["B"]

        if "contributors" in meta_b.keys():
            if "contributors" not in meta_a.keys():
                meta_a["contributors"] = []
            if meta_b["contributors"] != meta_a["contributors"]:
                comp = compare_people(meta_a["contributors"], meta_b["contributors"])
                if comp:
                    meta_diff["A"]["contributors"] = comp["A"]
                    meta_diff["B"]["contributors"] = comp["B"]

        if "additional_titles" in meta_b.keys():
            if "additional_titles" not in meta_a.keys():
                meta_a["additional_titles"] = []
            existing_titles = [
                _normalize_punctuation(t["title"]) for t in meta_a["additional_titles"]
            ]
            for t in meta_b["additional_titles"]:
                title_norm = _normalize_punctuation(t["title"])
                if title_norm not in existing_titles:
                    meta_diff["A"].setdefault("additional_titles", []).append({})
                    meta_diff["B"].setdefault("additional_titles", []).append(t)
                else:
                    t_2 = [
                        t2
                        for t2 in meta_a["additional_titles"]
                        if normalized_equal(t2["title"], t["title"])
                    ][0]
                    if (
                        not normalized_equal(t["title"], t_2["title"])
                        or t["type"]["id"] != t_2["type"]["id"]
                        or get_by_dot_string(t, "lang.id")
                        != get_by_dot_string(t_2, "lang.id")
                    ):
                        meta_diff["A"].setdefault("additional_titles", []).append(t_2)
                        meta_diff["B"].setdefault("additional_titles", []).append(t)

        if "identifiers" in meta_b.keys() or "identifiers" in meta_a.keys():
            comp = obj_list_compare(
                "identifiers",
                "identifier",
                meta_a,
                meta_b,
                ["identifier", "scheme"],
            )
            if comp:
                meta_diff["A"]["identifiers"] = comp["A"]
                meta_diff["B"]["identifiers"] = comp["B"]

        if "dates" in meta_b.keys() or "dates" in meta_a.keys():
            comp = obj_list_compare(
                "dates",
                ("date", "type.id"),
                meta_a,
                meta_b,
                ["date", "type.id", "description"],
            )
            if comp:
                meta_diff["A"]["dates"] = comp["A"]
                meta_diff["B"]["dates"] = comp["B"]

        if "languages" in meta_b.keys() or "languages" in meta_a.keys():
            comp = obj_list_compare("languages", "id", meta_a, meta_b, ["id"])
            if comp:
                meta_diff["A"]["languages"] = comp["A"]
                meta_diff["B"]["languages"] = comp["B"]

        if (
            "additional_descriptions" in meta_b.keys()
            or "additional_descriptions" in meta_a.keys()
        ):
            comp = obj_list_compare(
                "additional_descriptions",
                "description",
                meta_a,
                meta_b,
                ["description", "type.id", "lang.id"],
            )
            if comp:
                meta_diff["A"]["additional_descriptions"] = comp["A"]
                meta_diff["B"]["additional_descriptions"] = comp["B"]

        if "subjects" in meta_b.keys() or "subjects" in meta_a.keys():
            comp = obj_list_compare(
                "subjects",
                "id",
                meta_a,
                meta_b,
                ["id", "subject", "scheme"],
            )
            if comp:
                meta_diff["A"]["subjects"] = meta_a["subjects"]
                meta_diff["B"]["subjects"] = meta_b["subjects"]

        # sizes/formats: plain string lists (same pattern as simple_fields).
        for field_name in ("sizes", "formats"):
            if field_name in meta_a.keys():
                if field_name in meta_b.keys():
                    if not normalized_equal(meta_a[field_name], meta_b[field_name]):
                        meta_diff["A"][field_name] = meta_a[field_name]
                        meta_diff["B"][field_name] = meta_b[field_name]
                else:
                    meta_diff["A"][field_name] = meta_a[field_name]
                    meta_diff["B"][field_name] = None
            elif field_name in meta_b.keys():
                meta_diff["A"][field_name] = None
                meta_diff["B"][field_name] = meta_b[field_name]

        if (
            "related_identifiers" in meta_b.keys()
            or "related_identifiers" in meta_a.keys()
        ):
            comp = obj_list_compare(
                "related_identifiers",
                ("identifier", "scheme"),
                meta_a,
                meta_b,
                [
                    "identifier",
                    "scheme",
                    "relation_type.id",
                    "resource_type.id",
                ],
            )
            if comp:
                meta_diff["A"]["related_identifiers"] = comp["A"]
                meta_diff["B"]["related_identifiers"] = comp["B"]

        if "references" in meta_b.keys() or "references" in meta_a.keys():
            comp = obj_list_compare(
                "references",
                "reference",
                meta_a,
                meta_b,
                ["reference", "identifier", "scheme"],
            )
            if comp:
                meta_diff["A"]["references"] = comp["A"]
                meta_diff["B"]["references"] = comp["B"]

        if "rights" in meta_b.keys() or "rights" in meta_a.keys():
            rights_a = meta_a.get("rights") or []
            rights_b = meta_b.get("rights") or []
            vocab_a = {"rights": [r for r in rights_a if r.get("id")]}
            vocab_b = {"rights": [r for r in rights_b if r.get("id")]}
            free_a = {"rights": [r for r in rights_a if not r.get("id")]}
            free_b = {"rights": [r for r in rights_b if not r.get("id")]}
            comp_vocab = obj_list_compare("rights", "id", vocab_a, vocab_b, ["id"])
            comp_free = obj_list_compare(
                "rights",
                "title",
                free_a,
                free_b,
                ["title", "description", "link"],
            )
            if comp_vocab or comp_free:
                meta_diff["A"]["rights"] = meta_a.get("rights")
                meta_diff["B"]["rights"] = meta_b.get("rights")

        if "funding" in meta_b.keys() or "funding" in meta_a.keys():
            if compare_funding(meta_a.get("funding"), meta_b.get("funding")):
                meta_diff["A"]["funding"] = meta_a.get("funding")
                meta_diff["B"]["funding"] = meta_b.get("funding")

        if "locations" in meta_b.keys() or "locations" in meta_a.keys():
            if "locations" not in meta_a.keys():
                meta_diff["A"]["locations"] = None
                meta_diff["B"]["locations"] = meta_b["locations"]
            elif "locations" not in meta_b.keys():
                meta_diff["A"]["locations"] = meta_a["locations"]
                meta_diff["B"]["locations"] = None
            else:
                comp = compare_locations(meta_a["locations"], meta_b["locations"])
                if comp:
                    meta_diff["A"]["locations"] = comp["A"]
                    meta_diff["B"]["locations"] = comp["B"]

        if meta_diff["A"] or meta_diff["B"]:
            output["A"]["metadata"] = meta_diff["A"]
            output["B"]["metadata"] = meta_diff["B"]

    if "custom_fields" in B.keys():
        custom_a = A["custom_fields"]
        custom_b = B["custom_fields"]
        custom_diff: dict[str, dict] = {"A": {}, "B": {}}

        simple_fields = [
            "code:codeRepository",
            "hclegacy:collection",
            "hclegacy:file_location",
            "hclegacy:file_pid",
            "hclegacy:previously_published",
            "hclegacy:record_change_date",
            "hclegacy:record_creation_date",
            "hclegacy:submitter_affiliation",
            "hclegacy:submitter_id",
            "hclegacy:submitter_org_memberships",
            "hclegacy:total_downloads",
            "hclegacy:total_views",
            "kcr:ai_usage",
            "kcr:chapter_label",
            "kcr:commons_domain",
            "kcr:content_warning",
            "kcr:course_title",
            "kcr:degree",
            "kcr:discipline",
            "kcr:edition",
            "kcr:institution_department",
            "kcr:media",
            "kcr:meeting_organization",
            "kcr:notes",
            "kcr:project_title",
            "kcr:publication_url",
            "kcr:sponsoring_institution",
            "kcr:submitter_email",
            "kcr:submitter_username",
            "kcr:user_defined_tags",
            "kcr:volumes",
        ]

        for s in simple_fields:
            if s in custom_b.keys():
                same = True
                if s in custom_a.keys():
                    if not normalized_equal(custom_a[s], custom_b[s]):
                        same = False
                else:
                    same = False
                    custom_a[s] = None
                if not same:
                    custom_diff["A"][s] = custom_a[s]
                    custom_diff["B"][s] = custom_b[s]
            elif s in custom_a.keys():
                custom_diff["A"][s] = custom_a[s]
                custom_diff["B"][s] = None

        if (
            "hclegacy:groups_for_deposit" in custom_b.keys()
            or "hclegacy:groups_for_deposit" in custom_a.keys()
        ):
            comp = obj_list_compare(
                "hclegacy:groups_for_deposit",
                "group_identifier",
                custom_a,
                custom_b,
                ["group_name", "group_identifier"],
            )
            if comp:
                custom_diff["A"]["hclegacy:groups_for_deposit"] = comp["A"]
                custom_diff["B"]["hclegacy:groups_for_deposit"] = comp["B"]

        if "kcr:book_series" in custom_b.keys() or "kcr:book_series" in custom_a.keys():
            comp = obj_list_compare(
                "kcr:book_series",
                ("series_title", "series_volume"),
                custom_a,
                custom_b,
                ["series_title", "series_volume"],
            )
            if comp:
                custom_diff["A"]["kcr:book_series"] = comp["A"]
                custom_diff["B"]["kcr:book_series"] = comp["B"]

        # CodeMeta: programming languages are a vocab id list; status is a
        # single vocab object — compare `id` only so titles do not false-diff.
        if (
            "code:programmingLanguage" in custom_b.keys()
            or "code:programmingLanguage" in custom_a.keys()
        ):
            comp = obj_list_compare(
                "code:programmingLanguage",
                "id",
                custom_a,
                custom_b,
                ["id"],
            )
            if comp:
                custom_diff["A"]["code:programmingLanguage"] = comp["A"]
                custom_diff["B"]["code:programmingLanguage"] = comp["B"]

        status_field = "code:developmentStatus"
        if status_field in custom_b.keys() or status_field in custom_a.keys():
            if get_by_dot_string(custom_a, f"{status_field}.id") != get_by_dot_string(
                custom_b, f"{status_field}.id"
            ):
                custom_diff["A"][status_field] = custom_a.get(status_field)
                custom_diff["B"][status_field] = custom_b.get(status_field)

        if "imprint:imprint" in custom_b.keys():
            if "imprint:imprint" not in custom_a.keys():
                custom_a["imprint:imprint"] = {}
            same = True
            for k in ["pages", "isbn", "title", "place", "edition"]:
                if k in custom_b["imprint:imprint"].keys():
                    if k in custom_a["imprint:imprint"].keys():
                        if not normalized_equal(
                            custom_a["imprint:imprint"][k],
                            custom_b["imprint:imprint"][k],
                        ):
                            same = False
                    else:
                        same = False
                        custom_a["imprint:imprint"][k] = None

            if "creators" in B["custom_fields"]["imprint:imprint"].keys():
                ci_comp = compare_people(
                    custom_a["imprint:imprint"]["creators"],
                    custom_b["imprint:imprint"]["creators"],
                )
                if ci_comp:
                    same = False

            if not same:
                custom_diff["A"]["imprint:imprint"] = custom_a["imprint:imprint"]
                custom_diff["B"]["imprint:imprint"] = custom_b["imprint:imprint"]

        if "journal:journal" in custom_b.keys():
            if "journal:journal" not in custom_a.keys():
                custom_a["journal:journal"] = {}
            same = True
            for k in ["issn", "issue", "pages", "title", "volume"]:
                if k in custom_b["journal:journal"].keys():
                    if k in custom_a["journal:journal"].keys():
                        if not normalized_equal(
                            custom_a["journal:journal"][k],
                            custom_b["journal:journal"][k],
                        ):
                            same = False
                    else:
                        same = False
                        custom_a["journal:journal"][k] = None
            if not same:
                custom_diff["A"]["journal:journal"] = custom_a["journal:journal"]
                custom_diff["B"]["journal:journal"] = custom_b["journal:journal"]

        if "meeting:meeting" in custom_b.keys():
            if "meeting:meeting" not in custom_a.keys():
                custom_a["meeting:meeting"] = {}
            same = True
            for k in [
                "acronym",
                "dates",
                "place",
                "session",
                "session_part",
                "title",
                "url",
            ]:
                if k in custom_b["meeting:meeting"].keys():
                    if k in custom_a["meeting:meeting"].keys():
                        if not normalized_equal(
                            custom_a["meeting:meeting"][k],
                            custom_b["meeting:meeting"][k],
                        ):
                            same = False
                    else:
                        same = False
                        custom_a["meeting:meeting"][k] = None
            if not normalized_equal(
                custom_b["meeting:meeting"].get("identifiers"),
                custom_a["meeting:meeting"].get("identifiers"),
            ):
                same = False
            if not same:
                custom_diff["A"]["meeting:meeting"] = custom_a["meeting:meeting"]
                custom_diff["B"]["meeting:meeting"] = custom_b["meeting:meeting"]

        if "thesis:thesis" in custom_b.keys():
            if "thesis:thesis" not in custom_a.keys():
                custom_a["thesis:thesis"] = {}
            same = True
            for k in [
                "university",
                "department",
                "type",
                "date_submitted",
                "date_defended",
            ]:
                if k in custom_b["thesis:thesis"].keys():
                    if k in custom_a["thesis:thesis"].keys():
                        if not normalized_equal(
                            custom_a["thesis:thesis"][k],
                            custom_b["thesis:thesis"][k],
                        ):
                            same = False
                    else:
                        same = False
                        custom_a["thesis:thesis"][k] = None
            if not same:
                custom_diff["A"]["thesis:thesis"] = custom_a["thesis:thesis"]
                custom_diff["B"]["thesis:thesis"] = custom_b["thesis:thesis"]

        if custom_diff["A"] or custom_diff["B"]:
            output["A"]["custom_fields"] = custom_diff["A"]
            output["B"]["custom_fields"] = custom_diff["B"]

    return output if output["A"] or output["B"] else {}


def normalize_string(mystring: str) -> str:
    """Normalize a string for comparison.

    This function produces a normalized string with fancy quotes
    converted to simple characters, combining unicode converted
    to composed characters, multiple slashes and spaces reduced
    to single characters, html escape ampersands converted to
    plain ampersands. It also removes leading and trailing quotes.

    Suitable for cleaning strings for case-insensitive
    comparison but not for display.

    Returns:
        Description of the return value.
    """
    mystring = _clean_backslashes_and_spaces(mystring)
    result = _normalize_punctuation(mystring)
    assert isinstance(result, str), "normalize_string expects string input/output"
    mystring = result
    mystring = _strip_surrounding_quotes(mystring)
    return mystring


def normalize_string_lowercase(mystring: str) -> str:
    """Normalize a string for comparison.

    This function produces a normalized *lowercase* string with
    punctuation normalized. It also removes leading and
    trailing quotes.

    Suitable for cleaning strings for case-insensitive
    comparison but not for display.

    Returns:
        Description of the return value.

    """
    mystring = mystring.casefold()
    mystring = _clean_backslashes_and_spaces(mystring)
    result = _normalize_punctuation(mystring)
    assert isinstance(result, str), (
        "normalize_string_lowercase expects string input/output"
    )
    mystring = result
    mystring = _strip_surrounding_quotes(mystring)
    return mystring


def _strip_surrounding_quotes(mystring: str) -> str:
    """Remove surrounding quotes from a string.

    This function removes any leading or trailing single or
    double quotes from a string.

    Returns:
        The string without surrounding quotes.
    """
    try:
        if ((mystring[0], mystring[-1]) == ('"', '"')) or (
            (mystring[0], mystring[-1]) == ("'", "'")
        ):
            mystring = mystring[1:-1]
    except IndexError:
        pass
    return mystring


def _normalize_punctuation(mystring: str | list | dict) -> str | list | dict[str, Any]:
    """Normalize the punctuation in a string.

    Converts fancy quotes to simple ones, html escaped
    ampersands to plain ones, and converts any NFD
    (combining) unicode characters to NFC (composed).
    It also converts multiple spaces to single spaces and
    removes any leading or trailing whitespace. Converts
    Windows-style line endings to Unix-style line endings.

    Suitable for cleaning strings for comparison or for
    display.

    Returns:
        Description of the return value.

    """
    if isinstance(mystring, str):
        mystring = mystring.replace("’", "'")
        mystring = mystring.replace("‘", "'")
        mystring = mystring.replace("“", '"')
        mystring = mystring.replace("”", '"')
        mystring = mystring.replace("&amp;", "&")
        mystring = mystring.replace("'", "'")
        mystring = mystring.replace('"', '"')
        mystring = re.sub("[ ]+", " ", mystring)
        mystring = mystring.strip()
        mystring = unicodedata.normalize("NFC", mystring)
        mystring = mystring.replace("\r\n", "\n")
        return mystring
    elif isinstance(mystring, list):
        return [_normalize_punctuation(i) for i in mystring]  # type: ignore[misc]
    elif isinstance(mystring, dict):
        return {k: _normalize_punctuation(v) for k, v in mystring.items()}
    else:
        return mystring


def _clean_backslashes_and_spaces(mystring: str) -> str:
    """Remove unwanted characters from a string and return it.

    Removes backslashes escaping quotation marks, and
    converts multiple spaces to single spaces. Also converts
    multiple backslashes to single backslashes.


    Returns:
        Description of the return value.
    """
    if re.search(r"[\'\"]", mystring):
        mystring = re.sub(r"\\+'", r"'", mystring)
        mystring = re.sub(r'\\+"', r'"', mystring)
    else:
        mystring = re.sub(r"\\+", r"\\", mystring)
    mystring = re.sub(r"[ ]+", " ", mystring)
    return mystring


def update_nested_dict(original, update):
    """Update a nested dictionary's values.

    Returns:
        Description of the return value.
    """
    for key, value in update.items():
        if isinstance(value, dict):
            original[key] = update_nested_dict(original.get(key, {}), value)
        elif isinstance(value, list):
            original.setdefault(key, []).extend(value)
        else:
            original[key] = value
    return original


def replace_value_in_nested_dict(d: dict, path: str, new_value: Any) -> dict | bool:
    """Replace a in a nested dictionary based on a bar-separated path string.

    Numbers in the path are treated as list indices.

    Usage examples:

    >>> replace_value_in_nested_dict({"a": {"b": {"c": 1}}}, "a|b|c", 2)
    {'a': {'b': {'c': 2}}}

    >>> e = {"a": {"b": [{"c": 1}, {"d": 2}]}}
    >>> replace_value_in_nested_dict(e, "a|b|1|c", 3)
    {'a': {'b': [{'c': 1}, {'d': 2, 'c': 3}]}}

    >>> f = {"a": {"b": [{"c": 1}, {"d": 2}]}}
    >>> replace_value_in_nested_dict(f, "a|b", {"e": 3})
    {'a': {'b': {'e': 3}}}

    :param d: The dictionary or list to update.
    :param path: The bar-separated path string to the value.
    :param new_value: The new value to set.

    Returns:
        dict: The updated dictionary.
    """
    keys = path.split("|")
    current = d
    for i, key in enumerate(keys):
        if i == len(keys) - 1:  # If this is the last key
            if key.isdigit() and isinstance(current, list):  # Handle list index
                current[int(key)] = new_value
            else:  # Handle dictionary key
                current[key] = new_value
        else:
            if key.isdigit():  # Next level is a list
                key_int = int(key)  # Convert to integer for list access
                if not isinstance(current, list) or key_int >= len(current):
                    # If current is not a list or index is out of bounds
                    return False
                current = current[key_int]
            else:  # Next level is a dictionary
                if isinstance(current, dict) and key not in current:
                    # Add new dictionary or list at this level to hold deeper keys
                    if keys[i + 1].isdigit():
                        current[key] = []
                    else:
                        current[key] = {}
                elif not isinstance(current[key], (dict, list)):
                    # If key not found or next level is not a dict/list
                    return False
                current = current[key]
    return d
