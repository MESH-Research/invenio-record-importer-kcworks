# Part of Knowledge Commons Works
# Copyright (C) 2024-2026 MESH Research
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the MIT License

"""Unit tests for compare_metadata allow-list coverage on re-import diffs."""

from copy import deepcopy

from invenio_record_importer_kcworks.utils.utils import compare_metadata


def _base_record(**overrides):
    """Minimal existing/incoming pair shape for metadata comparison.

    Returns:
        dict: Record dict with required metadata keys for compare_metadata.
    """
    record = {
        "files": {"enabled": False},
        "custom_fields": {},
        "metadata": {
            "title": "Base title",
            "publication_date": "2024-01-01",
            "resource_type": {"id": "textDocument-journalArticle"},
            "creators": [
                {
                    "person_or_org": {
                        "family_name": "Doe",
                        "given_name": "Jane",
                        "type": "personal",
                        "name": "Doe, Jane",
                    },
                    "role": {"id": "author"},
                }
            ],
        },
    }
    for key, value in overrides.items():
        if key in ("metadata", "custom_fields", "files"):
            record[key] = {**record.get(key, {}), **value}
        else:
            record[key] = value
    return record


def test_compare_metadata_doi_ignores_provider_and_client():
    """Same DOI identifier with different provider/client is not a diff."""
    existing = _base_record(
        pids={
            "doi": {
                "identifier": "10.17613/abc",
                "provider": "datacite",
                "client": "datacite",
            }
        }
    )
    incoming = _base_record(pids={"doi": {"identifier": "10.17613/abc"}})

    assert compare_metadata(existing, incoming) == {}


def test_compare_metadata_doi_detects_identifier_change():
    """Different DOI identifiers are reported under pids."""
    existing = _base_record(
        pids={
            "doi": {
                "identifier": "10.17613/abc",
                "provider": "datacite",
                "client": "datacite",
            }
        }
    )
    incoming = _base_record(
        pids={
            "doi": {
                "identifier": "10.17613/xyz",
                "provider": "datacite",
                "client": "datacite",
            }
        }
    )

    differences = compare_metadata(existing, incoming)

    assert differences["A"]["pids"]["doi"]["identifier"] == "10.17613/abc"
    assert differences["B"]["pids"]["doi"]["identifier"] == "10.17613/xyz"


def test_compare_metadata_detects_new_copyright():
    """Field `copyright` absent on A and present on B appears in the B-side diff."""
    existing = _base_record()
    incoming = _base_record(metadata={"copyright": "© 2023 Bucknell."})

    differences = compare_metadata(existing, incoming)

    assert differences["B"]["metadata"]["copyright"] == "© 2023 Bucknell."
    assert differences["A"]["metadata"]["copyright"] is None


def test_compare_metadata_detects_new_locations_sizes_related_identifiers():
    """locations, sizes, and related_identifiers newly on B are reported."""
    existing = _base_record()
    incoming = _base_record(
        metadata={
            "locations": {"features": [{"place": "Lewisburg, PA"}]},
            "sizes": ["11 x 17 in."],
            "related_identifiers": [
                {
                    "identifier": "10.1234/example",
                    "scheme": "doi",
                    "relation_type": {"id": "isversionof"},
                }
            ],
        }
    )

    differences = compare_metadata(existing, incoming)
    meta_b = differences["B"]["metadata"]

    assert meta_b["locations"] == {"features": [{"place": "Lewisburg, PA"}]}
    assert meta_b["sizes"] == ["11 x 17 in."]
    assert meta_b["related_identifiers"][0]["identifier"] == "10.1234/example"
    assert differences["A"]["metadata"]["locations"] is None
    assert differences["A"]["metadata"]["sizes"] is None
    assert "related_identifiers" in differences["A"]["metadata"]


def test_compare_metadata_ignores_related_identifier_vocab_titles():
    """Server-filled relation_type.title must not count as a metadata change."""
    existing = _base_record(
        metadata={
            "related_identifiers": [
                {
                    "identifier": "10.1234/example",
                    "scheme": "doi",
                    "relation_type": {
                        "id": "iscitedby",
                        "title": {"en": "Is cited by", "de": "Wird zitiert von"},
                    },
                    "resource_type": {
                        "id": "dataset",
                        "title": {"en": "Dataset"},
                    },
                }
            ]
        }
    )
    incoming = _base_record(
        metadata={
            "related_identifiers": [
                {
                    "identifier": "10.1234/example",
                    "scheme": "doi",
                    "relation_type": {"id": "iscitedby"},
                    "resource_type": {"id": "dataset"},
                }
            ]
        }
    )

    assert compare_metadata(existing, incoming) == {}


def test_compare_metadata_ignores_rights_vocab_augmentation():
    """Vocabulary rights compare on `id` only; ignore filled title/link/icon."""
    existing = _base_record(
        metadata={
            "rights": [
                {
                    "id": "cc-by-4.0",
                    "title": {"en": "Creative Commons Attribution 4.0 International"},
                    "description": {"en": "…"},
                    "link": "https://creativecommons.org/licenses/by/4.0/",
                    "icon": "cc-by-icon",
                    "props": {"scheme": "spdx"},
                }
            ]
        }
    )
    incoming = _base_record(metadata={"rights": [{"id": "cc-by-4.0"}]})

    assert compare_metadata(existing, incoming) == {}


def test_compare_metadata_ignores_location_geojson_augmentation():
    """REST GeoJSON `type` / `properties` on stored locations are ignored."""
    existing = _base_record(
        metadata={
            "locations": {
                "features": [
                    {
                        "type": "Feature",
                        "properties": None,
                        "place": "CERN",
                        "geometry": {
                            "type": "Point",
                            "coordinates": [46.23333, 6.05],
                        },
                    }
                ]
            }
        }
    )
    incoming = _base_record(
        metadata={
            "locations": {
                "features": [
                    {
                        "place": "CERN",
                        "geometry": {
                            "type": "Point",
                            "coordinates": [46.23333, 6.05],
                        },
                    }
                ]
            }
        }
    )

    assert compare_metadata(existing, incoming) == {}


def test_compare_metadata_ignores_funding_vocab_augmentation():
    """Funder/award vocabulary ids match even when names were filled in."""
    existing = _base_record(
        metadata={
            "funding": [
                {
                    "funder": {"id": "00k4n6c32", "name": "European Commission"},
                    "award": {
                        "id": "00k4n6c32::246686",
                        "title": {"en": "Some grant"},
                        "number": "246686",
                    },
                }
            ]
        }
    )
    incoming = _base_record(
        metadata={
            "funding": [
                {
                    "funder": {"id": "00k4n6c32"},
                    "award": {"id": "00k4n6c32::246686"},
                }
            ]
        }
    )

    assert compare_metadata(existing, incoming) == {}


def test_compare_metadata_detects_new_meeting_place_only():
    """meeting:meeting with only place on B diffs when A has no meeting."""
    existing = _base_record()
    incoming = _base_record(custom_fields={"meeting:meeting": {"place": "Lewisburg"}})

    differences = compare_metadata(existing, incoming)

    assert differences["B"]["custom_fields"]["meeting:meeting"] == {
        "place": "Lewisburg"
    }
    assert differences["A"]["custom_fields"]["meeting:meeting"] == {"place": None}


def test_compare_metadata_detects_new_thesis():
    """thesis:thesis newly on B appears in the custom_fields diff."""
    existing = _base_record()
    incoming = _base_record(
        custom_fields={
            "thesis:thesis": {
                "university": "Bucknell University",
                "type": "BA",
            }
        }
    )

    differences = compare_metadata(existing, incoming)

    assert differences["B"]["custom_fields"]["thesis:thesis"]["university"] == (
        "Bucknell University"
    )
    assert differences["A"]["custom_fields"]["thesis:thesis"]["university"] is None


def test_compare_metadata_unchanged_when_new_fields_already_match():
    """Matching copyright / meeting values produce an empty diff."""
    existing = _base_record(
        metadata={"copyright": "© 2023."},
        custom_fields={"meeting:meeting": {"place": "Lewisburg"}},
    )
    incoming = deepcopy(existing)

    assert compare_metadata(existing, incoming) == {}


def test_compare_metadata_detects_kcr_institution_department_and_book_series():
    """kcr:institution_department and kcr:book_series newly on B are reported."""
    existing = _base_record()
    incoming = _base_record(
        custom_fields={
            "kcr:institution_department": "Education",
            "kcr:book_series": [
                {"series_title": "My series", "series_volume": "8"},
            ],
        }
    )

    differences = compare_metadata(existing, incoming)
    custom_b = differences["B"]["custom_fields"]

    assert custom_b["kcr:institution_department"] == "Education"
    assert custom_b["kcr:book_series"][0]["series_title"] == "My series"
    assert differences["A"]["custom_fields"]["kcr:institution_department"] is None


def test_compare_metadata_detects_imprint_place_edition_and_journal_volume():
    """Imprint place/edition and journal volume alone trigger a custom_fields diff."""
    existing = _base_record(
        custom_fields={
            "imprint:imprint": {"title": "My Book", "isbn": "0-06-251587-X"},
            "journal:journal": {"title": "My Journal", "issue": "2"},
        }
    )
    incoming = _base_record(
        custom_fields={
            "imprint:imprint": {
                "title": "My Book",
                "isbn": "0-06-251587-X",
                "place": "Lagos",
                "edition": "3",
            },
            "journal:journal": {"title": "My Journal", "issue": "2", "volume": "8"},
        }
    )

    differences = compare_metadata(existing, incoming)
    custom_b = differences["B"]["custom_fields"]

    assert custom_b["imprint:imprint"]["place"] == "Lagos"
    assert custom_b["imprint:imprint"]["edition"] == "3"
    assert custom_b["journal:journal"]["volume"] == "8"


def test_compare_metadata_detects_additional_title_lang_and_description_type():
    """additional_titles.lang and additional_descriptions type/lang are compared."""
    existing = _base_record(
        metadata={
            "additional_titles": [
                {"title": "Subtitle", "type": {"id": "subtitle"}},
            ],
            "additional_descriptions": [
                {
                    "description": "An abstract long enough.",
                    "type": {"id": "abstract"},
                },
            ],
        }
    )
    incoming = _base_record(
        metadata={
            "additional_titles": [
                {
                    "title": "Subtitle",
                    "type": {"id": "subtitle"},
                    "lang": {"id": "eng"},
                },
            ],
            "additional_descriptions": [
                {
                    "description": "An abstract long enough.",
                    "type": {"id": "methods"},
                    "lang": {"id": "eng"},
                },
            ],
        }
    )

    differences = compare_metadata(existing, incoming)
    meta_b = differences["B"]["metadata"]

    assert meta_b["additional_titles"][0]["lang"]["id"] == "eng"
    assert meta_b["additional_descriptions"][0]["type"]["id"] == "methods"
    assert meta_b["additional_descriptions"][0]["lang"]["id"] == "eng"


def test_compare_metadata_detects_free_funding_acronym_and_rights_link():
    """Free-text award acronym/program and rights link count as diffs."""
    existing = _base_record(
        metadata={
            "funding": [
                {
                    "funder": {"id": "00k4n6c32"},
                    "award": {
                        "title": {"en": "Some grant"},
                        "number": "246686",
                    },
                }
            ],
            "rights": [{"title": {"en": "Custom license"}}],
        }
    )
    incoming = _base_record(
        metadata={
            "funding": [
                {
                    "funder": {"id": "00k4n6c32"},
                    "award": {
                        "title": {"en": "Some grant"},
                        "number": "246686",
                        "acronym": "SG",
                        "program": "HORIZON",
                    },
                }
            ],
            "rights": [
                {
                    "title": {"en": "Custom license"},
                    "link": "https://example.org/license",
                }
            ],
        }
    )

    differences = compare_metadata(existing, incoming)
    meta_b = differences["B"]["metadata"]

    assert meta_b["funding"][0]["award"]["acronym"] == "SG"
    assert meta_b["funding"][0]["award"]["program"] == "HORIZON"
    assert meta_b["rights"][0]["link"] == "https://example.org/license"


def test_compare_metadata_ignores_rights_props_on_free_text():
    """Vocabulary-only `props` on free-text rights must not count as a change."""
    existing = _base_record(
        metadata={"rights": [{"title": {"en": "Custom license"}}]}
    )
    incoming = _base_record(
        metadata={
            "rights": [
                {
                    "title": {"en": "Custom license"},
                    "props": {
                        "url": "https://example.org/license",
                        "scheme": "custom",
                    },
                }
            ]
        }
    )

    assert compare_metadata(existing, incoming) == {}


def test_compare_metadata_detects_formats_and_references():
    """Formats and references newly on B are reported."""
    existing = _base_record()
    incoming = _base_record(
        metadata={
            "formats": ["application/pdf"],
            "references": [
                {
                    "reference": "Nielsen et al.",
                    "identifier": "0000 0001 1456 7559",
                    "scheme": "isni",
                }
            ],
        }
    )

    differences = compare_metadata(existing, incoming)
    meta_b = differences["B"]["metadata"]

    assert meta_b["formats"] == ["application/pdf"]
    assert meta_b["references"][0]["reference"] == "Nielsen et al."
    assert differences["A"]["metadata"]["formats"] is None
    assert "references" in differences["A"]["metadata"]


def test_compare_metadata_detects_creator_affiliation_changes():
    """Creatibutor affiliations (vocab id and free-text name) are compared."""
    existing = _base_record(
        metadata={
            "creators": [
                {
                    "person_or_org": {
                        "family_name": "Doe",
                        "given_name": "Jane",
                        "type": "personal",
                        "name": "Doe, Jane",
                    },
                    "role": {"id": "author"},
                    "affiliations": [{"id": "cern"}],
                }
            ]
        }
    )
    incoming = _base_record(
        metadata={
            "creators": [
                {
                    "person_or_org": {
                        "family_name": "Doe",
                        "given_name": "Jane",
                        "type": "personal",
                        "name": "Doe, Jane",
                    },
                    "role": {"id": "author"},
                    "affiliations": [
                        {"id": "cern"},
                        {"name": "Michigan State University"},
                    ],
                }
            ]
        }
    )

    differences = compare_metadata(existing, incoming)

    assert differences["B"]["metadata"]["creators"][0]["affiliations"] == [
        {"id": "cern"},
        {"name": "Michigan State University"},
    ]


def test_compare_metadata_detects_codemeta_and_notes():
    """CodeMeta fields and kcr:notes newly on B are reported."""
    existing = _base_record()
    incoming = _base_record(
        custom_fields={
            "code:codeRepository": "https://github.com/my-project",
            "code:programmingLanguage": [{"id": "python"}],
            "code:developmentStatus": {"id": "active"},
            "kcr:notes": "Deposit notes for curators.",
        }
    )

    differences = compare_metadata(existing, incoming)
    custom_b = differences["B"]["custom_fields"]

    assert custom_b["code:codeRepository"] == "https://github.com/my-project"
    assert custom_b["code:programmingLanguage"][0]["id"] == "python"
    assert custom_b["code:developmentStatus"]["id"] == "active"
    assert custom_b["kcr:notes"] == "Deposit notes for curators."
    assert differences["A"]["custom_fields"]["code:codeRepository"] is None
    assert differences["A"]["custom_fields"]["kcr:notes"] is None


def test_compare_metadata_ignores_codemeta_vocab_titles():
    """CodeMeta developmentStatus compares on `id` only."""
    existing = _base_record(
        custom_fields={
            "code:developmentStatus": {
                "id": "active",
                "title": {"en": "Active"},
            },
            "code:programmingLanguage": [
                {"id": "python", "title": {"en": "Python"}},
            ],
        }
    )
    incoming = _base_record(
        custom_fields={
            "code:developmentStatus": {"id": "active"},
            "code:programmingLanguage": [{"id": "python"}],
        }
    )

    assert compare_metadata(existing, incoming) == {}


def test_compare_metadata_detects_name_only_funding_slice():
    """Funder name + free-text award slice diffs when acronym changes."""
    existing = _base_record(
        metadata={
            "funding": [
                {
                    "funder": {"name": "Private Foundation"},
                    "award": {
                        "title": {"en": "Local grant"},
                        "number": "LG-1",
                    },
                }
            ]
        }
    )
    incoming = _base_record(
        metadata={
            "funding": [
                {
                    "funder": {"name": "Private Foundation"},
                    "award": {
                        "title": {"en": "Local grant"},
                        "number": "LG-1",
                        "acronym": "LG",
                        "program": "Community",
                    },
                }
            ]
        }
    )

    differences = compare_metadata(existing, incoming)

    assert differences["B"]["metadata"]["funding"][0]["award"]["acronym"] == "LG"
    assert differences["B"]["metadata"]["funding"][0]["award"]["program"] == "Community"
