# Part of Knowledge Commons Works
# Copyright (C) 2024-2026 MESH Research
#
# KCWorks is free software; you can redistribute it and/or modify it
# under the terms of the MIT License; see LICENSE file for more details.

"""Integration tests for importing records with embargo metadata."""

import copy

from invenio_record_importer_kcworks.types import LoaderResult
from tests.fixtures.records import TestRecordMetadata
from tests.helpers.sample_records import (
    sample_metadata_journal_article_pdf,
)

from .test_loader_metadata_errors import LoaderErrorTest
from .test_loader_metadata_success import LoaderTest


class TestLoaderEmbargoActive(LoaderTest):
    """Test importing a journal article with an embargo still in force."""

    @property
    def metadata_source(self):  # noqa: D102
        return copy.deepcopy(sample_metadata_journal_article_pdf)

    def modify_metadata(self, test_metadata: TestRecordMetadata):  # noqa: D102
        test_metadata.update_metadata({
            "access|files": "restricted",
            "access|embargo": {
                "active": True,
                "reason": None,
                "until": "2030-11-25",
            },
        })


class TestLoaderEmbargoExpired(LoaderErrorTest):
    """Test importing a journal article whose embargo end date has passed.

    An embargo marked as active with an `until` date in the past is
    invalid under the `EmbargoSchema` validation. Strict validation
    (the default) should therefore reject the record with a validation
    error rather than creating it.
    """

    @property
    def metadata_source(self):  # noqa: D102
        return copy.deepcopy(sample_metadata_journal_article_pdf)

    def modify_metadata(self, test_metadata: TestRecordMetadata):  # noqa: D102
        test_metadata.update_metadata({
            "access|files": "restricted",
            "access|embargo": {
                "active": True,
                "reason": None,
                "until": "2020-01-01",
            },
        })

    def check_result_errors(self, result: LoaderResult):  # noqa: D102
        assert len(result.errors) > 0
        assert any("validation_error" in e for e in result.errors)
