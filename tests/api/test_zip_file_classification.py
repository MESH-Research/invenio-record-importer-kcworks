# Part of invenio-record-importer-kcworks.
# Copyright (C) 2026, MESH Research.
#
# invenio-record-importer-kcworks is free software; you can redistribute it
# and/or modify it under the terms of the MIT License; see
# LICENSE file for more details.

"""Tests for zip classification and extraction in the import endpoint."""

import io
import unicodedata
import zipfile

import pytest
from werkzeug.datastructures import FileStorage
from werkzeug.exceptions import BadRequest

from invenio_record_importer_kcworks.resources import (
    extract_zip_files,
    is_non_record_zip_file,
)
from invenio_record_importer_kcworks.services.files import FilesHelper


def _make_zip_bytes(members: dict[str, bytes]) -> bytes:
    """Build an in-memory zip archive.

    Args:
        members: Mapping of archive member names to their contents.

    Returns:
        The raw bytes of the zip archive.
    """
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        for name, content in members.items():
            archive.writestr(name, content)
    return buffer.getvalue()


def _file(filename: str, content_type: str | None = None) -> FileStorage:
    """Build a werkzeug FileStorage for an upload part.

    Args:
        filename: The filename the client sent.
        content_type: The content type the client sent, if any.

    Returns:
        A FileStorage object with a small body.
    """
    return FileStorage(
        stream=io.BytesIO(b"body"),
        filename=filename,
        content_type=content_type,
    )


def _metadata_with_entries(entries) -> list[dict]:
    """Build a one-record metadata list with the given `files.entries`.

    Args:
        entries: Either a dict keyed by filename or a list of entry dicts.

    Returns:
        A list containing one record metadata dict.
    """
    return [{"files": {"enabled": True, "entries": entries}}]


def test_zip_matching_entry_key_is_record_file(app):
    """A zip whose name equals an entry key is not a batch archive."""
    metadata = _metadata_with_entries({"bundle.zip": {"key": "bundle.zip"}})
    assert is_non_record_zip_file(_file("bundle.zip"), metadata) is False


def test_zip_matching_entry_key_without_extension_is_record_file(app):
    """A `.zip` upload matches an entry key that omits the extension."""
    metadata = _metadata_with_entries({"bundle": {"key": "bundle"}})
    assert is_non_record_zip_file(_file("bundle.zip"), metadata) is False


def test_upper_case_zip_extension_matches_entry_key(app):
    """A `.ZIP` upload matches an entry key that omits the extension."""
    metadata = _metadata_with_entries({"bundle": {"key": "bundle"}})
    assert is_non_record_zip_file(_file("bundle.ZIP"), metadata) is False


def test_zip_matching_list_entry_key_is_record_file(app):
    """List-shaped entries are matched on each entry's `key` value."""
    metadata = _metadata_with_entries([{"key": "bundle.zip"}])
    assert is_non_record_zip_file(_file("bundle.zip"), metadata) is False


def test_zip_matching_any_record_is_record_file(app):
    """A zip matching an entry in any record in the batch is a record file."""
    metadata = [
        {"files": {"enabled": True, "entries": {"other.zip": {}}}},
        {"files": {"enabled": True, "entries": {"bundle.zip": {}}}},
    ]
    assert is_non_record_zip_file(_file("bundle.zip"), metadata) is False


def test_zip_not_named_in_entries_is_batch_archive(app):
    """A zip that no record names is treated as a batch archive."""
    metadata = _metadata_with_entries({"bundle.zip": {"key": "bundle.zip"}})
    assert is_non_record_zip_file(_file("batch.zip"), metadata) is True


def test_zip_detected_by_mimetype_without_extension(app):
    """A zip identified only by content type is treated as a batch archive."""
    assert is_non_record_zip_file(
        _file("upload", content_type="application/zip"), []
    ) is True


def test_decomposed_zip_name_matches_precomposed_entry_key(app):
    """An NFD zip name from macOS matches an NFC entry key."""
    nfc_name = "Café.zip"
    nfd_name = unicodedata.normalize("NFD", nfc_name)
    metadata = _metadata_with_entries({nfc_name: {"key": nfc_name}})
    assert is_non_record_zip_file(_file(nfd_name), metadata) is False


def test_sanitize_filename_normalizes_decomposed_names_to_nfc():
    """Sanitizing keeps accents by composing them, not by dropping them."""
    nfc_name = "Café.pdf"
    nfd_name = unicodedata.normalize("NFD", nfc_name)
    assert FilesHelper.sanitize_filename(nfd_name) == nfc_name


def test_extract_normalizes_decomposed_member_names(app):
    """Batch members with NFD names are extracted with NFC names."""
    nfc_name = "Café.pdf"
    nfd_name = unicodedata.normalize("NFD", nfc_name)
    archive_bytes = _make_zip_bytes({f"folder/{nfd_name}": b"one"})
    upload = FileStorage(stream=io.BytesIO(archive_bytes), filename="batch.zip")

    extracted = extract_zip_files(upload)

    assert [f.filename for f in extracted] == [nfc_name]


def test_non_zip_file_is_not_batch_archive(app):
    """A non-zip file is never a batch archive."""
    metadata = _metadata_with_entries({"paper.pdf": {"key": "paper.pdf"}})
    assert is_non_record_zip_file(
        _file("paper.pdf", content_type="application/pdf"), metadata
    ) is False


def test_extract_keeps_spaces_and_accents_in_member_names(app):
    """Batch members keep their names, including spaces and accents."""
    archive_bytes = _make_zip_bytes({
        "folder/my file.pdf": b"one",
        "folder/Café.pdf": b"two",
    })
    upload = FileStorage(stream=io.BytesIO(archive_bytes), filename="batch.zip")

    extracted = extract_zip_files(upload)

    assert sorted(f.filename for f in extracted) == ["Café.pdf", "my file.pdf"]


def test_extract_rejects_subfolders(app):
    """A zip with nested subfolders is rejected."""
    archive_bytes = _make_zip_bytes({"a/b/c.pdf": b"x"})
    upload = FileStorage(stream=io.BytesIO(archive_bytes), filename="batch.zip")

    with pytest.raises(BadRequest):
        extract_zip_files(upload)


def test_nested_zip_is_kept_whole(app):
    """A zip inside a batch archive is not unpacked a second time."""
    inner_bytes = _make_zip_bytes({"inner.pdf": b"inner"})
    archive_bytes = _make_zip_bytes({"record.zip": inner_bytes})
    upload = FileStorage(stream=io.BytesIO(archive_bytes), filename="batch.zip")

    extracted = extract_zip_files(upload)

    assert [f.filename for f in extracted] == ["record.zip"]
    assert extracted[0].stream.read() == inner_bytes
