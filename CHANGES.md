# Changelog

## 1.3.2 (2026-12-18)

- **Importing drafts**: Fix errors when trying to change ownership on imported
  records that have been left in draft state deliberately.
- **Security**: Ensure transitive orjson dependency is excluded.

## 1.3.1 (2026-12-17)

- **Testing**
  - **config**: Update pytest fixture registration.
  - **users**: Add memberships to user fixture profile shape.

## 1.3.0 (2026-12-16)

- **Draft-only import**: Add a `publish` flag (default `True`). When `False`,
  the loader still creates/updates the draft and uploads files, but skips
  community submission/inclusion, group-collection attach, publish, and
  published-record stats events.
- **Review-required import**: Honor `review_required` (default now `False`).
  When `True`, submit a community-submission and leave the draft unaccepted.
  When `False`, accept only if the importing user has `include_directly`.
  Community mutations still run as `system_identity`.

## 1.2.2 (2026-12-15)

- **Restricted record import**: Allow importing records with
  `access.record: restricted` by publishing the draft directly, then attaching
  it to the community via community-inclusion (instead of community-submission,
  which cannot register a DataCite DOI while the record is restricted).

## 1.2.0 (2026-12-15)

- **Imported record stats**: Properly backdate records of community inclusion
  when records are imported with backdated created dates, and roll back the
  stats collection bookmarks for affected communities so that the changes will
  be reflected in the next round of stats calculations.

## 1.1.7 (2026-12-11)

- **Record updating**: Fix dropped fields when updating an existing record.
- **Testing**: Minor test maintenance.
- **Vocabularies**: Remove defunct identifier schemes from scheme vocabularies.

## 1.1.6 (2026-12-03)

- **Embargoed record handling**: Fix loader handling of access validation
  issues. Embargoed records without any access.record value were being silently
  skipped. This is solved by fixing two issues:
  1. Ensuring that validation errors from the access object validation (which
     happens separately from the main metadata validation) are picked up in the
     result object as a ValidationError; and
  2. Ensuring that records without an access.status value are assigned a default
     so that they can pass access validation. (Especially if the provider of the
     metadata assumes that `embargoed` renders the `record` access value
     unnecessary.)
- **Record loader**: Along with these fixes come some organizational refactors
  to improve code clarity and maintainability.
- **Testing**: This version also includes a small update to CI testing
  configuration to mimic mimetype overrides added to KCWorks.

## 1.1.5 (2026-12-02)

- **Zip file handling**: Distinguish properly betwen ZIP files that accompany
  individual records and ZIP files carrying files for a record batch. When the
  API view receives a zip file with a request, check to see whether its name
  matches any of the filenames declared for record files in the accompanying
  metadata.
- **File name sanitization**: Harmonize file name handling by using the same
  sanitization function when the files are being renamed for upload and whenever
  filenames and metadata file entry keys are being compared.

## 1.1.4 (2026-11-30)

- **File handling**: Allow flipping existing metadata-only records to carry
  files if a reimport of the same import id adds files.
- **Scaling**: Increase form body payload limits on importer route, allowing for
  large JSON bodies for big record sets
- **Chore**: Formatting and log-level cleanup
- **Tests**:
  - Update shared fixtures submodule
  - New tests for increased payload limits and file handling changes
- **CI**: update workflow action pinned hashes

## 1.1.3 (2026-11-25)

- Switch import flag defaults:
  - "all_or_none" now defaults to False: by default the importer will now
    continue past failed records and report the mixed results.
  - "clean_filenames" now defaults to True: by default the importer will
    sanitize filenames to ensure they contain no invalid or problem characters.

## 1.1.2 (2026-11-21)

- **Bug fix**: Fix broken owner comparison if owner of a pre-existing record is
  "system".

## 1.1.1 (2026-11-21)

- **API response shape (breaking)**: Rename the successful-records array from
  `data` to `imported_records`, and serialize keys as `status`, `message`,
  `errors`, then `imported_records` last.
- **Error reporting**: Fix lazy string serialization error when collecting some
  validation error message for reporting.

## 1.1.0 (2026-11-21)

- **Error reporting**
  - Normalize validation errors from all origins to a consistent format: lists
    of {field, messages} with dot-separated field paths for readability.
  - Catch ValidationErrorWithMessageAsList raised by PID failures on publication
    _after_ schema validation passes. (This was causing 502 errors that
    short-circuited the proper result reporting.)
- **Safer record cleanup**
  - Avoid deleting records or files that weren't created during the current
    import session. (Pre-existing drafts, but especially pre-existing published
    records.)
  - Document limitations to rollback of earlier successfully imported records
    after a subsequent failure with the `all_or_none` flag.
- **Better partial-success handling**
  - Correctly return HTTP 207 response after a partial success (with
    `all_or_none=False`);
- **Pre-existing reviews**
  - Properly cancel pre-existing reviews before trying to delete them.
  - Centralize review cancellation logic in a new ReviewsHelper
    (`services/reviews.py`)
- **Other refactoring**
  - Encapsulate DOI/source-id deleted-record paths;
- **Other bug fixes**
  - Fix key error caused by empty DOI field.
- **New/updated tests**
  - Mixed publish-validation REST cases (all_or_none true/false)
  - Empty-DOI / metadata error typing fixes
  - Soft-deleted re-import service test (new)
  - Records-helper coverage additions
  - conftest / uv.lock tweaks
  - tests/fixtures pointer: a18ce09 → f027b59 (source of the 3 ruff fails)

## 1.0.2 (2026-11-21)

- **Error handling:** add proper handling for errors raised when the import
  record's identifiers belong to a previously deleted record

## 1.0.1 (2026-11-20)

- **Bug fix:** importer was trying to sanitize files on the local file system
  for any metadata-only import. We've now cleared up the confusion so that this
  only runs for true local-files imports.

**Restarting version numbering after a long period of neglect**

## 0.4.0 (2025-10-05)

- Added service methods and a CLI to updated created dates for legacy CORE
  records and communities based on their original creation dates.
- Updated testing infrastructure.
- Updated dependencies and submodule structure.

## 0.3.0-alpha1

- Initial release of the streamlined importer API.
