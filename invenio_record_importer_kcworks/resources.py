"""REST resources for the record importer API."""

import json
import mimetypes
import zipfile
from tempfile import SpooledTemporaryFile

import marshmallow as ma
from flask import Response, g, jsonify
from flask import current_app as app
from flask_resources import Resource, ResourceConfig
from flask_resources.config import from_conf
from flask_resources.context import resource_requestctx
from flask_resources.parsers.decorators import request_parser
from flask_resources.resources import route
from flask_resources.responses import ResponseHandler
from flask_resources.serializers.json import JSONSerializer
from invenio_oauth2server.decorators import require_api_auth, require_oauth_scopes
from invenio_records_resources.services.errors import PermissionDeniedError
from werkzeug.datastructures import ImmutableMultiDict
from werkzeug.exceptions import (
    BadRequest,
    Forbidden,
    MethodNotAllowed,
    NotFound,
    UnprocessableEntity,
)

from .parser import RequestMultipartParser, request_body_parser
from .services.files import FilesHelper
from .types import FileData


def bool_from_string(value: str) -> bool:
    """Convert a string to a boolean.

    If the value is already a boolean, just return it. If the value is not a
    standard string representation of a boolean, raise a BadRequest exception.

    Returns:
        Description of the return value.

    Raises:
        BadRequest: Raised when the operation fails.
    """
    if value in ["true", "True", "TRUE", "1", True]:
        return True
    elif value in ["false", "False", "FALSE", "0", False]:
        return False
    else:
        raise BadRequest(f"Invalid boolean value: {value}")


def is_non_record_zip_file(file, metadata) -> bool:
    """Check if a file is a zip archive not named in a record's file entries.

    Args:
        file: A werkzeug FileStorage object.
        metadata: A list of dictionaries holding all import record metadata.

    Filenames and entry keys are compared after Unicode NFC normalization, so
    that, for example, an NFD filename from macOS matches an NFC metadata key.
    A `.zip` extension (in any letter case) is allowed to be absent from the
    entry key.

    Returns:
        True if the file is a zip archive that is not named in any record's
        file entries (i.e. an upload batch archive), False otherwise.
    """
    is_non_record_zip = False
    if file.filename and file.filename.lower().endswith(".zip"):
        is_non_record_zip = True
    elif file.mimetype and file.mimetype == "application/zip":
        is_non_record_zip = True
    elif file.content_type and file.content_type == "application/zip":
        is_non_record_zip = True

    if is_non_record_zip:
        filename = FilesHelper.sanitize_filename(file.filename or "")
        has_zip_ext = filename.lower().endswith(".zip")
        for rec in metadata:
            entries = rec.get("files", {}).get("entries", {})
            if isinstance(entries, list):
                entries = {e["key"]: e for e in entries if "key" in e}
            for key in entries:
                key = FilesHelper.sanitize_filename(key)
                if filename == key or (has_zip_ext and filename[:-4] == key):
                    return False

    return is_non_record_zip


def extract_zip_files(zip_file) -> list[FileData]:
    """Extract files from a zip archive.

    Args:
        zip_file: A werkzeug FileStorage object containing a zip archive.

    Returns:
        A list of FileData objects for each file in the zip archive.

    Raises:
        BadRequest: If the zip file is invalid or contains subfolders.
    """
    extracted_files = []

    try:
        zip_file.stream.seek(0)

        with zipfile.ZipFile(zip_file.stream, "r") as zip_archive:
            file_names = zip_archive.namelist()

            if not file_names:
                raise BadRequest("Zip archive is empty")

            # Check for subfolders - files must be in a single folder with no subfolders
            root_dirs = set()
            for file_name in file_names:
                if file_name.endswith("/"):
                    continue

                # Split the path to check for subfolders
                parts = file_name.split("/")
                if len(parts) > 1:
                    root_dir = parts[0]
                    root_dirs.add(root_dir)
                    if len(parts) > 2:
                        raise BadRequest(
                            f"Zip archive contains subfolders. "
                            "Files must be in a single compressed folder "
                            "with no subfolders. "
                            f"Found: {file_name}"
                        )

            # If all files are in a single root directory, extract them
            # Otherwise, if files are at the root, extract them directly
            if len(root_dirs) > 1:
                raise BadRequest(
                    f"Zip archive contains files in multiple folders. "
                    f"Files must be in a single compressed folder. "
                    f"Found folders: {', '.join(root_dirs)}"
                )

            for file_name in file_names:
                # Skip directory entries
                if file_name.endswith("/"):
                    continue

                file_content = zip_archive.read(file_name)

                extracted_stream = SpooledTemporaryFile(
                    max_size=10 * 1024 * 1024
                )  # 10MB
                extracted_stream.write(file_content)
                extracted_stream.seek(0)

                display_filename = (
                    file_name.split("/")[-1] if "/" in file_name else file_name
                )

                mimetype, _ = mimetypes.guess_type(display_filename)
                content_type = mimetype or "application/octet-stream"

                extracted_file = FileData(
                    filename=FilesHelper.sanitize_filename(display_filename),
                    content_type=content_type,
                    mimetype=content_type,
                    mimetype_params={},
                    stream=extracted_stream,
                )

                extracted_files.append(extracted_file)

        zip_file.stream.seek(0)

    except zipfile.BadZipFile:
        raise BadRequest(f"Invalid zip archive: {zip_file.filename}") from None
    except Exception as e:
        if isinstance(e, BadRequest):
            raise
        raise BadRequest(f"Error extracting zip archive: {str(e)}") from e

    return extracted_files


# Decorators

request_form_data = request_body_parser(
    parsers=from_conf("request_body_parsers"),
    default_content_type=str(from_conf("default_content_type")),
)

request_parsed_view_args = request_parser(
    {
        "community": ma.fields.String(),
    },
    location="view_args",
)


class RecordImporterResourceConfig(ResourceConfig):
    """RecordImporterResourceConfig."""

    blueprint_name = "record_importer_kcworks"

    url_prefix = "/import"

    # Error handlers are registered on the blueprint by flask_resources
    # using the ``Blueprint.register_error_handler()`` method.
    error_handlers = {
        Forbidden: lambda e: (
            {"message": str(e), "status": 403},
            403,
        ),
        PermissionDeniedError: lambda e: (
            {
                "message": (
                    "The user does not have the necessary permissions to "
                    "import records via this endpoint."
                ),
                "status": 403,
            },
            403,
        ),
        MethodNotAllowed: lambda e: (
            {"message": str(e), "status": 405},
            405,
        ),
        NotFound: lambda e: (
            {"message": str(e), "status": 404},
            404,
        ),
        BadRequest: lambda e: (
            {"message": str(e), "status": 400},
            400,
        ),
        json.JSONDecodeError: lambda e: (
            {
                "message": (
                    f"Invalid metadata JSON: {e.msg} (line {e.lineno} column {e.colno})"
                ),
                "status": 400,
            },
            400,
        ),
        ma.ValidationError: lambda e: (
            {"message": str(e), "status": 400},
            400,
        ),
        UnprocessableEntity: lambda e: (
            {"message": str(e), "status": 422},
            422,
        ),
        RuntimeError: lambda e: (
            {"message": str(e), "status": 500},
            500,
        ),
        NotImplementedError: lambda e: (
            {"message": str(e), "status": 501},
            501,
        ),
    }

    # Request parsing
    default_content_type = "multipart/form-data"
    request_body_parsers = {"multipart/form-data": RequestMultipartParser()}

    # Response handling
    default_accept_mimetype = "application/json"
    response_handlers = {"application/json": ResponseHandler(JSONSerializer())}


class RecordImporterResource(Resource):
    """RecordImporterResource."""

    def __init__(self, config, service):
        """Initialize the instance."""
        super().__init__(config)
        self.service = service

    def create_url_rules(self):
        """Create the URL rules for the record resource.

        Registered by flask_resources on the blueprint using the
        ``Blueprint.add_url_rule()`` method.


        Returns:
            Description of the return value.
        """
        return [
            route("POST", "/<community>", self.import_records),
        ]

    @request_parsed_view_args
    @request_form_data
    @require_api_auth()
    @require_oauth_scopes("records:import")
    def import_records(self):
        """Import records.

        Expects one view argument (url path parameter) for the community ID. This
        can be either the community UUID or the community url slug.

        Expects a multipart/form-data request with the following fields in the
        form data:

        - community(str): The community ID.
        - files(ImmutableMultiDict[str, FileStorage]): The files to import. Each
          key in the dictionary should be identical, "files". Each value is a
          werkzeug.datastructures.FileStorage object. *Note: the list of values
          must be obtained by calling .getlist("files") on the ImmutableMultiDict.
          Requesting the key "files" will return only the first value in the
          dictionary.
        - metadata(dict): The metadata to attach to the records.
        - review_required(bool): When True, submit community review and leave
          the draft unaccepted. When False (default), accept only if the
          importing user has `include_directly`. Ignored when publish is False.
        - strict_validation(bool): Whether to strictly validate the records.
        - all_or_none(bool): Abort on first failure and roll back earlier
          successes where safe (new creates; edit drafts this import opened
          on published works). Does not delete pre-existing drafts or reverse
          re-published updates to pre-existing works.
        - notify_record_owners(bool): Whether to send email notifications to users
          identified as record owners.
        - no_updates(bool): When True, refuse to update existing matched records
          whose metadata differs. Default False (updates allowed).
        - publish(bool): When True (default), submit each draft to the
          community. Acceptance depends on `review_required`. When False,
          leave records as unpublished drafts with no community connection.
        - id_scheme(str): Primary source identifier scheme for dedupe.
        - alternate_id_scheme(str): Optional secondary source identifier scheme.

        Returns:
            Description of the return value.

        Raises:
            BadRequest: Raised when the operation fails.
        """
        community_id = resource_requestctx.view_args.get("community")
        file_data = resource_requestctx.data["files"]
        app.logger.debug(f"in resource file_data type: {file_data}")
        if isinstance(file_data, ImmutableMultiDict):
            file_data = file_data.getlist("files")

        raw_metadata = resource_requestctx.data["form"].get("metadata")
        if raw_metadata is None or raw_metadata == "":
            raise BadRequest(
                "Missing metadata form field. Provide a JSON array of record objects."
            )
        metadata = json.loads(raw_metadata)

        if not isinstance(metadata, list):
            raise BadRequest(
                "Invalid metadata. 'Metadata' must be an array of metadata objects. "
                "Did you submit a single metadata object not enclosed in an array?"
            )

        id_scheme = resource_requestctx.data["form"].get("id_scheme", "import-recid")
        alternate_id_scheme = resource_requestctx.data["form"].get(
            "alternate_id_scheme", ""
        )
        review_required = bool_from_string(
            resource_requestctx.data["form"].get("review_required", False)
        )
        strict_validation = bool_from_string(
            resource_requestctx.data["form"].get("strict_validation", True)
        )
        all_or_none = bool_from_string(
            resource_requestctx.data["form"].get("all_or_none", False)
        )
        notify_record_owners = bool_from_string(
            resource_requestctx.data["form"].get("notify_record_owners", False)
        )
        no_updates = bool_from_string(
            resource_requestctx.data["form"].get("no_updates", False)
        )
        publish = bool_from_string(
            resource_requestctx.data["form"].get("publish", True)
        )

        processed_files = []
        for file in file_data:
            if is_non_record_zip_file(file, metadata):
                app.logger.debug(f"Extracting zip archive: {file.filename}")
                extracted_files = extract_zip_files(file)
                processed_files.extend(extracted_files)
                app.logger.debug(
                    f"Extracted {len(extracted_files)} files from zip archive"
                )
            else:
                processed_files.append(
                    FileData(
                        filename=file.filename,
                        content_type=file.content_type,
                        mimetype=file.mimetype,
                        mimetype_params=file.mimetype_params,
                        stream=file.stream,
                    )
                )

        file_data = processed_files

        import_result = self.service.import_records(
            identity=g.identity,
            file_data=file_data,
            metadata=metadata,
            id_scheme=id_scheme,
            alternate_id_scheme=alternate_id_scheme,
            community_id=community_id,
            review_required=review_required,
            strict_validation=strict_validation,
            all_or_none=all_or_none,
            no_updates=no_updates,
            notify_record_owners=notify_record_owners,
            publish=publish,
        )
        app.logger.debug(f"in resource import_result: {import_result.get('status')}")
        if import_result.get("status") == "success":
            return Response(
                json.dumps(import_result, sort_keys=False), mimetype="application/json"
            ), 201
        elif (
            import_result.get("status") in ("partial_success", "multi_status")
            and not all_or_none
        ):
            return jsonify(import_result), 207
        else:
            return jsonify(import_result), 400


def create_api_blueprint(app):
    """Register blueprint on api app.

    Returns:
        Description of the return value.
    """
    ext = app.extensions["invenio-record-importer-kcworks"]
    blueprint = ext.resource.as_blueprint()

    return blueprint
