"""Media-type and CloudEvents structured-data helpers."""

import base64
import json
from typing import Any

from edda.pydantic_utils import to_json_dict

JSON_CONTENT_TYPE = "application/json"
OCTET_STREAM_CONTENT_TYPE = "application/octet-stream"


def media_type(content_type: Any) -> str | None:
    """A media type: a content type without its parameters, lowercased; None
    for none."""
    value = str(content_type or "").split(";", 1)[0].strip().lower()
    return value or None


def is_json_media_type(value: str) -> bool:
    """Whether data of media type ``value`` is JSON: ``*/json`` or
    ``*/*+json`` (the JSON format of CloudEvents, §3.1)."""
    return value.endswith("/json") or value.endswith("+json")


def is_binary_data(data: Any) -> bool:
    """Whether ``data`` is one of Python's bytes-like values."""
    return isinstance(data, (bytes, bytearray, memoryview))


def structured_cloudevent_data(data: Any, content_type: str | None) -> dict[str, Any]:
    """The structured-mode CloudEvents members for ``data``.

    Bytes-like data is ``data_base64`` and defaults to
    ``application/octet-stream``. Every other value is JSON data (Pydantic
    models through their JSON form) and defaults to ``application/json``.
    JSON data keeps its JSON value for a JSON media type; with any other
    media type it is its text: the string itself, or the JSON text of a
    non-string value.
    """
    if is_binary_data(data):
        return {
            "datacontenttype": content_type or OCTET_STREAM_CONTENT_TYPE,
            "data_base64": base64.b64encode(bytes(data)).decode("ascii"),
        }

    value = to_json_dict(data)
    effective_content_type = content_type or JSON_CONTENT_TYPE
    media = media_type(effective_content_type)
    if media is not None and is_json_media_type(media):
        data_value = value
    else:
        data_value = value if isinstance(value, str) else json.dumps(value)
    return {"datacontenttype": effective_content_type, "data": data_value}
