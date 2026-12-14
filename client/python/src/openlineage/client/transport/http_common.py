# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0
"""Common constants and utilities shared between HTTP and Async HTTP transports."""

from typing import Any
from urllib.parse import urlsplit, urlunsplit

# Default retry configuration for HTTP transports
DEFAULT_RETRY_CONFIG: dict[str, Any] = {
    "total": 5,
    "read": 5,
    "connect": 5,
    "backoff_factor": 0.3,
    "status_forcelist": [500, 502, 503, 504],
    "allowed_methods": ["HEAD", "POST"],
}


def append_endpoint(url: str, endpoint: str | None) -> str:
    """Append ``endpoint`` to ``url``, keeping any path already on ``url``.

    ``urllib.parse.urljoin`` replaces the final path segment when ``url`` does not
    end in ``/``, so a configured prefix such as ``http://host/prefix`` is dropped.
    This joins path segments instead. Query and fragment on ``url`` are preserved.

    When ``url``'s path already ends with ``endpoint``, the stripped ``url`` is
    returned so a URL that already names the full endpoint is not doubled.
    An explicit trailing slash on ``endpoint`` is preserved, as the previous
    ``urljoin`` behavior did, as are internal empty segments in both paths
    (e.g. ``custom//lineage``). Surrounding whitespace on ``url`` is stripped on
    every path: the sync transport already stores a stripped URL, but the async
    transport keeps the configured value.
    """
    clean_url = url.strip()
    if endpoint is None:
        return clean_url
    stripped_endpoint = endpoint.strip()
    endpoint_core = stripped_endpoint.strip("/")
    # Boundary-trimmed segments, with internal empty segments kept, are only for
    # the suffix comparison below: "custom/lineage" must not match "custom//lineage".
    endpoint_parts = endpoint_core.split("/")
    if not any(endpoint_parts):
        return clean_url
    trailing_slash = stripped_endpoint.endswith("/")

    parts = urlsplit(clean_url)
    path_core = parts.path.strip("/")
    path_parts = path_core.split("/") if path_core else []
    if len(path_parts) >= len(endpoint_parts) and path_parts[-len(endpoint_parts) :] == endpoint_parts:
        if trailing_slash and not parts.path.endswith("/"):
            path = parts.path + "/"
            return urlunsplit((parts.scheme, parts.netloc, path, parts.query, parts.fragment))
        return clean_url

    new_path = parts.path.rstrip("/") + "/" + endpoint_core
    if trailing_slash:
        new_path += "/"
    return urlunsplit((parts.scheme, parts.netloc, new_path, parts.query, parts.fragment))
