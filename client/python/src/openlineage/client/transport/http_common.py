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

    When ``url``'s path already ends with ``endpoint``, ``url`` is returned unchanged
    so a URL that already names the full endpoint is not doubled.
    """
    if endpoint is None:
        return url
    endpoint_parts = [part for part in endpoint.strip("/").split("/") if part]
    if not endpoint_parts:
        return url

    parts = urlsplit(url.strip())
    path_parts = [part for part in parts.path.split("/") if part]
    if len(path_parts) >= len(endpoint_parts) and path_parts[-len(endpoint_parts) :] == endpoint_parts:
        return url

    new_path = "/" + "/".join([*path_parts, *endpoint_parts])
    return urlunsplit((parts.scheme, parts.netloc, new_path, parts.query, parts.fragment))
