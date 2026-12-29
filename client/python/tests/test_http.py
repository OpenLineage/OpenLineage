# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import datetime
import gzip
import http.client as http_client
import os
from unittest.mock import MagicMock, PropertyMock, patch

import pytest
import requests
from openlineage.client import OpenLineageClient
from openlineage.client.run import Job, Run, RunEvent, RunState
from openlineage.client.serde import Serde
from openlineage.client.transport.http import (
    ApiKeyTokenProvider,
    HttpCompression,
    HttpConfig,
    HttpSslContextConfig,
    HttpTransport,
    TokenProvider,
    _raise_on_method_changing_redirect,
)
from openlineage.client.transport.http_common import redirect_refusal, same_origin
from openlineage.client.uuid import generate_new_uuid


class CustomTokenProvider(TokenProvider):
    pass


@pytest.mark.parametrize(
    ("location", "expected"),
    [
        ("/accepted", True),
        ("http://EXAMPLE.com:80/accepted", True),
        ("http://example.com:8080/accepted", False),
        ("https://example.com/accepted", False),
        ("http://[invalid", False),
    ],
)
def test_redirect_origin_comparison(location, expected):
    assert same_origin("http://example.com/api/v1/lineage", location) is expected


@pytest.mark.parametrize(
    ("status_code", "url", "location", "expected"),
    [
        (
            301,
            "http://example.com/api/v1/lineage",
            "/accepted",
            "Refusing HTTP 301 redirect for lineage event POST",
        ),
        (302, "http://example.com/api/v1/lineage", None, "Refusing HTTP 302 redirect for lineage event POST"),
        (
            303,
            "http://example.com/api/v1/lineage",
            "/accepted",
            "Refusing HTTP 303 redirect for lineage event POST",
        ),
        (307, "http://example.com/api/v1/lineage", "/accepted", None),
        (308, "http://example.com/api/v1/lineage", None, None),
        (
            307,
            "http://example.com/api/v1/lineage",
            "http://other.example/accepted",
            "Refusing cross-origin redirect for lineage event POST: http://other.example/accepted",
        ),
        (307, None, "/accepted", "Refusing cross-origin redirect for lineage event POST: /accepted"),
        (200, "http://example.com/api/v1/lineage", "http://other.example/accepted", None),
    ],
)
def test_redirect_refusal(status_code, url, location, expected):
    assert redirect_refusal(status_code, url, location) == expected


class NotATokenProvider:
    pass


class TestHttpConfig:
    def test_http_loads_full_config(self):
        config = HttpConfig.from_dict(
            {
                "type": "http",
                "url": "http://backend:5000",
                "endpoint": "api/v1/lineage",
                "verify": False,
                "auth": {
                    "type": "api_key",
                    "api_key": "1500100900",
                },
                "compression": "gzip",
                "retry": {
                    "total": 7,
                    "connect": 3,
                    "read": 2,
                    "status": 5,
                    "other": 1,
                    "allowed_methods": ["POST"],
                    "status_forcelist": [500, 502, 503, 504],
                    "backoff_factor": 0.5,
                    "raise_on_redirect": False,
                    "raise_on_status": False,
                },
            },
        )

        assert config.url == "http://backend:5000"
        assert config.endpoint == "api/v1/lineage"
        assert config.verify is False
        assert type(config.auth) is ApiKeyTokenProvider
        assert config.auth.api_key == "1500100900"
        assert config.compression is HttpCompression.GZIP
        assert config.retry == {
            "total": 7,
            "connect": 3,
            "read": 2,
            "status": 5,
            "other": 1,
            "allowed_methods": ["POST"],
            "status_forcelist": [500, 502, 503, 504],
            "backoff_factor": 0.5,
            "raise_on_redirect": False,
            "raise_on_status": False,
        }

    def test_http_loads_minimal_config(self):
        config = HttpConfig.from_dict(
            {
                "type": "http",
                "url": "http://backend:5000/api/v1/lineage",
            },
        )
        assert config.url == "http://backend:5000/api/v1/lineage"
        assert config.verify is True
        assert type(config.auth) is TokenProvider
        assert config.compression is None

    def test_http_retry_config_merges_with_defaults(self):
        """Test that partial retry config is merged with defaults, not replaced"""
        config = HttpConfig.from_dict(
            {
                "type": "http",
                "url": "http://backend:5000",
                "retry": {
                    "total": 10,
                },
            },
        )

        # User-specified value should be applied
        assert config.retry["total"] == 10

        # Default values should be preserved
        assert config.retry["read"] == 5
        assert config.retry["connect"] == 5
        assert config.retry["backoff_factor"] == 0.3
        assert config.retry["status_forcelist"] == [500, 502, 503, 504]
        assert config.retry["allowed_methods"] == ["HEAD", "POST"]

    def test_http_retry_config_overrides_defaults(self):
        """Test that all retry config values can be overridden"""
        config = HttpConfig.from_dict(
            {
                "type": "http",
                "url": "http://backend:5000",
                "retry": {
                    "total": 10,
                    "read": 3,
                    "connect": 2,
                    "backoff_factor": 1.0,
                    "status_forcelist": [500, 503],
                    "allowed_methods": ["POST"],
                },
            },
        )

        # All user-specified values should be applied
        assert config.retry["total"] == 10
        assert config.retry["read"] == 3
        assert config.retry["connect"] == 2
        assert config.retry["backoff_factor"] == 1.0
        assert config.retry["status_forcelist"] == [500, 503]
        assert config.retry["allowed_methods"] == ["POST"]

    def test_http_loads_auth_type_api_key_camelcase(self):
        config = HttpConfig.from_dict(
            {
                "type": "http",
                "url": "http://backend:5000/api/v1/lineage",
                "auth": {
                    "type": "api_key",
                    "apiKey": "1500100900",
                },
            },
        )
        assert type(config.auth) is ApiKeyTokenProvider
        assert config.auth.api_key == "1500100900"

    @pytest.mark.parametrize("auth", [{"apiKey": "1500100900"}, {"api_key": "1500100900"}])
    def test_http_auth_api_key_without_type_is_not_dropped(self, auth):
        config = HttpConfig.from_dict(
            {
                "type": "http",
                "url": "http://backend:5000/api/v1/lineage",
                "auth": auth,
            },
        )
        assert type(config.auth) is ApiKeyTokenProvider
        assert config.auth.get_bearer() == "Bearer 1500100900"

    @pytest.mark.parametrize(
        "auth",
        [
            {"clientId": "client", "clientSecret": "secret", "tokenEndpoint": "https://auth.example.com"},
            {"typo": "api_key", "apiKey": "1500100900"},
            {"type": "", "apiKey": "1500100900"},
        ],
    )
    def test_http_auth_without_type_raises(self, auth):
        with pytest.raises(ValueError, match="`type` is required in auth config"):
            HttpConfig.from_dict(
                {
                    "type": "http",
                    "url": "http://backend:5000/api/v1/lineage",
                    "auth": auth,
                },
            )

    @pytest.mark.parametrize("auth", [{}, None, {"api_key": ""}, {"apiKey": None}, {"type": ""}])
    def test_http_auth_empty_or_none_means_no_auth(self, auth):
        config = HttpConfig.from_dict(
            {
                "type": "http",
                "url": "http://backend:5000/api/v1/lineage",
                "auth": auth,
            },
        )
        assert type(config.auth) is TokenProvider
        assert config.auth.get_bearer() is None

    def test_http_auth_non_dict_raises(self):
        with pytest.raises(ValueError, match="`auth` must be a mapping"):
            HttpConfig.from_dict(
                {
                    "type": "http",
                    "url": "http://backend:5000/api/v1/lineage",
                    "auth": "api_key",
                },
            )

    @patch.dict(
        os.environ,
        {
            "OPENLINEAGE__TRANSPORT__TYPE": "http",
            "OPENLINEAGE__TRANSPORT__URL": "http://backend:5000",
            "OPENLINEAGE__TRANSPORT__AUTH__API_KEY": "1500100900",
        },
    )
    @patch("openlineage.client.client.OpenLineageClient._find_yaml_config_path", return_value=None)
    def test_env_api_key_without_type_is_not_dropped(self, _mock_find_yaml):
        client = OpenLineageClient()
        assert type(client.transport.config.auth) is ApiKeyTokenProvider
        assert client.transport.config.auth.get_bearer() == "Bearer 1500100900"

    def test_http_loads_auth_type_custom(self):
        config = HttpConfig.from_dict(
            {
                "type": "http",
                "url": "http://backend:5000/api/v1/lineage",
                "auth": {
                    "type": f"{__name__}.CustomTokenProvider",
                },
            },
        )
        assert type(config.auth) is CustomTokenProvider

    def test_http_loads_auth_type_cannot_import(self):
        config_dict = {
            "type": "http",
            "url": "http://backend:5000/api/v1/lineage",
            "auth": {
                "type": "fake.module.TokenProvider",
            },
        }
        with pytest.raises(ImportError):
            HttpConfig.from_dict(config_dict)

    def test_http_loads_auth_type_is_not_class(self):
        config_dict = {
            "type": "http",
            "url": "http://backend:5000/api/v1/lineage",
            "auth": {
                "type": "os.path.exists",
            },
        }
        with pytest.raises(TypeError, match="Expected token provider .* to be a class"):
            HttpConfig.from_dict(config_dict)

    def test_http_loads_auth_type_is_not_token_provider(self):
        config_dict = {
            "type": "http",
            "url": "http://backend:5000/api/v1/lineage",
            "auth": {
                "type": f"{__name__}.NotATokenProvider",
            },
        }
        error_msg = f"<class '{__name__}.NotATokenProvider'> is not a subclass of TokenProvider"
        with pytest.raises(TypeError, match=error_msg):
            HttpConfig.from_dict(config_dict)

    def test_http_client_loads_retry(self):
        total = 7
        connect = 3
        read = 2
        status = 5
        other = 1
        backoff = 0.5

        config = HttpConfig.from_dict(
            {
                "type": "http",
                "url": "http://backend:5000",
                "retry": {
                    "total": total,
                    "connect": connect,
                    "read": read,
                    "status": status,
                    "other": other,
                    "allowed_methods": ["POST"],
                    "status_forcelist": [500, 502, 503, 504, 590],
                    "backoff_factor": backoff,
                    "raise_on_redirect": False,
                    "raise_on_status": False,
                },
            },
        )

        client = OpenLineageClient(transport=HttpTransport(config))
        assert client.transport.kind == "http"
        assert client.transport.url == "http://backend:5000"

        # The new implementation stores retry config directly
        retry = client.transport.config.retry
        assert retry["total"] == total
        assert retry["read"] == read
        assert retry["connect"] == connect
        assert retry["status"] == status
        assert retry["other"] == other
        assert retry["allowed_methods"] == ["POST"]
        assert retry["status_forcelist"] == [500, 502, 503, 504, 590]
        assert retry["backoff_factor"] == backoff
        assert retry["raise_on_redirect"] is False
        assert retry["raise_on_status"] is False


class TestHttpTransportSync:
    """Test HttpTransport (sync HTTP functionality)"""

    def test_http_transport_initialization(self):
        config = HttpConfig(url="http://example.com")
        transport = HttpTransport(config)

        assert transport.config == config
        assert transport.url == "http://example.com"
        assert transport.endpoint == "api/v1/lineage"
        assert transport.timeout == 5.0
        assert transport.verify is True

    def test_http_transport_emit_success(self, mock_http_session_class):
        mock_session_class, mock_client, mock_response = mock_http_session_class

        config = HttpConfig(url="http://example.com")
        transport = HttpTransport(config)

        event = RunEvent(
            eventType=RunState.START,
            eventTime="2024-01-01T00:00:00Z",
            run=Run(runId=str(generate_new_uuid())),
            job=Job(namespace="test", name="job"),
            producer="test",
            schemaURL="test",
        )

        transport.emit(event)

        mock_client.post.assert_called_once()
        call_args = mock_client.post.call_args

        assert call_args.kwargs["url"] == "http://example.com/api/v1/lineage"
        assert call_args.kwargs["headers"]["Content-Type"] == "application/json"
        assert call_args.kwargs["hooks"] == {
            "response": [_raise_on_method_changing_redirect],
        }

    def test_http_transport_does_not_mutate_shared_session_hooks(self):
        session = requests.Session()
        caller_hook = MagicMock()
        session.hooks["response"].append(caller_hook)
        hooks = {name: callbacks.copy() for name, callbacks in session.hooks.items()}
        transport = HttpTransport(HttpConfig(url="http://example.com", session=session))

        assert session.hooks == hooks

        response = MagicMock(status_code=200)
        with (
            patch.object(session, "post", return_value=response) as post,
            patch("openlineage.client.serde.Serde.to_json", return_value="{}"),
        ):
            transport.emit(MagicMock())

        assert post.call_args.kwargs["hooks"] == {
            "response": [_raise_on_method_changing_redirect, caller_hook],
        }
        assert session.hooks == hooks

        transport.close()

    def test_http_transport_accepts_callable_session_hook(self):
        session = requests.Session()
        observed = []

        def caller_hook(response, **_):
            observed.append(response.status_code)

        session.hooks["response"] = caller_hook
        response = requests.Response()
        response.status_code = 200
        response._content = b""
        adapter = MagicMock(spec=requests.adapters.HTTPAdapter)
        adapter.send.return_value = response
        transport = HttpTransport(HttpConfig(url="http://example.com", session=session, adapter=adapter))

        with patch("openlineage.client.serde.Serde.to_json", return_value="{}"):
            transport.emit(MagicMock())

        assert observed == [200]
        assert session.hooks["response"] is caller_hook
        adapter.send.assert_called_once()
        transport.close()

    @pytest.mark.parametrize("status_code", [307, 308])
    @pytest.mark.parametrize(
        "location",
        [
            "http://other.example/accepted",
            "http://example.com:8080/accepted",
            "https://example.com/accepted",
        ],
    )
    def test_http_transport_blocks_cross_origin_redirect_before_sending_body(self, status_code, location):
        source = "http://example.com/api/v1/lineage"
        response = requests.Response()
        response.status_code = status_code
        response.url = source
        response.request = requests.Request("POST", source).prepare()
        response.headers["Location"] = location
        response._content = b"redirect response"
        source_adapter = MagicMock(spec=requests.adapters.HTTPAdapter)
        source_adapter.send.return_value = response
        target_adapter = MagicMock(spec=requests.adapters.HTTPAdapter)
        session = requests.Session()
        session.mount(location, target_adapter)
        transport = HttpTransport(
            HttpConfig(
                url="http://example.com",
                session=session,
                adapter=source_adapter,
                custom_headers={"X-Secret": "secret"},
            )
        )

        with patch("openlineage.client.serde.Serde.to_json", return_value='{"event": "lineage"}'):
            with pytest.raises(requests.HTTPError, match="cross-origin redirect"):
                transport.emit(MagicMock())

        source_adapter.send.assert_called_once()
        assert source_adapter.send.call_args.args[0].headers["X-Secret"] == "secret"
        target_adapter.send.assert_not_called()
        transport.close()

    @pytest.mark.parametrize("status_code", [307, 308])
    def test_http_transport_preserves_post_body_on_same_origin_redirect(self, status_code):
        seen = []

        def send(request, **_):
            seen.append(request)
            response = requests.Response()
            response.status_code = status_code if request.url.endswith("/api/v1/lineage") else 200
            response.url = request.url
            response.request = request
            response._content = b""
            if response.status_code != 200:
                response.headers["Location"] = "/accepted"
            return response

        adapter = MagicMock(spec=requests.adapters.HTTPAdapter)
        adapter.send.side_effect = send
        transport = HttpTransport(
            HttpConfig(url="http://example.com", session=requests.Session(), adapter=adapter)
        )
        with patch("openlineage.client.serde.Serde.to_json", return_value='{"event": "lineage"}'):
            assert transport.emit(MagicMock()).status_code == 200

        assert [request.method for request in seen] == ["POST", "POST"]
        assert [request.body for request in seen] == ['{"event": "lineage"}'] * 2
        transport.close()

    @pytest.mark.parametrize("status_code", [301, 302, 303])
    def test_http_transport_rejects_method_changing_redirects(self, status_code):
        response = requests.Response()
        response.status_code = status_code
        response._content = b"redirect response"

        with pytest.raises(requests.HTTPError, match=f"HTTP {status_code} redirect") as error:
            _raise_on_method_changing_redirect(response)

        assert error.value.response.text == "redirect response"

    @pytest.mark.parametrize("status_code", [307, 308])
    def test_http_transport_allows_method_preserving_redirects(self, status_code):
        response = requests.Response()
        response.status_code = status_code
        response.request = requests.Request("POST", "http://example.com/api/v1/lineage").prepare()
        response.headers["Location"] = "/accepted"

        _raise_on_method_changing_redirect(response)

    def test_http_transport_with_gzip_compression(self, mock_http_session_class):
        mock_session_class, mock_client, mock_response = mock_http_session_class

        config = HttpConfig(url="http://example.com", compression=HttpCompression.GZIP)
        transport = HttpTransport(config)

        event = RunEvent(
            eventType=RunState.START,
            eventTime="2024-01-01T00:00:00Z",
            run=Run(runId=str(generate_new_uuid())),
            job=Job(namespace="test", name="job"),
            producer="test",
            schemaURL="test",
        )

        transport.emit(event)

        call_args = mock_client.post.call_args

        assert call_args.kwargs["headers"]["Content-Encoding"] == "gzip"
        # Content should be compressed
        content = call_args.kwargs["data"]
        assert isinstance(content, bytes)
        # Should be able to decompress
        decompressed = gzip.decompress(content)
        assert len(decompressed) > 0

    def test_http_transport_invalid_url(self):
        with pytest.raises(ValueError, match="Need valid url"):
            HttpTransport(HttpConfig(url="not-a-url"))

        with pytest.raises(ValueError, match="Need valid url"):
            HttpTransport(HttpConfig(url=""))

    def test_http_transport_emit_basic(self, mock_http_session_class):
        mock_session_class, mock_client, mock_response = mock_http_session_class

        config = HttpConfig(url="http://example.com")
        transport = HttpTransport(config)

        mock_event = MagicMock()
        with patch("openlineage.client.serde.Serde.to_json", return_value='{"mock": "event"}'):
            transport.emit(mock_event)

        mock_client.post.assert_called_once()

    def test_http_transport_restores_debuglevel_after_failed_emit(self, mock_http_session_class):
        mock_session_class, mock_client, mock_response = mock_http_session_class
        mock_response.status_code = 500
        mock_response.raise_for_status.side_effect = RuntimeError("request failed")

        config = HttpConfig(url="http://example.com")
        transport = HttpTransport(config)
        mock_event = MagicMock()

        previous_debuglevel = http_client.HTTPConnection.debuglevel
        http_client.HTTPConnection.debuglevel = 1
        try:
            with (
                patch("openlineage.client.serde.Serde.to_json", return_value='{"mock": "event"}'),
                pytest.raises(RuntimeError, match="request failed"),
            ):
                transport.emit(mock_event)

            assert http_client.HTTPConnection.debuglevel == 1
        finally:
            http_client.HTTPConnection.debuglevel = previous_debuglevel

    def test_http_transport_session_reused(self, mock_http_session_class):
        mock_session_class, mock_client, mock_response = mock_http_session_class

        config = HttpConfig(url="http://example.com")
        transport = HttpTransport(config)

        mock_event = MagicMock()
        with patch("openlineage.client.serde.Serde.to_json", return_value='{"mock": "event"}'):
            transport.emit(mock_event)

        mock_session_class.assert_called_once()
        mock_client.post.assert_called_once()
        mock_client.close.assert_not_called()

    def test_http_transport_close(self, mock_http_session_class):
        mock_session_class, mock_client, mock_response = mock_http_session_class

        config = HttpConfig(url="http://example.com")
        transport = HttpTransport(config)

        mock_event = MagicMock()
        with patch("openlineage.client.serde.Serde.to_json", return_value='{"mock": "event"}'):
            transport.emit(mock_event)

        transport.close()
        mock_client.close.assert_called_once()


class TestHttpRequestPreparation:
    def test_prepare_request_basic(self):
        config = HttpConfig(url="http://example.com")
        transport = HttpTransport(config)

        event_json = '{"test": "event"}'
        body, headers = transport._prepare_request(event_json)

        assert body == event_json
        assert headers["Content-Type"] == "application/json"

    def test_prepare_request_with_gzip(self):
        config = HttpConfig(url="http://example.com", compression=HttpCompression.GZIP)
        transport = HttpTransport(config)

        event_json = '{"test": "event"}'
        body, headers = transport._prepare_request(event_json)

        assert isinstance(body, bytes)
        assert headers["Content-Type"] == "application/json"
        assert headers["Content-Encoding"] == "gzip"

        # Verify compression worked
        decompressed = gzip.decompress(body).decode("utf-8")
        assert decompressed == event_json

    def test_prepare_request_with_custom_headers(self):
        custom_headers = {"X-Custom": "value", "X-Another": "test"}
        config = HttpConfig(url="http://example.com", custom_headers=custom_headers)
        transport = HttpTransport(config)

        event_json = '{"test": "event"}'
        body, headers = transport._prepare_request(event_json)

        assert headers["Content-Type"] == "application/json"
        assert headers["X-Custom"] == "value"
        assert headers["X-Another"] == "test"

    def test_prepare_request_with_auth(self):
        from openlineage.client.transport.http import ApiKeyTokenProvider

        auth = ApiKeyTokenProvider({"api_key": "test-key"})
        config = HttpConfig(url="http://example.com", auth=auth)
        transport = HttpTransport(config)

        event_json = '{"test": "event"}'
        body, headers = transport._prepare_request(event_json)

        assert headers["Content-Type"] == "application/json"
        assert headers["Authorization"] == "Bearer test-key"


@pytest.mark.unit
class TestHttpMock:
    """Tests that test the complete HTTP transport flow"""

    def test_client_with_http_transport_emits(self, mock_http_session_class):
        mock_session_class, mock_client, mock_response = mock_http_session_class

        config = HttpConfig.from_dict(
            {
                "type": "http",
                "url": "http://backend:5000",
            },
        )
        transport = HttpTransport(config)

        client = OpenLineageClient(transport=transport)
        event = RunEvent(
            eventType=RunState.START,
            eventTime=datetime.datetime.now().isoformat(),
            run=Run(runId=str(generate_new_uuid())),
            job=Job(namespace="http", name="test"),
            producer="prod",
            schemaURL="schema",
        )

        client.emit(event)

        # Verify the post was called with correct parameters
        mock_client.post.assert_called_once()
        call_args = mock_client.post.call_args

        assert call_args.kwargs["url"] == "http://backend:5000/api/v1/lineage"
        assert call_args.kwargs["headers"]["Content-Type"] == "application/json"

        # Verify the content is the serialized event
        actual_content = call_args.kwargs["data"]
        expected_content = Serde.to_json(event)
        assert actual_content == expected_content

    def test_client_with_http_transport_emits_custom_endpoint(self, mock_http_session_class):
        mock_session_class, mock_client, mock_response = mock_http_session_class

        config = HttpConfig.from_dict(
            {
                "type": "http",
                "url": "http://backend:5000",
                "endpoint": "custom/lineage",
            },
        )
        transport = HttpTransport(config)

        client = OpenLineageClient(transport=transport)
        event = RunEvent(
            eventType=RunState.START,
            eventTime=datetime.datetime.now().isoformat(),
            run=Run(runId=str(generate_new_uuid())),
            job=Job(namespace="http", name="test"),
            producer="prod",
            schemaURL="schema",
        )

        client.emit(event)

        # Verify the post was called with correct custom endpoint
        mock_client.post.assert_called_once()
        call_args = mock_client.post.call_args
        assert call_args.kwargs["url"] == "http://backend:5000/custom/lineage"

    @patch.object(OpenLineageClient, "_run_tags", new_callable=PropertyMock)
    def test_client_with_http_transport_emits_with_gzip_compression(
        self, mock_run_tags, mock_http_session_class
    ):
        mock_session_class, mock_client, mock_response = mock_http_session_class
        mock_run_tags.return_value = []

        config = HttpConfig.from_dict(
            {
                "type": "http",
                "url": "http://backend:5000",
                "compression": "gzip",
            },
        )
        transport = HttpTransport(config)

        client = OpenLineageClient(transport=transport)
        event = RunEvent(
            eventType=RunState.START,
            eventTime="2024-04-12T18:04:58.134314",
            run=Run(runId="75782cf3-8be4-49dc-83e5-d2cf6239c168"),
            job=Job(namespace="http", name="test"),
            producer="prod",
            schemaURL="schema",
        )

        client.emit(event)

        # Verify compression was applied
        mock_client.post.assert_called_once()
        call_args = mock_client.post.call_args

        headers = call_args.kwargs["headers"]
        assert headers["Content-Encoding"] == "gzip"

        content = call_args.kwargs["data"]
        assert isinstance(content, bytes)

        # Verify content can be decompressed and matches expected JSON
        decompressed = gzip.decompress(content)
        expected_json = (
            b'{"eventTime": "2024-04-12T18:04:58.134314", "eventType": "START", '
            b'"inputs": [], "job": {"facets": {}, "name": "test", "namespace": "http"}, "outputs": [], '
            b'"producer": "prod", "run": {"facets": {}, "runId": "75782cf3-8be4-49dc-83e5-d2cf6239c168"}, '
            b'"schemaURL": "schema"}'
        )
        assert decompressed == expected_json

    def test_http_transport_custom_headers_applied(self, mock_http_session_class):
        mock_session_class, mock_client, mock_response = mock_http_session_class

        custom_headers = {"X-Custom-Header": "CustomValue", "X-Another-Header": "AnotherValue"}
        config = HttpConfig(url="http://example.com", custom_headers=custom_headers)
        transport = HttpTransport(config)
        mock_event = MagicMock()

        with patch("openlineage.client.serde.Serde.to_json", return_value='{"mock": "event"}'):
            transport.emit(mock_event)

        mock_client.post.assert_called_once()
        call_args = mock_client.post.call_args
        headers = call_args.kwargs["headers"]

        assert headers["X-Custom-Header"] == "CustomValue"
        assert headers["X-Another-Header"] == "AnotherValue"

    def test_http_transport_auth_and_custom_headers_applied(self, mock_http_session_class):
        mock_session_class, mock_client, mock_response = mock_http_session_class

        custom_headers = {"X-Custom-Header": "CustomValue"}
        auth_token = "Bearer test_token"  # noqa: S105

        # Set up config with an ApiKeyTokenProvider
        config = HttpConfig(
            url="http://example.com",
            auth=ApiKeyTokenProvider({"api_key": "test_token"}),
            custom_headers=custom_headers,
        )

        transport = HttpTransport(config)
        mock_event = MagicMock()

        with patch("openlineage.client.serde.Serde.to_json", return_value='{"mock": "event"}'):
            transport.emit(mock_event)

        mock_client.post.assert_called_once()
        call_args = mock_client.post.call_args
        headers = call_args.kwargs["headers"]

        assert headers["Authorization"] == auth_token
        assert headers["X-Custom-Header"] == "CustomValue"

    def test_http_transport_no_custom_headers(self, mock_http_session_class):
        mock_session_class, mock_client, mock_response = mock_http_session_class

        config = HttpConfig(url="http://example.com")
        transport = HttpTransport(config)
        mock_event = MagicMock()

        with patch("openlineage.client.serde.Serde.to_json", return_value='{"mock": "event"}'):
            transport.emit(mock_event)

        mock_client.post.assert_called_once()
        call_args = mock_client.post.call_args
        headers = call_args.kwargs["headers"]

        # Only the Content-Type header should be set if no custom headers
        assert headers["Content-Type"] == "application/json"
        assert "X-Custom-Header" not in headers

    def test_http_transport_compression_with_custom_headers(self, mock_http_session_class):
        mock_session_class, mock_client, mock_response = mock_http_session_class

        custom_headers = {"X-Custom-Header": "CustomValue"}

        config = HttpConfig(
            url="http://example.com", compression=HttpCompression.GZIP, custom_headers=custom_headers
        )
        transport = HttpTransport(config)
        mock_event = MagicMock()

        with (
            patch("openlineage.client.serde.Serde.to_json", return_value='{"mock": "event"}'),
            patch("gzip.compress", return_value=b"compressed_data"),
        ):
            transport.emit(mock_event)

        mock_client.post.assert_called_once()
        call_args = mock_client.post.call_args
        headers = call_args.kwargs["headers"]
        content = call_args.kwargs["data"]

        assert headers["X-Custom-Header"] == "CustomValue"
        assert headers["Content-Encoding"] == "gzip"
        assert content == b"compressed_data"

    @patch.dict(
        os.environ,
        {
            "OPENLINEAGE__TRANSPORT__TYPE": "http",
            "OPENLINEAGE__TRANSPORT__URL": "http://example.com",
            "OPENLINEAGE__TRANSPORT__CUSTOM_HEADERS__CUSTOM_HEADER": "FIRST",
            "OPENLINEAGE__TRANSPORT__CUSTOM_HEADERS__ANOTHER_HEADER": "second",
        },
    )
    def test_http_transport_with_custom_headers_from_env_vars(self, mock_http_session_class):
        mock_session_class, mock_client, mock_response = mock_http_session_class

        transport = OpenLineageClient().transport
        mock_event = MagicMock()

        with patch("openlineage.client.serde.Serde.to_json", return_value='{"mock": "event"}'):
            transport.emit(mock_event)

        mock_client.post.assert_called_once()
        call_args = mock_client.post.call_args
        headers = call_args.kwargs["headers"]

        assert headers["custom_header"] == "FIRST"
        assert headers["another_header"] == "second"


class TestHttpSslContextConfig:
    def test_from_dict_camel_case_keys(self):
        config = HttpSslContextConfig.from_dict(
            {
                "caCertPath": "/etc/ssl/ca-bundle.pem",
                "clientCertPath": "/etc/ssl/client.crt",
                "clientKeyPath": "/etc/ssl/client.key",
            }
        )
        assert config.ca_cert_path == "/etc/ssl/ca-bundle.pem"
        assert config.client_cert_path == "/etc/ssl/client.crt"
        assert config.client_key_path == "/etc/ssl/client.key"

    def test_from_dict_snake_case_keys(self):
        config = HttpSslContextConfig.from_dict(
            {
                "ca_cert_path": "/etc/ssl/ca-bundle.pem",
                "client_cert_path": "/etc/ssl/client.crt",
                "client_key_path": "/etc/ssl/client.key",
            }
        )
        assert config.ca_cert_path == "/etc/ssl/ca-bundle.pem"
        assert config.client_cert_path == "/etc/ssl/client.crt"
        assert config.client_key_path == "/etc/ssl/client.key"

    def test_from_dict_lowercase_keys(self):
        # The environment-variable loader lowercases keys, e.g. `cacertpath`.
        config = HttpSslContextConfig.from_dict(
            {
                "cacertpath": "/etc/ssl/ca-bundle.pem",
                "clientcertpath": "/etc/ssl/client.crt",
                "clientkeypath": "/etc/ssl/client.key",
            }
        )
        assert config.ca_cert_path == "/etc/ssl/ca-bundle.pem"
        assert config.client_cert_path == "/etc/ssl/client.crt"
        assert config.client_key_path == "/etc/ssl/client.key"

    def test_from_dict_defaults_to_none(self):
        config = HttpSslContextConfig.from_dict({})
        assert config.ca_cert_path is None
        assert config.client_cert_path is None
        assert config.client_key_path is None

    def test_from_dict_rejects_key_without_cert(self):
        with pytest.raises(ValueError, match="`clientKeyPath` requires `clientCertPath`"):
            HttpSslContextConfig.from_dict({"clientKeyPath": "/etc/ssl/client.key"})

    def test_direct_construction_rejects_key_without_cert(self):
        with pytest.raises(ValueError, match="`clientKeyPath` requires `clientCertPath`"):
            HttpSslContextConfig(client_key_path="/etc/ssl/client.key")

    def test_as_requests_cert_with_cert_and_key(self):
        config = HttpSslContextConfig(
            client_cert_path="/etc/ssl/client.crt", client_key_path="/etc/ssl/client.key"
        )
        assert config.as_requests_cert() == ("/etc/ssl/client.crt", "/etc/ssl/client.key")

    def test_as_requests_cert_with_combined_file(self):
        config = HttpSslContextConfig(client_cert_path="/etc/ssl/client.pem")
        assert config.as_requests_cert() == "/etc/ssl/client.pem"

    def test_as_requests_cert_without_client_cert(self):
        config = HttpSslContextConfig(ca_cert_path="/etc/ssl/ca-bundle.pem")
        assert config.as_requests_cert() is None

    def test_http_config_parses_ssl_context_section(self):
        config = HttpConfig.from_dict(
            {
                "type": "http",
                "url": "https://backend:5000",
                "sslContext": {
                    "caCertPath": "/etc/ssl/ca-bundle.pem",
                    "clientCertPath": "/etc/ssl/client.crt",
                    "clientKeyPath": "/etc/ssl/client.key",
                },
            }
        )
        assert isinstance(config.ssl_context, HttpSslContextConfig)
        assert config.ssl_context.ca_cert_path == "/etc/ssl/ca-bundle.pem"
        assert config.ssl_context.client_cert_path == "/etc/ssl/client.crt"
        assert config.ssl_context.client_key_path == "/etc/ssl/client.key"

    def test_http_config_rejects_non_mapping_ssl_context(self):
        with pytest.raises(ValueError, match="`sslContext` must be a mapping"):
            HttpConfig.from_dict(
                {
                    "type": "http",
                    "url": "https://backend:5000",
                    "sslContext": "/etc/ssl/client.pem",
                }
            )

    def test_http_config_parses_lowercase_ssl_context_section(self):
        # The environment-variable loader lowercases keys, e.g. `sslcontext`.
        config = HttpConfig.from_dict(
            {
                "type": "http",
                "url": "https://backend:5000",
                "sslcontext": {
                    "cacertpath": "/etc/ssl/ca-bundle.pem",
                },
            }
        )
        assert isinstance(config.ssl_context, HttpSslContextConfig)
        assert config.ssl_context.ca_cert_path == "/etc/ssl/ca-bundle.pem"

    def test_http_config_ssl_context_defaults_to_none(self):
        config = HttpConfig.from_dict({"type": "http", "url": "http://backend:5000"})
        assert config.ssl_context is None

    def test_transport_uses_ca_bundle_as_verify(self, mock_http_session_class):
        mock_session_class, mock_client, mock_response = mock_http_session_class
        config = HttpConfig.from_dict(
            {
                "type": "http",
                "url": "https://backend:5000",
                "sslContext": {"caCertPath": "/etc/ssl/ca-bundle.pem"},
            }
        )
        transport = HttpTransport(config)
        assert transport.verify == "/etc/ssl/ca-bundle.pem"

        mock_event = MagicMock()
        with patch("openlineage.client.serde.Serde.to_json", return_value='{"mock": "event"}'):
            transport.emit(mock_event)

        mock_client.post.assert_called_once()
        assert mock_client.post.call_args.kwargs["verify"] == "/etc/ssl/ca-bundle.pem"

    def test_transport_passes_client_cert_and_key(self, mock_http_session_class):
        mock_session_class, mock_client, mock_response = mock_http_session_class
        config = HttpConfig.from_dict(
            {
                "type": "http",
                "url": "https://backend:5000",
                "sslContext": {
                    "clientCertPath": "/etc/ssl/client.crt",
                    "clientKeyPath": "/etc/ssl/client.key",
                },
            }
        )
        transport = HttpTransport(config)
        assert transport.cert == ("/etc/ssl/client.crt", "/etc/ssl/client.key")

        mock_event = MagicMock()
        with patch("openlineage.client.serde.Serde.to_json", return_value='{"mock": "event"}'):
            transport.emit(mock_event)

        mock_client.post.assert_called_once()
        assert mock_client.post.call_args.kwargs["cert"] == (
            "/etc/ssl/client.crt",
            "/etc/ssl/client.key",
        )

    def test_transport_refuses_redirect_with_client_cert(self, mock_http_session_class):
        mock_session_class, mock_client, mock_response = mock_http_session_class
        config = HttpConfig.from_dict(
            {
                "type": "http",
                "url": "https://backend:5000",
                "sslContext": {
                    "clientCertPath": "/etc/ssl/client.crt",
                    "clientKeyPath": "/etc/ssl/client.key",
                },
            }
        )
        transport = HttpTransport(config)

        redirect = MagicMock()
        redirect.is_redirect = True
        mock_client.post.return_value = redirect

        mock_event = MagicMock()
        with patch("openlineage.client.serde.Serde.to_json", return_value='{"mock": "event"}'):
            with pytest.raises(RuntimeError, match="Refusing to follow redirect"):
                transport.emit(mock_event)

        mock_client.post.assert_called_once()
        assert mock_client.post.call_args.kwargs["allow_redirects"] is False

    def test_transport_without_client_cert_keeps_default_redirect_behavior(self, mock_http_session_class):
        mock_session_class, mock_client, mock_response = mock_http_session_class
        config = HttpConfig(url="http://example.com")
        transport = HttpTransport(config)

        mock_event = MagicMock()
        with patch("openlineage.client.serde.Serde.to_json", return_value='{"mock": "event"}'):
            transport.emit(mock_event)

        mock_client.post.assert_called_once()
        assert "allow_redirects" not in mock_client.post.call_args.kwargs

    def test_transport_without_ssl_context_is_unchanged(self, mock_http_session_class):
        mock_session_class, mock_client, mock_response = mock_http_session_class
        config = HttpConfig(url="http://example.com")
        transport = HttpTransport(config)
        assert transport.verify is True
        assert transport.cert is None

        mock_event = MagicMock()
        with patch("openlineage.client.serde.Serde.to_json", return_value='{"mock": "event"}'):
            transport.emit(mock_event)

        mock_client.post.assert_called_once()
        assert mock_client.post.call_args.kwargs["verify"] is True
        assert "cert" not in mock_client.post.call_args.kwargs
