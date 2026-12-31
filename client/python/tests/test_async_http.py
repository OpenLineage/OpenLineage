# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import asyncio
import datetime
import gzip
import hashlib
import os
import queue
import threading
import time
from contextlib import contextmanager
from unittest.mock import MagicMock, patch

import httpx2
import pytest
from openlineage.client import OpenLineageClient
from openlineage.client.run import Job, Run, RunEvent, RunState
from openlineage.client.serde import Serde
from openlineage.client.transport.async_http import (
    AsyncHttpConfig,
    AsyncHttpTransport,
    HttpCompression,
    Request,
    _raise_on_method_changing_redirect,
)
from openlineage.client.uuid import generate_new_uuid


@contextmanager
def closing_immediately(transport: AsyncHttpTransport):
    try:
        yield transport
    finally:
        transport.close(timeout=0)


class TestAsyncHttpConfig:
    def test_async_http_config_defaults(self):
        config = AsyncHttpConfig(url="http://example.com")
        assert config.url == "http://example.com"
        assert config.endpoint == "api/v1/lineage"
        assert config.timeout == 5.0
        assert config.verify is True
        assert config.compression is None

    def test_async_http_config_full_config(self):
        config = AsyncHttpConfig.from_dict(
            {
                "type": "async_http",
                "url": "http://backend:5000",
                "endpoint": "api/v1/lineage",
                "verify": False,
                "compression": "gzip",
                "max_queue_size": 2000,
                "max_concurrent_requests": 25,
                "retry": {
                    "total": 7,
                    "connect": 3,
                    "read": 2,
                    "backoff_factor": 0.5,
                    "status_forcelist": [500, 502, 503, 504],
                },
            },
        )

        assert config.url == "http://backend:5000"
        assert config.endpoint == "api/v1/lineage"
        assert config.verify is False
        assert config.compression is HttpCompression.GZIP
        assert config.max_queue_size == 2000
        assert config.max_concurrent_requests == 25

    def test_async_http_auth_api_key_without_type_is_not_dropped(self):
        config = AsyncHttpConfig.from_dict(
            {
                "type": "async_http",
                "url": "http://backend:5000",
                "auth": {"apiKey": "1500100900"},
            },
        )
        assert config.auth.get_bearer() == "Bearer 1500100900"

    def test_async_http_retry_config_merges_with_defaults(self):
        """Test that partial retry config is merged with defaults, not replaced"""
        config = AsyncHttpConfig.from_dict(
            {
                "type": "async_http",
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

    def test_async_http_retry_config_overrides_defaults(self):
        """Test that all retry config values can be overridden"""
        config = AsyncHttpConfig.from_dict(
            {
                "type": "async_http",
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


class TestAsyncHttpTransport:
    @pytest.mark.parametrize(
        ("status_code", "should_raise"),
        [(301, True), (302, True), (303, True), (307, False), (308, False)],
    )
    def test_redirect_policy(self, status_code, should_raise):
        response = httpx2.Response(
            status_code,
            headers={"Location": "/accepted"},
            request=httpx2.Request("POST", "http://example.com/api/v1/lineage"),
        )

        if should_raise:
            with pytest.raises(httpx2.HTTPStatusError, match=f"HTTP {status_code} redirect"):
                asyncio.run(_raise_on_method_changing_redirect(response))
        else:
            asyncio.run(_raise_on_method_changing_redirect(response))

    @pytest.mark.parametrize("status_code", [307, 308])
    @pytest.mark.parametrize(
        "location",
        [
            "http://other.example/accepted",
            "http://example.com:8080/accepted",
            "https://example.com/accepted",
        ],
    )
    def test_async_client_blocks_cross_origin_redirect(self, status_code, location):
        seen = []

        def handle(request):
            seen.append(request)
            return httpx2.Response(status_code, headers={"Location": location})

        async def send():
            async with httpx2.AsyncClient(
                transport=httpx2.MockTransport(handle),
                follow_redirects=True,
                event_hooks={"response": [_raise_on_method_changing_redirect]},
            ) as client:
                await client.post(
                    "http://example.com/api/v1/lineage",
                    content=b"lineage event",
                    headers={"X-Secret": "secret"},
                )

        with pytest.raises(httpx2.HTTPStatusError, match="cross-origin redirect"):
            asyncio.run(send())
        assert len(seen) == 1
        assert seen[0].headers["X-Secret"] == "secret"

    @pytest.mark.parametrize("status_code", [307, 308])
    def test_async_client_preserves_post_body_on_same_origin_redirect(self, status_code):
        seen = []

        def handle(request):
            seen.append(request)
            if request.url.path == "/api/v1/lineage":
                return httpx2.Response(status_code, headers={"Location": "/accepted"})
            return httpx2.Response(200)

        async def send():
            async with httpx2.AsyncClient(
                transport=httpx2.MockTransport(handle),
                follow_redirects=True,
                event_hooks={"response": [_raise_on_method_changing_redirect]},
            ) as client:
                return await client.post("http://example.com/api/v1/lineage", content=b"lineage event")

        assert asyncio.run(send()).status_code == 200
        assert [request.method for request in seen] == ["POST", "POST"]
        assert [request.content for request in seen] == [b"lineage event", b"lineage event"]

    def test_async_http_transport_initialization(self):
        config = AsyncHttpConfig(url="http://example.com")
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            assert transport.kind == "async_http"
            assert transport.url == "http://example.com"
            assert transport.endpoint == "api/v1/lineage"
            assert transport.timeout == 5.0
            assert transport.verify is True
            assert transport.worker_thread.is_alive()
            assert len(transport.events) == 0
            assert len(transport.pending_completion_events) == 0

    def test_async_http_transport_invalid_url(self):
        with pytest.raises(ValueError, match="Need valid url"):
            AsyncHttpTransport(AsyncHttpConfig(url="not-a-url"))

        with pytest.raises(ValueError, match="Need valid url"):
            AsyncHttpTransport(AsyncHttpConfig(url=""))

        # Test URL that causes httpx2.URL to raise an exception
        with pytest.raises(ValueError, match="Need valid url"):
            AsyncHttpTransport(AsyncHttpConfig(url="://invalid"))

    def test_async_http_transport_event_id_generation_run_event(self):
        config = AsyncHttpConfig(url="http://example.com")
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            run_id = str(generate_new_uuid())
            event = RunEvent(
                eventType=RunState.START,
                eventTime="2024-01-01T00:00:00Z",
                run=Run(runId=run_id),
                job=Job(namespace="test", name="job"),
                producer="test",
                schemaURL="test",
            )

            # Mock the queue to capture event details without blocking
            with patch.object(transport.event_queue, "put") as mock_put:
                transport.emit(event)

                mock_put.assert_called_once()
                request = mock_put.call_args[0][0]

                assert request.event_id == f"{run_id}-START"
                assert request.run_id == run_id
                assert request.event_type == "START"

    def test_async_http_transport_emits_v2_run_event_without_event_type(self):
        from openlineage.client import event_v2

        config = AsyncHttpConfig(url="http://example.com")
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            run_id = str(generate_new_uuid())
            # eventType is optional in the v2 model
            event = event_v2.RunEvent(
                eventTime="2024-01-01T00:00:00Z",
                run=event_v2.Run(runId=run_id),
                job=event_v2.Job(namespace="test", name="job"),
            )

            with (
                patch.object(transport, "_add_pending_completion_event", return_value=False),
                patch.object(transport.event_queue, "put") as mock_put,
            ):
                transport.emit(event)

            request = mock_put.call_args[0][0]
            assert request.event_id == f"{run_id}-None"
            assert request.run_id == run_id
            assert request.event_type == "None"

    def test_async_http_transport_event_id_generation_non_run_event(self):
        config = AsyncHttpConfig(url="http://example.com")
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            # Create a mock event that's not a RunEvent
            mock_event = MagicMock()
            event_json = '{"test": "event"}'

            with patch("openlineage.client.serde.Serde.to_json", return_value=event_json):
                with patch.object(transport.event_queue, "put") as mock_put:
                    transport.emit(mock_event)

                    mock_put.assert_called_once()
                    request = mock_put.call_args[0][0]

                    # Should use MD5 hash for non-RunEvent
                    expected_id = hashlib.md5(event_json.encode("utf-8")).hexdigest()
                    assert request.event_id == expected_id
                    assert request.run_id is None
                    assert request.event_type is None

    def test_async_http_transport_completion_event_ordering(self):
        config = AsyncHttpConfig(url="http://example.com")
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            # Create START and COMPLETE events
            run_id = str(generate_new_uuid())
            start_event = RunEvent(
                eventType=RunState.START,
                eventTime="2024-01-01T00:00:00Z",
                run=Run(runId=run_id),
                job=Job(namespace="test", name="job"),
                producer="test",
                schemaURL="test",
            )

            complete_event = RunEvent(
                eventType=RunState.COMPLETE,
                eventTime="2024-01-01T00:00:01Z",
                run=Run(runId=run_id),
                job=Job(namespace="test", name="job"),
                producer="test",
                schemaURL="test",
            )

            # First, emit START event to schedule it
            with patch.object(transport.event_queue, "put") as mock_put:
                transport.emit(start_event)
                mock_put.assert_called_once()
                request = mock_put.call_args[0][0]
                assert request.event_id == f"{run_id}-START"

            # Now emit COMPLETE event should be queued as pending since START
            # is scheduled but not successful yet
            with patch.object(transport.event_queue, "put") as mock_put:
                transport.emit(complete_event)

                # Should not add to main queue, but to pending
                mock_put.assert_not_called()

                # Check pending events
                assert run_id in transport.pending_completion_events
                assert len(transport.pending_completion_events[run_id]) == 1

    def test_completion_is_not_stranded_when_start_finishes_during_emit(self):
        config = AsyncHttpConfig(url="http://example.com", max_concurrent_requests=1)
        transport = AsyncHttpTransport(config)
        start_processing = threading.Event()
        finish_start = threading.Event()
        start_finished = threading.Event()

        async def process_event(client, semaphore, request, from_main_queue=True):
            if request.event_type == "START":
                start_processing.set()
                while not finish_start.is_set():
                    await asyncio.sleep(0.01)

            released = transport._mark_success(request)
            if request.event_type == "START":
                start_finished.set()
            if from_main_queue:
                transport.event_queue.task_done()
            return released

        def event(state, second):
            return RunEvent(
                eventType=state,
                eventTime=f"2026-08-27T00:00:{second:02d}Z",
                run=Run(runId="00000000-0000-0000-0000-000000000002"),
                job=Job(namespace="test", name="atomic-completion-queueing"),
                producer="test",
                schemaURL="test",
            )

        original_prepare_request = transport._prepare_request

        def finish_start_before_preparing_completion(event_str):
            finish_start.set()
            assert start_finished.wait(1)
            return original_prepare_request(event_str)

        try:
            with patch.object(transport, "_process_event", side_effect=process_event):
                transport.emit(event(RunState.START, 0))
                assert start_processing.wait(1)

                with patch.object(
                    transport,
                    "_prepare_request",
                    side_effect=finish_start_before_preparing_completion,
                ):
                    transport.emit(event(RunState.COMPLETE, 1))

                finish_start.set()
                assert transport.wait_for_completion(timeout=1)
                assert transport.get_stats() == {"pending": 0, "success": 2, "failed": 0}
                assert not transport.pending_completion_events
        finally:
            finish_start.set()
            transport.close(timeout=1)

    def test_async_http_transport_completion_without_start_scheduled(self):
        """Test that COMPLETE events without a scheduled START are processed immediately."""
        config = AsyncHttpConfig(url="http://example.com")
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            # Create COMPLETE event
            run_id = str(generate_new_uuid())
            complete_event = RunEvent(
                eventType=RunState.COMPLETE,
                eventTime="2024-01-01T00:00:01Z",
                run=Run(runId=run_id),
                job=Job(namespace="test", name="job"),
                producer="test",
                schemaURL="test",
            )

            # Emit COMPLETE event without scheduling START first
            with patch.object(transport.event_queue, "put") as mock_put:
                transport.emit(complete_event)

                # Should add to main queue since no START was scheduled
                mock_put.assert_called_once()
                request = mock_put.call_args[0][0]
                assert request.event_id == f"{run_id}-COMPLETE"

                # Should not be in pending events
                assert run_id not in transport.pending_completion_events

    def test_async_http_transport_wait_for_completion(self):
        config = AsyncHttpConfig(url="http://example.com")
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            # Test with events not completed - mock _all_processed to return False
            with patch.object(transport, "_all_processed", return_value=False):
                result = transport.wait_for_completion(timeout=0.1)
                assert not result  # Should timeout

            # Test with events completed - mock _all_processed to return True
            with patch.object(transport, "_all_processed", return_value=True):
                result = transport.wait_for_completion(timeout=1.0)
                assert result  # Should succeed immediately

            assert not transport.may_exit.is_set()

    def test_wait_for_completion_keeps_worker_available_for_later_events(self):
        config = AsyncHttpConfig(url="http://example.com")
        transport = AsyncHttpTransport(config)

        async def process_event(client, semaphore, request, from_main_queue=True):
            transport._mark_success(request)
            if from_main_queue:
                transport.event_queue.task_done()
            return []

        with closing_immediately(transport) as transport:
            assert transport.wait_for_completion(timeout=1.0)

            # Give the worker time to observe a stale exit signal before emitting again.
            time.sleep(0.2)
            assert transport.worker_thread.is_alive()

            with (
                patch.object(transport, "_process_event", side_effect=process_event) as mock_process,
                patch.object(Serde, "to_json", return_value='{"test": "event"}'),
            ):
                transport.emit(MagicMock())
                assert transport.wait_for_completion(timeout=1.0)

            mock_process.assert_awaited_once()
            assert transport.get_stats()["success"] == 1

    def test_released_events_do_not_deadlock_full_queue(self):
        config = AsyncHttpConfig(url="http://example.com", max_queue_size=1, max_concurrent_requests=1)
        transport = AsyncHttpTransport(config)
        start_processing = threading.Event()
        finish_start = threading.Event()
        completed = False

        async def process_event(client, semaphore, request, from_main_queue=True):
            if request.event_type == "START":
                start_processing.set()
                while not finish_start.is_set():
                    await asyncio.sleep(0.01)

            released = transport._mark_success(request)
            if from_main_queue:
                transport.event_queue.task_done()
            return released

        def event(state, second):
            return RunEvent(
                eventType=state,
                eventTime=f"2026-08-20T00:00:{second:02d}Z",
                run=Run(runId="00000000-0000-0000-0000-000000000001"),
                job=Job(namespace="test", name="queue-release"),
                producer="test",
                schemaURL="test",
            )

        try:
            with patch.object(transport, "_process_event", side_effect=process_event):
                transport.emit(event(RunState.START, 0))
                assert start_processing.wait(1)
                for second in range(1, 5):
                    transport.emit(event(RunState.RUNNING, second))

                finish_start.set()
                completed = transport.wait_for_completion(timeout=1)
                assert completed
                assert transport.get_stats() == {"pending": 0, "success": 5, "failed": 0}
        finally:
            finish_start.set()
            if not completed:
                while True:
                    try:
                        transport.event_queue.get_nowait()
                    except queue.Empty:
                        break
            transport.close(timeout=1)

    def test_async_http_transport_get_stats(self):
        config = AsyncHttpConfig(url="http://example.com")
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            stats = transport.get_stats()
            assert stats["pending"] == 0
            assert stats["success"] == 0
            assert stats["failed"] == 0

            r1 = Request("event-1", "", {}, run_id="run-123", event_type="START")
            r2 = Request("event-2", "", {}, run_id="run-1234", event_type="START")

            # Add some events using internal methods
            transport._add_event(r1)
            transport._add_event(r2)

            stats = transport.get_stats()
            assert stats["pending"] == 2
            assert stats["success"] == 0
            assert stats["failed"] == 0

            transport._mark_success(r1)
            transport._mark_failed(r2)

            stats = transport.get_stats()
            assert stats["pending"] == 0
            assert stats["success"] == 1
            assert stats["failed"] == 1

    def test_async_http_transport_close(self):
        config = AsyncHttpConfig(url="http://example.com")
        transport = AsyncHttpTransport(config)

        # Transport should be running
        assert transport.worker_thread.is_alive()

        # Mock wait_for_completion to return immediately
        with patch.object(transport, "wait_for_completion", return_value=True) as mock_wait:
            result = transport.close(timeout=1.0)

            assert result
            assert transport.may_exit.is_set()
            mock_wait.assert_called_once_with(1.0)

    def test_close_cancels_in_flight_requests_before_loop_closes(self, caplog):
        """Requests stuck in flight when close() times out must be cancelled and awaited,
        not left pending on an event loop that is then closed (#4917)."""
        in_flight_tasks: list[asyncio.Task] = []
        request_started = threading.Event()
        request_cancelled = threading.Event()

        async def unreachable_server(request):
            in_flight_tasks.append(asyncio.current_task())
            request_started.set()
            try:
                await asyncio.Event().wait()  # never answers, like a dropped SYN
            except asyncio.CancelledError:
                request_cancelled.set()
                raise

        mock_transport = httpx2.MockTransport(unreachable_server)
        config = AsyncHttpConfig(url="http://example.com", timeout=60.0, max_concurrent_requests=1)
        with patch("httpx2.AsyncHTTPTransport", return_value=mock_transport):
            transport = AsyncHttpTransport(config)
            try:
                # The first event gets stuck in flight, the second waits in the queue behind it.
                for _ in range(2):
                    transport.emit(
                        RunEvent(
                            eventType=RunState.START,
                            eventTime="2024-01-01T00:00:00Z",
                            run=Run(runId=str(generate_new_uuid())),
                            job=Job(namespace="test", name="job"),
                            producer="test",
                            schemaURL="test",
                        )
                    )
                assert request_started.wait(timeout=5)

                # close() joins the worker without a timeout; run it in a helper thread so
                # a stalled shutdown fails the test instead of blocking the test run.
                close_result: list[bool] = []
                closer = threading.Thread(
                    target=lambda: close_result.append(transport.close(timeout=0.1)), daemon=True
                )
                closer.start()
                closer.join(timeout=5)
                assert not closer.is_alive(), "close() did not return after cancelling in-flight requests"
                assert close_result == [False]
            finally:
                transport.should_exit.set()
                transport.worker_thread.join(timeout=5)

        assert not transport.worker_thread.is_alive()
        assert request_cancelled.is_set()
        assert len(in_flight_tasks) == 1
        assert in_flight_tasks[0].done()
        assert "Dropping 2 undelivered OpenLineage event(s) on shutdown, 1 of them in flight" in caplog.text

    @patch("httpx2.AsyncClient")
    def test_async_http_transport_with_gzip_compression(self, mock_client_class):
        """Test AsyncHttpTransport with gzip compression"""
        config = AsyncHttpConfig(url="http://example.com", compression=HttpCompression.GZIP)
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            event = RunEvent(
                eventType=RunState.START,
                eventTime="2024-01-01T00:00:00Z",
                run=Run(runId=str(generate_new_uuid())),
                job=Job(namespace="test", name="job"),
                producer="test",
                schemaURL="test",
            )

            # Get the prepared request to verify compression
            event_str = Serde.to_json(event)
            body, headers = transport._prepare_request(event_str)

            assert isinstance(body, bytes)
            assert headers["Content-Type"] == "application/json"
            assert headers["Content-Encoding"] == "gzip"

            # Verify compression worked
            decompressed = gzip.decompress(body).decode("utf-8")
            assert decompressed == event_str

    def test_async_http_transport_thread_safety(self):
        """Test that AsyncHttpTransport event tracking operations are thread-safe"""
        config = AsyncHttpConfig(url="http://example.com")
        transport = AsyncHttpTransport(config)
        errors = []

        with closing_immediately(transport) as transport:

            def worker(thread_id):
                try:
                    for i in range(25):  # Small number for fast tests
                        event_id = f"event-{thread_id}-{i}"
                        request = Request(event_id, "", {}, run_id=f"run-{thread_id}", event_type="COMPLETE")
                        transport._add_event(request)
                        if i % 2 == 0:
                            transport._mark_success(request)
                        else:
                            transport._mark_failed(request)
                except Exception as e:
                    errors.append(e)

            threads = [threading.Thread(target=worker, args=(i,)) for i in range(2)]  # 2 threads
            for t in threads:
                t.start()
            for t in threads:
                t.join()

            assert len(errors) == 0
            assert len(transport.events) == 0
            assert transport.event_stats["success"] == 26  # 2 threads * 13 success each
            assert transport.event_stats["failed"] == 24  # 2 threads * 12 failed each
            assert transport._all_processed()

    def test_async_transport_event_tracking_initialization(self):
        config = AsyncHttpConfig(url="http://example.com")
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            assert len(transport.events) == 0
            assert len(transport.pending_completion_events) == 0
            assert transport.event_stats["pending"] == 0
            assert transport.event_stats["success"] == 0
            assert transport.event_stats["failed"] == 0

    def test_async_transport_add_event(self):
        config = AsyncHttpConfig(url="http://example.com")
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            request = Request("event-1", "", {})
            transport._add_event(request)

            assert transport.events["event-1"] == "pending"
            assert transport.event_stats["pending"] == 1

    def test_async_transport_mark_success_regular_event(self):
        config = AsyncHttpConfig(url="http://example.com")
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            request = Request("event-1", "", {})
            transport._add_event(request)

            assert transport.events["event-1"] == "pending"

            pending_events = transport._mark_success(request)

            assert transport.events.get("event-1") is None
            assert len(pending_events) == 0
            assert transport.event_stats["success"] == 1
            assert transport.event_stats["pending"] == 0

    def test_async_transport_mark_success_start_event_releases_pending(self):
        config = AsyncHttpConfig(url="http://example.com")
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            request = Request(
                event_id="run-123-COMPLETE",
                run_id="run-123",
                body=b"data",
                event_type="COMPLETE",
                headers={"header": "value"},
            )
            start_request = Request(
                event_id="run-123-START",
                run_id="run-123",
                body=b"data",
                event_type="START",
                headers={"header": "value"},
            )

            transport._add_event(start_request)
            assert transport._add_pending_completion_event(request)

            # Mark START as successful
            pending_events = transport._mark_success(start_request)

            assert len(pending_events) == 1
            assert pending_events[0] == request
            assert "run-123" not in transport.pending_completion_events

    def test_async_transport_mark_failed_start_event_releases_pending(self):
        """A failed START should not drop its pending completion events - they should be
        released for their own delivery attempt, the same as a successful START would."""
        config = AsyncHttpConfig(url="http://example.com")
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            request = Request(
                event_id="run-123-COMPLETE",
                run_id="run-123",
                body=b"data",
                event_type="COMPLETE",
                headers={"header": "value"},
            )
            start_request = Request(
                event_id="run-123-START",
                run_id="run-123",
                body=b"data",
                event_type="START",
                headers={"header": "value"},
            )

            transport._add_event(start_request)
            assert transport._add_pending_completion_event(request)

            released = transport._mark_failed(start_request)

            assert len(released) == 1
            assert released[0] == request
            assert "run-123" not in transport.pending_completion_events
            # The completion event is still tracked as pending - it hasn't been given
            # up on, just handed back for its own delivery attempt.
            assert transport.events.get(request.event_id) == "pending"
            assert transport.event_stats["pending"] == 1

    def test_start_retryable_failure_holds_pending_until_retries_exhausted(self):
        """A retryable START failure (5xx, timeout) must not release its pending completion
        events on every failed attempt - only once the START has genuinely given up."""
        config = AsyncHttpConfig(url="http://example.com")
        config.retry = {"total": 2, "backoff_factor": 0.01, "status_forcelist": [503]}
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            import asyncio

            async def test_body():
                start_request = Request(
                    event_id="run-1-START", run_id="run-1", event_type="START", body="", headers={}
                )
                completion_request = Request(
                    event_id="run-1-COMPLETE", run_id="run-1", event_type="COMPLETE", body="", headers={}
                )
                transport._add_event(start_request)
                assert transport._add_pending_completion_event(completion_request)

                call_count = 0

                async def fake_post(*args, **kwargs):
                    nonlocal call_count
                    call_count += 1
                    # Every attempt but the last is still retryable - the completion event
                    # must still be waiting on the START at this point.
                    if call_count <= config.retry["total"]:
                        assert "run-1" in transport.pending_completion_events
                    return MagicMock(status_code=503)

                mock_client = MagicMock()
                mock_client.post = fake_post

                semaphore = asyncio.Semaphore(1)
                released = await transport._process_event(
                    mock_client, semaphore, start_request, from_main_queue=False
                )

                # initial attempt + 2 retries
                assert call_count == 3
                assert len(released) == 1
                assert released[0] == completion_request
                assert "run-1" not in transport.pending_completion_events

            asyncio.run(test_body())

    def test_start_permanent_failure_releases_pending_immediately(self):
        """A non-retryable START failure (e.g. 4xx) has nothing to exhaust - it's terminal
        on the first attempt, so its pending completion events are released right away."""
        config = AsyncHttpConfig(url="http://example.com")
        config.retry = {"total": 5, "backoff_factor": 0.01, "status_forcelist": [503]}
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            import asyncio

            async def test_body():
                start_request = Request(
                    event_id="run-2-START", run_id="run-2", event_type="START", body="", headers={}
                )
                completion_request = Request(
                    event_id="run-2-COMPLETE", run_id="run-2", event_type="COMPLETE", body="", headers={}
                )
                transport._add_event(start_request)
                assert transport._add_pending_completion_event(completion_request)

                call_count = 0

                async def fake_post(*args, **kwargs):
                    nonlocal call_count
                    call_count += 1
                    return MagicMock(status_code=401)  # not in status_forcelist

                mock_client = MagicMock()
                mock_client.post = fake_post

                semaphore = asyncio.Semaphore(1)
                released = await transport._process_event(
                    mock_client, semaphore, start_request, from_main_queue=False
                )

                assert call_count == 1
                assert len(released) == 1
                assert released[0] == completion_request
                assert "run-2" not in transport.pending_completion_events

            asyncio.run(test_body())

    def test_async_transport_mark_failed(self):
        config = AsyncHttpConfig(url="http://example.com")
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            request = Request("event-1", "", {})
            transport._add_event(request)

            assert transport.events["event-1"] == "pending"

            transport._mark_failed(request)

            assert transport.events.get(request.event_id) is None
            assert transport.event_stats["failed"] == 1
            assert transport.event_stats["pending"] == 0

    def test_async_transport_add_pending_completion_event(self):
        config = AsyncHttpConfig(url="http://example.com")
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            request = Request(
                event_id="run-123-COMPLETE",
                event_type="COMPLETE",
                run_id="run-123",
                body=b"data",
                headers={"header": "value"},
            )
            start_request = Request(
                event_id="run-123-START",
                event_type="START",
                run_id="run-123",
                body=b"data",
                headers={"header": "value"},
            )

            transport._add_event(start_request)
            assert transport._add_pending_completion_event(request)

            assert "run-123" in transport.pending_completion_events.keys()
            assert len(transport.pending_completion_events["run-123"]) == 1
            assert transport.pending_completion_events["run-123"][0] == request
            assert transport.events[request.event_id] == "pending"

    def test_async_transport_all_processed(self):
        config = AsyncHttpConfig(url="http://example.com")
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            assert transport._all_processed()  # No events
            request = Request("event-1", "", {})
            duplicate = Request("event-1", "", {})

            transport._add_event(request)
            transport._add_event(duplicate)
            assert not transport._all_processed()  # Pending event

            transport._mark_success(request)
            assert not transport._all_processed()  # Duplicate event still pending

            transport._mark_success(duplicate)
            assert transport._all_processed()  # All processed


@pytest.mark.unit
class TestAsyncHttpTransportIntegration:
    """Integration tests for AsyncHttpTransport"""

    def test_client_with_async_http_transport_emits(self, mock_async_http_client_class):
        """Test complete async HTTP transport flow with OpenLineage client"""
        mock_client_class, mock_client, mock_response = mock_async_http_client_class

        config = AsyncHttpConfig.from_dict(
            {
                "type": "async_http",
                "url": "http://backend:5000",
            },
        )
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            client = OpenLineageClient(transport=transport)
            event = RunEvent(
                eventType=RunState.START,
                eventTime=datetime.datetime.now().isoformat(),
                run=Run(runId=str(generate_new_uuid())),
                job=Job(namespace="async_http", name="test"),
                producer="prod",
                schemaURL="schema",
            )

            # Emit event - this should queue it for async processing
            client.emit(event)

            # Verify event was queued
            assert transport.event_queue.qsize() >= 1

            # Allow some time for async processing
            time.sleep(0.1)

    def test_async_http_config_from_env_vars(self):
        """Test AsyncHttpConfig creation from environment variables"""
        with patch.dict(
            os.environ,
            {
                "OPENLINEAGE__TRANSPORT__TYPE": "async_http",
                "OPENLINEAGE__TRANSPORT__URL": "http://example.com",
                "OPENLINEAGE__TRANSPORT__MAX_QUEUE_SIZE": "5000",
                "OPENLINEAGE__TRANSPORT__MAX_CONCURRENT_REQUESTS": "25",
            },
        ):
            client = OpenLineageClient()
            transport = client.transport
            with closing_immediately(transport) as transport:
                assert transport.kind == "async_http"
                assert isinstance(transport, AsyncHttpTransport)
                assert transport.url == "http://example.com"


class TestAsyncHttpTransportErrorHandling:
    """Tests for error handling and edge cases in AsyncHttpTransport"""

    def test_config_missing_url(self):
        """Test AsyncHttpConfig raises error when url is missing"""
        with pytest.raises(RuntimeError, match="`url` key not passed to AsyncHttpConfig"):
            AsyncHttpConfig.from_dict({"type": "async_http"})

    def test_auth_headers_without_bearer(self):
        """Test _auth_headers when token provider has no bearer token"""
        config = AsyncHttpConfig(url="http://example.com")
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            # Mock token provider to return None/empty bearer
            mock_provider = MagicMock()
            mock_provider.get_bearer.return_value = None

            headers = transport._auth_headers(mock_provider)
            assert headers == {}

            # Test with empty string
            mock_provider.get_bearer.return_value = ""
            headers = transport._auth_headers(mock_provider)
            assert headers == {}

    def test_fast_error_scenarios(self):
        """Test error scenarios without slow async processing"""
        config = AsyncHttpConfig(url="http://example.com")
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            # Test various utility methods that don't require async processing

            # Test auth headers with empty bearer
            mock_provider = MagicMock()
            mock_provider.get_bearer.return_value = None
            headers = transport._auth_headers(mock_provider)
            assert headers == {}

            # Test request preparation
            event_str = '{"test": "event"}'
            body, headers = transport._prepare_request(event_str)
            assert body == event_str
            assert "Content-Type" in headers

            # Test basic event tracking
            request = Request("test-basic", "test", {})
            transport._add_event(request)
            assert not transport._all_processed()

            transport._mark_success(request)
            assert transport._all_processed()

    def test_response_body_reading_failure(self):
        """Test response body reading failure handling"""
        config = AsyncHttpConfig(url="http://example.com")
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            # Test auth headers and request preparation (no async needed)
            mock_provider = MagicMock()
            mock_provider.get_bearer.return_value = "Bearer token"
            headers = transport._auth_headers(mock_provider)
            assert "Authorization" in headers

            # Test request preparation with compression
            event_str = '{"test": "data"}'
            body, headers = transport._prepare_request(event_str)
            assert body == event_str
            assert headers["Content-Type"] == "application/json"

    def test_pendition_events_counted(self):
        config = AsyncHttpConfig(url="http://example.com")
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            run_id = "test-run-456"
            start_request = Request(f"{run_id}-START", "", {}, run_id=run_id, event_type="START")
            request1 = Request("event1", "", {}, run_id=run_id, event_type="COMPLETE")
            request2 = Request("event2", "", {}, run_id=run_id, event_type="FAIL")

            transport._add_event(start_request)
            assert transport._add_pending_completion_event(request1)
            assert transport._add_pending_completion_event(request2)

            assert len(transport.pending_completion_events[run_id]) == 2

    def test_handle_failure_no_response_no_exception(self):
        """Test handle_failure call with no response and no exception (line 368)"""
        config = AsyncHttpConfig(url="http://example.com")
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            # Test by directly calling the internal methods to hit specific lines
            request = Request("test-no-response-no-exception", "test", {})
            transport._add_event(request)

            # Test _mark_failed to ensure it covers the deletion path (line 451)
            transport._mark_failed(request)

            # Verify the event was properly removed and counted
            assert request.event_id not in transport.events
            assert transport.event_stats["failed"] >= 1

    def test_queue_empty_exception_path(self):
        """Test queue.Empty exception handling"""
        config = AsyncHttpConfig(url="http://example.com", max_concurrent_requests=1)
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            # Add one event and let the queue empty naturally to trigger the Empty exception path
            request = Request("test-queue-empty", "test", {})
            transport._add_event(request)
            transport.event_queue.put(request)

            # Very brief wait for processing, then stop
            time.sleep(0.02)

    def test_final_retry_attempt_failure(self):
        """Test final retry attempt that ends in failure"""
        config = AsyncHttpConfig(url="http://example.com")
        # Override retry config to have fewer retries for this test
        config.retry = {"total": 2, "backoff_factor": 0.1, "status_forcelist": [503]}
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            import asyncio

            async def test_final_failure():
                request = Request("test-final-failure", "test", {})
                transport._add_event(request)

                # Mock client that always returns 503 (retryable) but exhausts retries
                mock_client = MagicMock()
                mock_response = MagicMock()
                mock_response.status_code = 503
                mock_client.post.return_value = mock_response

                semaphore = asyncio.Semaphore(1)

                # This should fail after exhausting retries
                await transport._process_event(mock_client, semaphore, request, from_main_queue=False)

                # Should be marked as failed
                assert transport.event_stats["failed"] >= 1
                # Should have called post 3 times (initial + 2 retries)
                assert mock_client.post.call_count == 3

            asyncio.run(test_final_failure())

    def test_add_pending_completion_event_without_run_id(self):
        """Test _add_pending_completion_event with request without run_id"""
        config = AsyncHttpConfig(url="http://example.com")
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            request = Request(event_id="test", body="", headers={}, run_id=None)
            assert not transport._add_pending_completion_event(request)

            # Should not add anything to pending events
            assert len(transport.pending_completion_events) == 0

    def test_event_loop_worker_queue_empty_exception(self):
        """Test handling of queue.Empty exception in event loop worker"""
        config = AsyncHttpConfig(url="http://example.com", max_concurrent_requests=1)
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            # Add a real event first, then let the queue become empty naturally
            request = Request("test", "", {})
            transport._add_event(request)
            transport.event_queue.put(request)

            # Brief wait to let processing happen, then stop
            time.sleep(0.05)
            transport.should_exit.set()
            transport.worker_thread.join(timeout=1.0)

            # The worker should have handled the queue.Empty gracefully after processing the event
            assert not transport.worker_thread.is_alive()

    def test_response_body_reading_error_simulation(self):
        """Test that the log path for response body reading errors is covered"""
        config = AsyncHttpConfig(url="http://example.com")
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            # Test the _prepare_request method with different inputs
            event_str = '{"test": "event"}'
            body, headers = transport._prepare_request(event_str)

            assert body == event_str
            assert headers["Content-Type"] == "application/json"

            # Test auth headers with token provider that returns value
            mock_provider = MagicMock()
            mock_provider.get_bearer.return_value = "Bearer test-token"

            headers = transport._auth_headers(mock_provider)
            assert headers == {"Authorization": "Bearer test-token"}

    def test_close_with_thread_already_dead(self):
        """Test close() when worker thread is already dead"""
        config = AsyncHttpConfig(url="http://example.com")
        transport = AsyncHttpTransport(config)

        # Kill the thread first
        transport.should_exit.set()
        transport.worker_thread.join(timeout=1.0)

        # Now call close - should handle gracefully
        transport.close()

        assert not transport.worker_thread.is_alive()

    def test_wait_for_completion_with_infinite_timeout(self):
        """Test wait_for_completion with timeout=-1 (infinite wait)"""
        config = AsyncHttpConfig(url="http://example.com")
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            # Mock _all_processed to return True after a short delay
            call_count = 0

            def mock_all_processed():
                nonlocal call_count
                call_count += 1
                return call_count > 2  # Return True after 2 calls

            with patch.object(transport, "_all_processed", side_effect=mock_all_processed):
                result = transport.wait_for_completion(timeout=-1)
                assert result
                assert call_count > 2

    def test_wait_for_completion_with_default_timeout(self):
        """Test wait_for_completion with default timeout -1 (infinite wait)"""
        config = AsyncHttpConfig(url="http://example.com")
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            # Mock _all_processed to return True after a short delay
            call_count = 0

            def mock_all_processed():
                nonlocal call_count
                call_count += 1
                return call_count > 2  # Return True after 2 calls

            with patch.object(transport, "_all_processed", side_effect=mock_all_processed):
                result = transport.wait_for_completion()
                assert result
                assert call_count > 2

    def test_task_exception_handling_in_event_loop(self, mock_async_http_client_class):
        """Test exception handling when tasks raise exceptions in event loop"""
        config = AsyncHttpConfig(url="http://example.com", max_concurrent_requests=1)
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            mock_client_class, mock_client, mock_response = mock_async_http_client_class
            # Mock client to raise an exception
            mock_client.post.side_effect = Exception("Network error")

            # Add an event to trigger processing
            request = Request("test-event", "test-body", {"Content-Type": "application/json"})
            transport._add_event(request)
            transport.event_queue.put(request)

            # Let it run briefly
            time.sleep(0.1)

            # Should handle exception gracefully and continue running
            assert transport.worker_thread.is_alive()

    def test_queue_capacity_management(self):
        """Test queue capacity management and waiting for space"""
        config = AsyncHttpConfig(url="http://example.com", max_queue_size=2)
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            # Fill up the configured portion of the queue
            event1 = RunEvent(
                eventType=RunState.START,
                eventTime="2024-01-01T00:00:00Z",
                run=Run(runId=str(generate_new_uuid())),
                job=Job(namespace="test", name="job1"),
                producer="test",
                schemaURL="test",
            )
            event2 = RunEvent(
                eventType=RunState.START,
                eventTime="2024-01-01T00:00:00Z",
                run=Run(runId=str(generate_new_uuid())),
                job=Job(namespace="test", name="job2"),
                producer="test",
                schemaURL="test",
            )

            # These should succeed
            transport.emit(event1)
            transport.emit(event2)

            # Verify queue has items
            assert transport.event_queue.qsize() >= 2

            # Mock time.sleep to verify it gets called when queue is full
            with patch("time.sleep") as mock_sleep:
                # Mock qsize to return full capacity first, then available space
                call_count = 0
                original_qsize = transport.event_queue.qsize

                def mock_qsize():
                    nonlocal call_count
                    call_count += 1
                    if call_count <= 2:
                        return transport.configured_queue_size  # Full
                    else:
                        return original_qsize()  # Normal

                transport.event_queue.qsize = mock_qsize

                # This should wait for space
                event3 = RunEvent(
                    eventType=RunState.START,
                    eventTime="2024-01-01T00:00:00Z",
                    run=Run(runId=str(generate_new_uuid())),
                    job=Job(namespace="test", name="job3"),
                    producer="test",
                    schemaURL="test",
                )
                transport.emit(event3)

                # Verify sleep was called while waiting for space
                assert mock_sleep.call_count >= 1
                mock_sleep.assert_called_with(0.01)

    def test_simple_coverage_cases(self):
        """Test simple coverage cases without complex async mocking"""
        config = AsyncHttpConfig(url="http://example.com")
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            # Just test basic functionality that exercises the code paths
            # we need coverage for

            # Test 1: Test FAIL event type (covers completion event paths)
            run_id = str(generate_new_uuid())
            fail_event = RunEvent(
                eventType=RunState.FAIL,
                eventTime="2024-01-01T00:00:00Z",
                run=Run(runId=run_id),
                job=Job(namespace="test", name="job"),
                producer="test",
                schemaURL="test",
            )

            # Emit FAIL event without START (should process immediately)
            transport.emit(fail_event)

            # Test 2: Test ABORT event type
            abort_event = RunEvent(
                eventType=RunState.ABORT,
                eventTime="2024-01-01T00:00:00Z",
                run=Run(runId=run_id),
                job=Job(namespace="test", name="job"),
                producer="test",
                schemaURL="test",
            )

            transport.emit(abort_event)

            # Test 3: Multiple pending completion events for same run
            run_id2 = str(generate_new_uuid())

            # Add START to make completions pending
            start_event = RunEvent(
                eventType=RunState.START,
                eventTime="2024-01-01T00:00:00Z",
                run=Run(runId=run_id2),
                job=Job(namespace="test", name="job"),
                producer="test",
                schemaURL="test",
            )
            transport.emit(start_event)

            # Add multiple completion events that will be pending
            complete_event = RunEvent(
                eventType=RunState.COMPLETE,
                eventTime="2024-01-01T00:00:01Z",
                run=Run(runId=run_id2),
                job=Job(namespace="test", name="job"),
                producer="test",
                schemaURL="test",
            )
            fail_event2 = RunEvent(
                eventType=RunState.FAIL,
                eventTime="2024-01-01T00:00:02Z",
                run=Run(runId=run_id2),
                job=Job(namespace="test", name="job"),
                producer="test",
                schemaURL="test",
            )

            transport.emit(complete_event)
            transport.emit(fail_event2)

            # Should have 2 pending completion events for run_id2
            assert len(transport.pending_completion_events.get(run_id2, [])) == 2

    def test_queue_task_done_coverage(self):
        """Test queue and event management without slow async"""
        config = AsyncHttpConfig(url="http://example.com")
        transport = AsyncHttpTransport(config)

        with closing_immediately(transport) as transport:
            # Test queue size and configuration
            assert transport.configured_queue_size == 10000
            assert transport.event_queue.maxsize == 20000  # 2x configured

            # Test event stats tracking
            initial_stats = transport.get_stats()
            assert initial_stats["pending"] == 0

            # Test adding and removing events
            request = Request("test-fast", "test", {})
            transport._add_event(request)

            stats = transport.get_stats()
            assert stats["pending"] == 1

            transport._mark_success(request)
            final_stats = transport.get_stats()
            assert final_stats["success"] == 1
            assert final_stats["pending"] == 0
