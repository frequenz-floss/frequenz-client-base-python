# License: MIT
# Copyright © 2024 Frequenz Energy-as-a-Service GmbH

"""Tests for GrpcStreamBroadcaster class."""

import asyncio
import gc
import logging
import math
import re
import weakref
from collections.abc import AsyncIterator, Callable
from contextlib import AsyncExitStack
from datetime import timedelta
from unittest import mock

import grpc
import grpc.aio
import pytest
from frequenz.channels import Receiver, ReceiverStoppedError

from frequenz.client.base import retry, streaming
from frequenz.client.base.exception import ClientNotConnected
from frequenz.client.base.streaming import (
    StreamEvent,
    StreamFatalError,
    StreamRetrying,
    StreamStarted,
    _format_error,
    _MessageBuffer,
)


def _transformer(x: int) -> str:
    """Mock transformer."""
    return f"transformed_{x}"


@pytest.fixture
def receiver_ready_event() -> asyncio.Event:
    """Fixture for receiver ready event."""
    return asyncio.Event()


@pytest.fixture
def no_retry() -> mock.MagicMock:
    """Fixture for mocked, non-retrying retry strategy."""
    mock_retry = mock.MagicMock(spec=retry.Strategy)
    mock_retry.next_interval.return_value = None
    mock_retry.copy.return_value = mock_retry
    mock_retry.get_progress.return_value = "mock progress"
    return mock_retry


def make_error(
    code: grpc.StatusCode = grpc.StatusCode.UNAVAILABLE,
    details: str | None = "mock\ndetails",
    debug: str | None = "mock debug_error_string",
) -> grpc.aio.AioRpcError:
    """Mock error for testing."""
    return grpc.aio.AioRpcError(
        code=code,
        initial_metadata=grpc.aio.Metadata(),
        trailing_metadata=grpc.aio.Metadata(),
        details=details,
        debug_error_string=debug,
    )


@pytest.fixture
async def ok_helper(
    no_retry: mock.MagicMock,  # pylint: disable=redefined-outer-name
    receiver_ready_event: asyncio.Event,  # pylint: disable=redefined-outer-name
    retry_on_exhausted_stream: bool,
) -> AsyncIterator[streaming.GrpcStreamBroadcaster[int, str]]:
    """Fixture for GrpcStreamBroadcaster."""

    async def asynciter() -> AsyncIterator[int]:
        """Mock async iterator."""
        await receiver_ready_event.wait()
        for i in range(5):
            yield i
            await asyncio.sleep(0)  # Yield control to the event loop

    helper = streaming.GrpcStreamBroadcaster(
        stream_name="test_helper",
        stream_method=asynciter,
        transform=_transformer,
        retry_strategy=no_retry,
        retry_on_exhausted_stream=retry_on_exhausted_stream,
    )
    yield helper
    await helper.stop()


async def _split_message(
    receiver: Receiver[StreamEvent | str],
) -> tuple[list[str], list[StreamEvent]]:
    """Split the items received from the receiver into items and messages.

    Args:
        receiver: The receiver to process.

    Returns:
        A tuple containing a list of transformed items and a list of messages.
    """
    items: list[str] = []
    events: list[StreamEvent] = []
    async for item in receiver:
        match item:
            case StreamStarted() | StreamRetrying() | StreamFatalError():
                events.append(item)
            case str():
                items.append(item)
    return items, events


class _ErroringAsyncIter(AsyncIterator[int]):
    """Async iterator that raises an error after a certain number of successes."""

    def __init__(
        self, error: Exception, ready_event: asyncio.Event, *, num_successes: int = 0
    ):
        self._error = error
        self._ready_event = ready_event
        self._num_successes = num_successes
        self._current = -1

    async def __anext__(self) -> int:
        self._current += 1
        await self._ready_event.wait()
        if self._current >= self._num_successes:
            raise self._error
        return self._current


@pytest.mark.parametrize("retry_on_exhausted_stream", [True])
async def test_streaming_success_retry_on_exhausted(
    ok_helper: streaming.GrpcStreamBroadcaster[
        int, str
    ],  # pylint: disable=redefined-outer-name
    no_retry: mock.MagicMock,  # pylint: disable=redefined-outer-name
    receiver_ready_event: asyncio.Event,  # pylint: disable=redefined-outer-name
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Test streaming success."""
    caplog.set_level(logging.INFO)
    items: list[str] = []
    events: list[StreamEvent] = []
    async with asyncio.timeout(1):
        receiver = ok_helper.new_receiver()
        receiver_ready_event.set()
        items, events = await _split_message(receiver)

    no_retry.next_interval.assert_called_once_with()
    assert items == [
        "transformed_0",
        "transformed_1",
        "transformed_2",
        "transformed_3",
        "transformed_4",
    ]
    assert events == []

    assert caplog.record_tuples == [
        (
            "frequenz.client.base.streaming",
            logging.INFO,
            "test_helper: starting to stream",
        ),
        (
            "frequenz.client.base.streaming",
            logging.ERROR,
            "test_helper: connection ended, retry limit exceeded (mock progress), "
            "giving up. Stream exhausted.",
        ),
    ]


@pytest.mark.parametrize("retry_on_exhausted_stream", [False])
async def test_streaming_success(
    ok_helper: streaming.GrpcStreamBroadcaster[
        int, str
    ],  # pylint: disable=redefined-outer-name
    no_retry: mock.MagicMock,  # pylint: disable=redefined-outer-name
    receiver_ready_event: asyncio.Event,  # pylint: disable=redefined-outer-name
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Test streaming success."""
    caplog.set_level(logging.INFO)
    items: list[str] = []
    events: list[StreamEvent] = []

    async with asyncio.timeout(1):
        receiver = ok_helper.new_receiver()
        receiver_ready_event.set()
        items, events = await _split_message(receiver)

    no_retry.next_interval.assert_not_called()

    assert items == [
        "transformed_0",
        "transformed_1",
        "transformed_2",
        "transformed_3",
        "transformed_4",
    ]
    assert events == []
    assert caplog.record_tuples == [
        (
            "frequenz.client.base.streaming",
            logging.INFO,
            "test_helper: starting to stream",
        ),
        (
            "frequenz.client.base.streaming",
            logging.INFO,
            "test_helper: connection closed, stream exhausted",
        ),
    ]


@pytest.mark.parametrize("successes", [0, 1, 5])
async def test_streaming_error(  # pylint: disable=too-many-arguments
    successes: int,
    no_retry: mock.MagicMock,  # pylint: disable=redefined-outer-name
    receiver_ready_event: asyncio.Event,  # pylint: disable=redefined-outer-name
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Test streaming errors."""
    caplog.set_level(logging.INFO)

    error = make_error()

    helper = streaming.GrpcStreamBroadcaster(
        stream_name="test_helper",
        stream_method=lambda: _ErroringAsyncIter(
            error, receiver_ready_event, num_successes=successes
        ),
        transform=_transformer,
        retry_strategy=no_retry,
    )

    items: list[str] = []
    async with AsyncExitStack() as stack:
        stack.push_async_callback(helper.stop)

        receiver = helper.new_receiver()
        receiver_ready_event.set()
        items, _ = await _split_message(receiver)

    no_retry.next_interval.assert_called_once_with()
    assert items == [f"transformed_{i}" for i in range(successes)]
    assert caplog.record_tuples == [
        (
            "frequenz.client.base.streaming",
            logging.INFO,
            "test_helper: starting to stream",
        ),
        (
            "frequenz.client.base.streaming",
            logging.ERROR,
            "test_helper: connection ended, retry limit exceeded (mock progress), "
            "giving up. Error: code=UNAVAILABLE details='mock\\ndetails' "
            "debug_error_string='mock debug_error_string'.",
        ),
        (
            "frequenz.client.base.streaming",
            logging.INFO,
            "test_helper: stopping the stream",
        ),
    ]


@pytest.mark.parametrize(
    "error, expected",
    [
        pytest.param(
            make_error(
                grpc.StatusCode.DEADLINE_EXCEEDED,
                "Stream removed (Deadline Exceeded)",
                "DEADLINE_EXCEEDED:Stream removed (Deadline Exceeded)",
            ),
            "Error: code=DEADLINE_EXCEEDED details='Stream removed (Deadline Exceeded)'",
            id="redundant-debug",
        ),
        pytest.param(
            make_error(
                grpc.StatusCode.UNAVAILABLE,
                "failed to connect",
                "UNKNOWN:Error received from peer ipv4:10.0.0.1:443",
            ),
            "Error: code=UNAVAILABLE details='failed to connect' "
            "debug_error_string='UNKNOWN:Error received from peer ipv4:10.0.0.1:443'",
            id="informative-debug",
        ),
        pytest.param(
            make_error(grpc.StatusCode.INTERNAL, "first\nsecond\r\nthird", "a\rb\nc"),
            r"Error: code=INTERNAL details='first\nsecond\r\nthird' "
            r"debug_error_string='a\rb\nc'",
            id="multiline",
        ),
        pytest.param(
            make_error(grpc.StatusCode.UNAUTHENTICATED, None, None),
            "Error: code=UNAUTHENTICATED details=None",
            id="missing",
        ),
        pytest.param(
            make_error(grpc.StatusCode.UNAUTHENTICATED, "", ""),
            "Error: code=UNAUTHENTICATED details=''",
            id="empty",
        ),
    ],
)
def test_format_error(error: grpc.aio.AioRpcError, expected: str) -> None:
    """Test that errors are formatted on a single line."""
    formatted = _format_error(error)
    assert formatted == expected
    assert len(formatted.splitlines()) == 1


async def test_streaming_transform_error(  # pylint: disable=too-many-arguments
    no_retry: mock.MagicMock,  # pylint: disable=redefined-outer-name
    receiver_ready_event: asyncio.Event,  # pylint: disable=redefined-outer-name
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Test streaming transform errors."""
    caplog.set_level(logging.INFO)

    def transform_err(x: int) -> str:
        """Mock transform with err for odd values."""
        if x % 2 == 1:
            raise ValueError("No, you transform.")
        return f"transformed_{x}"

    async def asynciter() -> AsyncIterator[int]:
        """Mock async iterator."""
        await receiver_ready_event.wait()
        for i in range(5):
            yield i
            await asyncio.sleep(0)  # Yield control to the event loop

    rpc_mock = mock.MagicMock(
        name="ok_helper_method",
        side_effect=asynciter,
    )

    helper = streaming.GrpcStreamBroadcaster(
        stream_name="test_helper",
        stream_method=rpc_mock,
        transform=transform_err,
        retry_strategy=no_retry,
    )

    items: list[str] = []
    async with AsyncExitStack() as stack:
        stack.push_async_callback(helper.stop)

        receiver = helper.new_receiver()
        receiver_ready_event.set()
        items, _ = await _split_message(receiver)

    assert items == [
        "transformed_0",
        "transformed_2",
        "transformed_4",
    ]

    assert caplog.record_tuples == [
        (
            "frequenz.client.base.streaming",
            logging.INFO,
            "test_helper: starting to stream",
        ),
        # LogCaptureFixture can't capture tracebacks, so only the error message
        # is checked.
        (
            "frequenz.client.base.streaming",
            logging.ERROR,
            "test_helper: error transforming message: 1",
        ),
        (
            "frequenz.client.base.streaming",
            logging.ERROR,
            "test_helper: error transforming message: 3",
        ),
        (
            "frequenz.client.base.streaming",
            logging.INFO,
            "test_helper: connection closed, stream exhausted",
        ),
        (
            "frequenz.client.base.streaming",
            logging.INFO,
            "test_helper: stopping the stream",
        ),
    ]


@pytest.mark.parametrize("include_events", [True, False])
async def test_retry_next_interval_zero(  # pylint: disable=too-many-arguments
    receiver_ready_event: asyncio.Event,  # pylint: disable=redefined-outer-name
    caplog: pytest.LogCaptureFixture,
    include_events: bool,
) -> None:
    """Test retry logic when next_interval returns 0."""
    caplog.set_level(logging.WARNING)
    error = make_error()
    mock_retry = mock.MagicMock(spec=retry.Strategy)
    mock_retry.next_interval.side_effect = [0, None]
    mock_retry.copy.return_value = mock_retry
    mock_retry.get_progress.return_value = "mock progress"
    helper = streaming.GrpcStreamBroadcaster(
        stream_name="test_helper",
        stream_method=lambda: _ErroringAsyncIter(error, receiver_ready_event),
        transform=_transformer,
        retry_strategy=mock_retry,
    )

    items: list[str] = []
    events: list[StreamEvent] = []
    async with AsyncExitStack() as stack:
        stack.push_async_callback(helper.stop)

        receiver = helper.new_receiver(include_events=include_events)
        receiver_ready_event.set()
        items, events = await _split_message(receiver)

    assert not items
    assert bool(events) == include_events

    assert mock_retry.next_interval.mock_calls == [mock.call(), mock.call()]
    assert caplog.record_tuples == [
        (
            "frequenz.client.base.streaming",
            logging.WARNING,
            "test_helper: connection ended, retrying mock progress in 0.000 "
            "seconds. Error: code=UNAVAILABLE details='mock\\ndetails' "
            "debug_error_string='mock debug_error_string'.",
        ),
        (
            "frequenz.client.base.streaming",
            logging.ERROR,
            "test_helper: connection ended, retry limit exceeded (mock progress), "
            "giving up. Error: code=UNAVAILABLE details='mock\\ndetails' "
            "debug_error_string='mock debug_error_string'.",
        ),
    ]


@pytest.mark.parametrize("include_events", [True, False])
async def test_messages_on_retry(
    receiver_ready_event: asyncio.Event,  # pylint: disable=redefined-outer-name
    include_events: bool,
) -> None:
    """Test that messages are sent on retry."""
    # We need to use a specific instance for all the test here because 2 errors created
    # with the same arguments don't compare equal (grpc.aio.AioRpcError doesn't seem to
    # provide a __eq__ method).
    error = make_error()

    attempts = mock.Mock(
        side_effect=[
            _ErroringAsyncIter(error, receiver_ready_event, num_successes=count)
            for count in (0, 2, 2, 0, 0)
        ]
    )
    helper = streaming.GrpcStreamBroadcaster(
        stream_name="test_helper",
        stream_method=attempts,
        transform=_transformer,
        retry_strategy=retry.LinearBackoff(limit=2, interval=0.0, jitter=0.0),
        retry_on_exhausted_stream=True,
    )

    items: list[str] = []
    events: list[StreamEvent] = []
    async with AsyncExitStack() as stack:
        stack.push_async_callback(helper.stop)

        receiver = helper.new_receiver(include_events=include_events)
        receiver_ready_event.set()
        async with asyncio.timeout(1):
            items, events = await _split_message(receiver)

    assert attempts.call_count == 5
    assert items == ["transformed_0", "transformed_1"] * 2
    if include_events:
        assert events == [
            StreamStarted(),
            StreamRetrying(timedelta(seconds=0.0), error),
            StreamStarted(),
            StreamRetrying(timedelta(seconds=0.0), error),
            StreamStarted(),
            StreamRetrying(timedelta(seconds=0.0), error),
            StreamStarted(),
            StreamRetrying(timedelta(seconds=0.0), error),
            StreamStarted(),
            StreamFatalError(error),
        ]
    else:
        assert events == []


@pytest.mark.parametrize("num_messages", [0, 3])
async def test_reset_on_first_message(num_messages: int) -> None:
    """Reset only on an attempt's first message, before transforming it."""
    go = asyncio.Event()
    strategy = mock.Mock(spec=retry.Strategy)
    strategy.copy.return_value = strategy
    strategy.next_interval.return_value = None
    transform = mock.Mock(side_effect=ValueError("Invalid message"))
    calls = mock.Mock()
    calls.attach_mock(strategy.reset, "reset")
    calls.attach_mock(transform, "transform")
    calls.attach_mock(strategy.next_interval, "next_interval")
    helper = streaming.GrpcStreamBroadcaster(
        stream_name="test_helper",
        stream_method=_burst(go, num_messages),
        transform=transform,
        retry_strategy=strategy,
        retry_on_exhausted_stream=True,
    )
    receiver = helper.new_receiver()
    go.set()
    try:
        await _finished(helper)
    finally:
        await helper.stop()

    expected = [mock.call.reset()] if num_messages else []
    expected.extend(mock.call.transform(i) for i in range(num_messages))
    expected.append(mock.call.next_interval())
    assert calls.mock_calls == expected
    assert await _drain(receiver) == []


def _burst(
    go: asyncio.Event, num_data: int, error: Exception | None = None
) -> Callable[[], AsyncIterator[int]]:
    """Return a stream that yields a burst without suspending, then ends."""

    async def stream() -> AsyncIterator[int]:
        await go.wait()
        for i in range(num_data):
            yield i
        if error is not None:
            raise error

    return stream


async def _finished(helper: streaming.GrpcStreamBroadcaster[int, str]) -> None:
    """Wait for the broadcaster to finish without reading from any receiver."""
    async with asyncio.timeout(1):
        while helper.is_running:
            await asyncio.sleep(0)


async def test_stop_before_first_receiver() -> None:
    """Don't start the stream if it was already stopped."""
    factory = mock.Mock()
    helper: streaming.GrpcStreamBroadcaster[int, str] = streaming.GrpcStreamBroadcaster(
        "test", factory, _transformer
    )
    await helper.stop()
    await helper.stop()

    assert not helper.is_running
    async with asyncio.timeout(1):
        for include_events in (True, False):
            with pytest.raises(ReceiverStoppedError):
                await helper.new_receiver(include_events=include_events).receive()
    assert not helper.is_running
    factory.assert_not_called()


async def test_closed_grpc_channel_stops_receivers() -> None:
    """Drain both receivers after closing an active gRPC channel."""

    async def stream(
        _request: bytes, _context: "grpc.aio.ServicerContext[bytes, bytes]"
    ) -> AsyncIterator[bytes]:
        yield b"first"
        await asyncio.Event().wait()

    server = grpc.aio.server()
    server.add_generic_rpc_handlers(
        [
            grpc.method_handlers_generic_handler(
                "test.Test", {"Stream": grpc.unary_stream_rpc_method_handler(stream)}
            )
        ]
    )
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    try:
        async with grpc.aio.insecure_channel(f"127.0.0.1:{port}") as channel:
            method = channel.unary_stream(
                "/test.Test/Stream",
                request_serializer=bytes,
                response_deserializer=bytes,
            )
            helper = streaming.GrpcStreamBroadcaster(
                "test", lambda: method(b""), bytes.decode
            )
            probe = helper.new_receiver()
            plain = helper.new_receiver()
            mixed = helper.new_receiver(include_events=True)
            try:
                async with asyncio.timeout(2):
                    assert await probe.receive() == "first"
                    await channel.close(grace=None)
                    assert await plain.receive() == "first"
                    assert await mixed.receive() == StreamStarted()
                    assert await mixed.receive() == "first"
                    for receiver in (plain, mixed):
                        with pytest.raises(ReceiverStoppedError):
                            await receiver.receive()
                await _finished(helper)
                # pylint: disable-next=protected-access
                assert helper._task is not None and helper._task.cancelled()
            finally:
                await helper.stop()
    finally:
        await server.stop(None)


async def test_unexpected_error_stops_receivers(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Log an unexpected retry failure and drain without a fatal event."""
    go = asyncio.Event()
    rpc_error = make_error()
    unexpected = RuntimeError("stub is unavailable")
    attempts = mock.Mock(side_effect=[_burst(go, 1, rpc_error)(), unexpected])
    helper: streaming.GrpcStreamBroadcaster[int, str] = streaming.GrpcStreamBroadcaster(
        "test", attempts, _transformer, retry.LinearBackoff(interval=0, jitter=0)
    )
    plain = helper.new_receiver()
    mixed = helper.new_receiver(include_events=True)
    go.set()
    try:
        assert await _drain(mixed) == [
            StreamStarted(),
            _transformer(0),
            StreamRetrying(timedelta(0), rpc_error),
        ]
        async with asyncio.timeout(1):
            assert [item async for item in plain] == [_transformer(0)]
        await _finished(helper)
        assert attempts.call_count == 2
        assert any(
            record.exc_info and record.exc_info[1] is unexpected
            for record in caplog.records
        )
    finally:
        await helper.stop()
        await helper.stop()


async def test_receivers_stop_if_client_is_not_connected() -> None:
    """Stop the receivers created before the client is connected, and later ones."""
    not_connected = ClientNotConnected(server_url="grpc://test", operation="stub")
    helper: streaming.GrpcStreamBroadcaster[int, str] = streaming.GrpcStreamBroadcaster(
        "test", mock.Mock(side_effect=not_connected), _transformer
    )
    plain = helper.new_receiver()
    mixed = helper.new_receiver(include_events=True)

    assert await _drain(plain) == []
    assert await _drain(mixed) == []
    assert not helper.is_running
    assert await _drain(helper.new_receiver()) == []
    assert await _drain(helper.new_receiver(include_events=True)) == []


async def test_stop_before_stream_starts() -> None:
    """Close both receiver kinds if cancellation prevents the task from starting."""
    factory = mock.Mock()
    helper: streaming.GrpcStreamBroadcaster[int, str] = streaming.GrpcStreamBroadcaster(
        "test", factory, _transformer
    )
    plain = helper.new_receiver()
    mixed = helper.new_receiver(include_events=True)
    await helper.stop()
    await helper.stop()
    factory.assert_not_called()
    async with asyncio.timeout(1):
        for receiver in (plain, mixed):
            with pytest.raises(ReceiverStoppedError):
                await receiver.receive()


async def test_cancelled_stop_closes_receivers() -> None:
    """Close the receivers even if the caller of `stop()` is cancelled."""
    helper: streaming.GrpcStreamBroadcaster[int, str] = streaming.GrpcStreamBroadcaster(
        "test", mock.Mock(), _transformer
    )
    receivers = [helper.new_receiver(), helper.new_receiver(include_events=True)]
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0):
            await helper.stop()

    assert not helper.is_running
    receivers += [helper.new_receiver(), helper.new_receiver(include_events=True)]
    async with asyncio.timeout(1):
        for receiver in receivers:
            with pytest.raises(ReceiverStoppedError):
                await receiver.receive()


async def _drain(rx: Receiver[StreamEvent | str]) -> list[StreamEvent | str]:
    """Read all messages until the receiver stops."""
    async with asyncio.timeout(1):
        return [msg async for msg in rx]


async def test_terminal_error_after_queued_data() -> None:
    """A fatal error follows all the data sent before it."""
    error = make_error()
    go = asyncio.Event()
    helper = streaming.GrpcStreamBroadcaster(
        stream_name="test",
        stream_method=_burst(go, 4, error),
        transform=_transformer,
        retry_strategy=retry.LinearBackoff(limit=0),
    )
    rx = helper.new_receiver(include_events=True)
    go.set()
    await _finished(helper)

    assert await _drain(rx) == [
        StreamStarted(),
        *map(_transformer, range(4)),
        StreamFatalError(error),
    ]


async def test_order_across_retries() -> None:
    """Data and events are received in send order across retries."""
    error = make_error()
    go = asyncio.Event()
    strategy = mock.Mock(spec=retry.Strategy)
    strategy.copy.return_value = strategy
    strategy.next_interval.side_effect = [0, None]
    helper = streaming.GrpcStreamBroadcaster(
        stream_name="test",
        stream_method=_burst(go, 2, error),
        transform=_transformer,
        retry_strategy=strategy,
    )
    rx = helper.new_receiver(include_events=True)
    go.set()
    await _finished(helper)

    assert await _drain(rx) == [
        StreamStarted(),
        _transformer(0),
        _transformer(1),
        StreamRetrying(timedelta(0), error),
        StreamStarted(),
        _transformer(0),
        _transformer(1),
        StreamFatalError(error),
    ]


async def test_data_overflow_keeps_events(caplog: pytest.LogCaptureFixture) -> None:
    """Data over the limit drops only data and logs each overflow episode once."""
    caplog.set_level(logging.INFO, logger="frequenz.client.base.streaming")
    error = make_error()
    first_sent = asyncio.Event()
    send_second = asyncio.Event()

    async def stream() -> AsyncIterator[int]:
        for i in range(8):
            yield i
        first_sent.set()
        await send_second.wait()
        for i in range(8, 12):
            yield i
        raise error

    helper = streaming.GrpcStreamBroadcaster(
        stream_name="test",
        stream_method=stream,
        transform=_transformer,
        retry_strategy=retry.LinearBackoff(limit=0),
    )
    rx = helper.new_receiver(
        include_events=True, maxsize=3, overflow_recovery_period=timedelta(0)
    )
    quiet = helper.new_receiver(include_events=True, maxsize=3, warn_on_overflow=False)
    data = helper.new_receiver(maxsize=3, warn_on_overflow=False)
    prefix = re.escape(f"Stream receiver [{rx}] ")
    warning = (
        logging.WARNING,
        prefix + re.escape("is full. Oldest data messages are being dropped."),
    )

    def report(dropped: int, *, recovered: bool) -> tuple[int, str]:
        action = "recovered after dropping" if recovered else "dropped"
        return (
            logging.INFO,
            prefix + f"{action} {dropped} data messages over \\d+\\.\\d seconds\\. "
            r"The last one was dropped \d+\.\d seconds ago\.",
        )

    def assert_overflow_logs(*expected: tuple[int, str]) -> None:
        logs = _overflow_logs(caplog)
        assert len(logs) == len(expected), logs
        for (level, message), (expected_level, pattern) in zip(logs, expected):
            assert level == expected_level
            assert re.fullmatch(pattern, message), message

    async with AsyncExitStack() as stack, asyncio.timeout(1):
        stack.push_async_callback(helper.stop)
        await first_sent.wait()
        assert_overflow_logs(warning)
        for receiver in (rx, quiet):
            assert await receiver.receive() == StreamStarted()
            assert [await receiver.receive() for _ in range(3)] == list(
                map(_transformer, range(5, 8))
            )
        assert [await data.receive() for _ in range(3)] == list(
            map(_transformer, range(5, 8))
        )
        # Emptying the buffer is not a recovery, only time without drops is.
        assert_overflow_logs(warning)
        send_second.set()
        await _finished(helper)
        # The first message of the second burst is queued without a drop after the
        # (zero) recovery period, and the last one starts a new overflow, which is
        # reported when the stream ends.
        assert_overflow_logs(
            warning,
            report(5, recovered=True),
            warning,
            report(1, recovered=False),
        )

    expected = [*map(_transformer, range(9, 12)), StreamFatalError(error)]
    assert await _drain(rx) == expected
    assert await _drain(quiet) == expected
    assert await _drain(data) == list(map(_transformer, range(9, 12)))


def test_overflow_recovery_period(caplog: pytest.LogCaptureFixture) -> None:
    """Recovery is logged only after the period passes without drops."""
    caplog.set_level(logging.INFO, logger="frequenz.client.base.streaming")
    buffer = _MessageBuffer[int](
        label="rx",
        kind="data messages",
        maxsize=1,
        warn_on_overflow=True,
        recovery_period=300.0,
    )

    with mock.patch.object(streaming, "time") as fake_time:

        def send_at(now: float, count: int = 1) -> None:
            fake_time.monotonic.return_value = now
            for i in range(count):
                buffer.append(i, i)

        send_at(10.0, 3)  # The first one fits, two are dropped.
        buffer.pop()
        send_at(309.0)  # No drop, but too early to recover.
        send_at(320.0)  # Dropped, same overflow episode.
        buffer.pop()
        send_at(619.0)  # No drop, still too early.
        buffer.pop()
        send_at(700.5)  # No drop, 380.5 seconds after the last drop.
        buffer.pop()
        send_at(800.0)  # Already reported.
        buffer.report_drops()  # Nothing left to report.

    assert caplog.record_tuples == [
        (
            "frequenz.client.base.streaming",
            logging.WARNING,
            "Stream receiver [rx] is full. Oldest data messages are being dropped.",
        ),
        (
            "frequenz.client.base.streaming",
            logging.INFO,
            "Stream receiver [rx] recovered after dropping 3 data messages over "
            "310.0 seconds. The last one was dropped 380.5 seconds ago.",
        ),
    ]


async def test_event_overflow_keeps_data(caplog: pytest.LogCaptureFixture) -> None:
    """Events over the limit drop only events and log one overflow episode."""
    caplog.set_level(logging.INFO, logger="frequenz.client.base.streaming")
    error = make_error()
    go = asyncio.Event()
    strategy = mock.Mock(spec=retry.Strategy)
    strategy.copy.return_value = strategy
    strategy.next_interval.side_effect = [0, 0, None]
    helper = streaming.GrpcStreamBroadcaster(
        stream_name="test",
        stream_method=_burst(go, 1, error),
        transform=_transformer,
        retry_strategy=strategy,
    )
    rx = helper.new_receiver(include_events=True, maxsize=3)
    go.set()
    await _finished(helper)

    # Only the last three events are kept.
    assert await _drain(rx) == [
        _transformer(0),
        _transformer(0),
        StreamRetrying(timedelta(0), error),
        StreamStarted(),
        _transformer(0),
        StreamFatalError(error),
    ]
    logs = _overflow_logs(caplog)
    assert [level for level, _ in logs] == [logging.WARNING, logging.INFO]
    label = f"Stream receiver [{rx}] "
    assert logs[0][1] == label + "is full. Oldest events are being dropped."
    assert re.fullmatch(
        re.escape(label)
        + r"dropped 3 events over \d+\.\d seconds\. The last one was dropped "
        r"\d+\.\d seconds ago\.",
        logs[1][1],
    )


async def test_independent_receivers() -> None:
    """A slow receiver drops only its own messages without changing their order."""
    error = make_error()
    step = asyncio.Event()

    async def stream() -> AsyncIterator[int]:
        for i in range(4):
            await step.wait()
            step.clear()
            yield i
        await step.wait()
        raise error

    helper = streaming.GrpcStreamBroadcaster(
        stream_name="test",
        stream_method=stream,
        transform=_transformer,
        retry_strategy=retry.LinearBackoff(limit=0),
    )
    fast = helper.new_receiver(include_events=True, maxsize=2)
    slow = helper.new_receiver(include_events=True, maxsize=2)

    async with AsyncExitStack() as stack, asyncio.timeout(1):
        stack.push_async_callback(helper.stop)
        assert await fast.receive() == StreamStarted()
        for i in range(4):
            step.set()
            assert await fast.receive() == _transformer(i)
        step.set()
        assert await _drain(fast) == [StreamFatalError(error)]

    assert await _drain(slow) == [
        StreamStarted(),
        _transformer(2),
        _transformer(3),
        StreamFatalError(error),
    ]


async def test_late_receiver() -> None:
    """Late receivers get only messages sent after their creation."""
    first_sent = asyncio.Event()
    send_second = asyncio.Event()

    async def stream() -> AsyncIterator[int]:
        yield 0
        first_sent.set()
        await send_second.wait()
        yield 1

    helper = streaming.GrpcStreamBroadcaster(
        stream_name="test", stream_method=stream, transform=_transformer
    )
    early = helper.new_receiver(include_events=True)

    async with AsyncExitStack() as stack, asyncio.timeout(1):
        stack.push_async_callback(helper.stop)
        await first_sent.wait()
        late = helper.new_receiver(include_events=True)
        send_second.set()
        await _finished(helper)

    assert await _drain(early) == [StreamStarted(), _transformer(0), _transformer(1)]
    assert await _drain(late) == [_transformer(1)]


@pytest.mark.parametrize("include_events", [True, False])
def test_stream_starts_with_first_receiver(include_events: bool) -> None:
    """Start the stream once, with the first receiver, which gets everything."""
    go = asyncio.Event()
    go.set()
    attempts = mock.Mock(side_effect=_burst(go, 1))
    # This also checks that no running event loop is needed
    helper: streaming.GrpcStreamBroadcaster[int, str] = streaming.GrpcStreamBroadcaster(
        stream_name="test", stream_method=attempts, transform=_transformer
    )
    events: list[StreamEvent | str] = [StreamStarted()] if include_events else []

    async def check() -> None:
        await asyncio.sleep(0)
        attempts.assert_not_called()
        assert helper.is_running

        first = helper.new_receiver(include_events=include_events)
        second = helper.new_receiver(include_events=include_events)
        assert await _drain(first) == events + [_transformer(0)]
        assert await _drain(second) == events + [_transformer(0)]
        await _finished(helper)
        attempts.assert_called_once_with()

    asyncio.run(check())


@pytest.mark.parametrize("include_events", [True, False])
def test_first_receiver_needs_running_loop(
    include_events: bool, recwarn: pytest.WarningsRecorder
) -> None:
    """A first receiver without a running loop fails without side effects."""
    go = asyncio.Event()
    go.set()
    helper = streaming.GrpcStreamBroadcaster(
        stream_name="test", stream_method=_burst(go, 1), transform=_transformer
    )
    recwarn.clear()

    # pylint: disable=protected-access
    with mock.patch.object(helper._data_channel, "new_receiver") as new_data_receiver:
        # Keeping the exception also keeps alive any receiver created by the call
        with pytest.raises(RuntimeError, match="no running event loop") as exc_info:
            helper.new_receiver(include_events=include_events)
        new_data_receiver.assert_not_called()
    assert not helper._mixed_receivers
    del exc_info
    gc.collect()
    assert not recwarn.list
    assert helper.is_running

    async def check() -> None:
        events: list[StreamEvent | str] = [StreamStarted()] if include_events else []
        receiver = helper.new_receiver(include_events=include_events)
        assert await _drain(receiver) == events + [_transformer(0)]

    asyncio.run(check())

    # The loop is only needed to start the stream
    helper.new_receiver(include_events=include_events)


async def test_new_receivers_after_stream_ended() -> None:
    """Receivers created after the stream ends stop immediately."""
    go = asyncio.Event()
    helper = streaming.GrpcStreamBroadcaster(
        stream_name="test", stream_method=_burst(go, 1), transform=_transformer
    )
    helper.new_receiver()
    go.set()
    await _finished(helper)

    assert await _drain(helper.new_receiver(include_events=True)) == []
    assert await _drain(helper.new_receiver()) == []


async def test_stop_keeps_queued_messages() -> None:
    """Stopping the stream wakes pending readers and preserves queued messages."""
    never = asyncio.Event()

    async def stream() -> AsyncIterator[int]:
        yield 0
        yield 1
        await never.wait()

    helper = streaming.GrpcStreamBroadcaster(
        stream_name="test", stream_method=stream, transform=_transformer
    )
    rx = helper.new_receiver(include_events=True)
    waiting_rx = helper.new_receiver(include_events=True)
    expected = [StreamStarted(), _transformer(0), _transformer(1)]

    async with AsyncExitStack() as stack, asyncio.timeout(1):
        stack.push_async_callback(helper.stop)
        assert [await waiting_rx.receive() for _ in expected] == expected
        waiter = asyncio.create_task(_drain(waiting_rx))
        await asyncio.sleep(0)
        await helper.stop()
        assert await waiter == []

    assert await _drain(rx) == expected
    with pytest.raises(ReceiverStoppedError):
        await rx.receive()


async def test_cancelled_receive_loses_nothing() -> None:
    """Cancelling a pending receive doesn't lose or reorder messages."""
    go = asyncio.Event()
    helper = streaming.GrpcStreamBroadcaster(
        stream_name="test", stream_method=_burst(go, 2), transform=_transformer
    )
    rx = helper.new_receiver(include_events=True)
    async with AsyncExitStack() as stack, asyncio.timeout(1):
        stack.push_async_callback(helper.stop)
        assert await rx.receive() == StreamStarted()
        pending = asyncio.create_task(rx.receive())
        await asyncio.sleep(0)
        pending.cancel()
        with pytest.raises(asyncio.CancelledError):
            await pending
        go.set()
        await _finished(helper)

    assert await _drain(rx) == [_transformer(0), _transformer(1)]


async def test_close_receiver() -> None:
    """Closing a receiver wakes its reader and discards queued messages."""
    go = asyncio.Event()
    helper = streaming.GrpcStreamBroadcaster(
        stream_name="test", stream_method=_burst(go, 2), transform=_transformer
    )
    rx = helper.new_receiver(include_events=True)
    queued = helper.new_receiver(include_events=True)
    other = helper.new_receiver(include_events=True)
    async with AsyncExitStack() as stack, asyncio.timeout(1):
        stack.push_async_callback(helper.stop)
        assert await rx.receive() == StreamStarted()
        queued.close()
        pending = asyncio.create_task(rx.receive())
        await asyncio.sleep(0)
        rx.close()
        with pytest.raises(ReceiverStoppedError):
            await pending
        go.set()
        await _finished(helper)

    assert await _drain(rx) == []
    assert await _drain(queued) == []
    assert await _drain(other) == [StreamStarted(), _transformer(0), _transformer(1)]


def _overflow_logs(caplog: pytest.LogCaptureFixture) -> list[tuple[int, str]]:
    """Return the level and text of the overflow logs of mixed receivers."""
    return [
        (record.levelno, record.getMessage())
        for record in caplog.records
        if record.getMessage().startswith("Stream receiver [")
    ]


@pytest.mark.parametrize("include_events", [True, False])
@pytest.mark.parametrize("maxsize", [0, -1])
async def test_new_receiver_rejects_invalid_maxsize(
    maxsize: int, include_events: bool
) -> None:
    """A buffer must hold at least one message, and a rejected call starts nothing."""
    stream_method = mock.Mock()
    helper: streaming.GrpcStreamBroadcaster[int, str] = streaming.GrpcStreamBroadcaster(
        stream_name="test", stream_method=stream_method, transform=_transformer
    )
    with pytest.raises(ValueError, match="maxsize must be at least 1"):
        helper.new_receiver(maxsize=maxsize, include_events=include_events)
    await asyncio.sleep(0)
    stream_method.assert_not_called()


async def test_close_reports_drops_at_once(caplog: pytest.LogCaptureFixture) -> None:
    """Closing an overflowing receiver reports its drops while the stream runs."""
    caplog.set_level(logging.INFO, logger="frequenz.client.base.streaming")
    sent = asyncio.Event()
    never = asyncio.Event()

    async def stream() -> AsyncIterator[int]:
        for i in range(3):
            yield i
        sent.set()
        await never.wait()

    helper = streaming.GrpcStreamBroadcaster(
        stream_name="test", stream_method=stream, transform=_transformer
    )
    rx = helper.new_receiver(include_events=True, maxsize=1)
    prefix = re.escape(f"Stream receiver [{rx}] ")
    async with AsyncExitStack() as stack, asyncio.timeout(1):
        stack.push_async_callback(helper.stop)
        await sent.wait()
        rx.close()
        assert helper.is_running
        logs = _overflow_logs(caplog)
        assert [level for level, _ in logs] == [logging.WARNING, logging.INFO]
        assert re.fullmatch(
            prefix + r"dropped 2 data messages over \d+\.\d seconds\. "
            r"The last one was dropped \d+\.\d seconds ago\.",
            logs[1][1],
        )


async def test_closed_receiver_gets_nothing(caplog: pytest.LogCaptureFixture) -> None:
    """A closed receiver neither buffers nor logs messages sent afterwards."""
    caplog.set_level(logging.INFO, logger="frequenz.client.base.streaming")
    go = asyncio.Event()
    helper = streaming.GrpcStreamBroadcaster(
        stream_name="test", stream_method=_burst(go, 5), transform=_transformer
    )
    rx = helper.new_receiver(include_events=True, maxsize=1)
    async with AsyncExitStack() as stack:
        stack.push_async_callback(helper.stop)
        rx.close()
        go.set()
        await _finished(helper)

    assert not _overflow_logs(caplog)
    assert await _drain(rx) == []


async def test_unreferenced_receiver_is_released(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The broadcaster doesn't keep an unreferenced receiver alive while it runs."""
    caplog.set_level(logging.INFO, logger="frequenz.client.base.streaming")
    more = asyncio.Event()
    sent = asyncio.Event()
    never = asyncio.Event()

    async def stream() -> AsyncIterator[int]:
        yield 0
        await more.wait()
        for i in range(1, 6):
            yield i
        sent.set()
        await never.wait()

    helper = streaming.GrpcStreamBroadcaster(
        stream_name="test", stream_method=stream, transform=_transformer
    )
    rx = helper.new_receiver(include_events=True, maxsize=2)
    async with AsyncExitStack() as stack, asyncio.timeout(1):
        stack.push_async_callback(helper.stop)
        assert await rx.receive() == StreamStarted()
        assert await rx.receive() == _transformer(0)
        ref = weakref.ref(rx)
        del rx
        gc.collect()
        assert ref() is None
        more.set()
        await sent.wait()
        assert helper.is_running

    assert not _overflow_logs(caplog)


class _FixedIntervalStrategy(retry.Strategy):
    """A retry strategy that always returns the same interval."""

    def __init__(self, interval: float) -> None:
        self._interval = interval
        self._limit = None
        self._count = 0

    def next_interval(self) -> float | None:
        self._count += 1
        return self._interval


@pytest.mark.parametrize("include_events", [True, False])
@pytest.mark.parametrize("interval", [math.inf, math.nan, 1e20])
async def test_invalid_retry_interval_ends_stream(
    interval: float, include_events: bool, caplog: pytest.LogCaptureFixture
) -> None:
    """An interval that can't be a timedelta ends the stream like a retry limit."""
    caplog.set_level(logging.ERROR, logger="frequenz.client.base.streaming")
    error = make_error()
    go = asyncio.Event()
    helper = streaming.GrpcStreamBroadcaster(
        stream_name="test",
        stream_method=_burst(go, 1, error),
        transform=_transformer,
        retry_strategy=_FixedIntervalStrategy(interval),
    )
    rx = helper.new_receiver(include_events=include_events)
    go.set()
    await _finished(helper)

    expected: list[StreamEvent | str] = [_transformer(0)]
    if include_events:
        expected = [StreamStarted(), *expected, StreamFatalError(error)]
    assert await _drain(rx) == expected
    assert caplog.record_tuples == [
        (
            "frequenz.client.base.streaming",
            logging.ERROR,
            "test: connection ended, the retry strategy returned an invalid "
            f"interval ({interval!r}), giving up. Error: code=UNAVAILABLE "
            "details='mock\\ndetails' debug_error_string='mock debug_error_string'.",
        )
    ]
