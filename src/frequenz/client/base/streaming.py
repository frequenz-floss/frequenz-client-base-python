# License: MIT
# Copyright © 2023 Frequenz Energy-as-a-Service GmbH

"""Implementation of the grpc streaming helper."""

import asyncio
import logging
import time
import weakref
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import AsyncIterable, Generic, Literal, TypeAlias, TypeVar, overload

import grpc.aio
from typing_extensions import override

from frequenz import channels

from . import retry

_logger = logging.getLogger(__name__)


def _format_error(error: grpc.aio.AioRpcError) -> str:
    """Format a gRPC error as a single line.

    The debug string is left out when it only repeats the code and details.

    Args:
        error: The error to format.

    Returns:
        The formatted error.
    """
    code = error.code().name
    details = error.details()
    debug = error.debug_error_string()
    error_str = f"Error: code={code} details={details!r}"
    if debug and debug != f"{code}:{details}":
        error_str += f" debug_error_string={debug!r}"
    return error_str


InputT = TypeVar("InputT")
"""The input type of the stream."""

OutputT = TypeVar("OutputT")
"""The output type of the stream."""


@dataclass(frozen=True)
class StreamStarted:
    """Event indicating that the stream has started."""


@dataclass(frozen=True)
class StreamRetrying:
    """Event indicating that the stream has stopped."""

    delay: timedelta
    """Time to wait before retrying to start the stream again."""

    exception: Exception | None = None
    """The exception that caused the stream to stop, if any.

    If `None`, the stream was stopped without an error, e.g. the server closed the
    stream.
    """


@dataclass(frozen=True)
class StreamFatalError:
    """Event indicating that the stream has stopped due to an unrecoverable error."""

    exception: Exception
    """The exception that caused the stream to stop."""


StreamEvent: TypeAlias = StreamStarted | StreamRetrying | StreamFatalError
"""Type alias for the events that can be sent over the stream."""

_MessageT = TypeVar("_MessageT")
"""The type of the messages in a buffer."""


# pylint: disable-next=too-many-instance-attributes
class _MessageBuffer(Generic[_MessageT]):
    """A bounded queue for one kind of message, with overflow logging.

    When the buffer starts dropping messages, it logs a warning. It then counts the
    drops and reports them in one info message, after which the next drop logs a new
    warning. The report is logged when a message is queued without a drop at least
    `recovery_period` seconds after the last drop, so it can come later than the
    period. The receiver also asks for it when the stream ends or the receiver is
    closed.
    """

    def __init__(  # pylint: disable=too-many-arguments
        self,
        *,
        label: str,
        kind: str,
        maxsize: int,
        warn_on_overflow: bool,
        recovery_period: float,
    ) -> None:
        self._label = label
        self._kind = kind
        self._warn_on_overflow = warn_on_overflow
        self._recovery_period = recovery_period
        self._queue: deque[tuple[int, _MessageT]] = deque(maxlen=maxsize)
        self._dropped = 0
        self._first_drop = 0.0
        self._last_drop = 0.0

    def __bool__(self) -> bool:
        return bool(self._queue)

    @property
    def first_sequence(self) -> int:
        """Return the sequence number at the head of the nonempty buffer."""
        return self._queue[0][0]

    def append(self, sequence: int, message: _MessageT) -> None:
        """Queue a message, dropping the oldest one if the buffer is full."""
        if self._warn_on_overflow:
            if len(self._queue) == self._queue.maxlen:
                self._last_drop = time.monotonic()
                if self._dropped == 0:
                    self._first_drop = self._last_drop
                    _logger.warning(
                        "Stream receiver [%s] is full. Oldest %s are being dropped.",
                        self._label,
                        self._kind,
                    )
                self._dropped += 1
            elif (
                self._dropped
                and time.monotonic() - self._last_drop >= self._recovery_period
            ):
                self.report_drops(recovered=True)
        self._queue.append((sequence, message))

    def report_drops(self, *, recovered: bool = False) -> None:
        """Log the messages dropped since the last warning, if any.

        Args:
            recovered: Whether no message was dropped for the recovery period.
        """
        if not self._dropped:
            return
        _logger.info(
            "Stream receiver [%s] %s %d %s over %.1f seconds. "
            "The last one was dropped %.1f seconds ago.",
            self._label,
            "recovered after dropping" if recovered else "dropped",
            self._dropped,
            self._kind,
            self._last_drop - self._first_drop,
            time.monotonic() - self._last_drop,
        )
        self._dropped = 0

    def pop(self) -> _MessageT:
        """Remove and return the oldest message."""
        return self._queue.popleft()[1]

    def clear(self) -> None:
        """Discard all queued messages."""
        self._queue.clear()


# pylint: disable-next=too-many-instance-attributes
class _MixedReceiver(channels.Receiver[StreamEvent | OutputT]):
    """A receiver of data and stream events, in the order they were sent.

    Data and events have separate buffers, so only messages of the same kind can
    displace each other. The oldest message across both buffers is consumed first.
    """

    def __init__(  # pylint: disable=too-many-arguments
        self,
        *,
        name: str,
        maxsize: int,
        warn_on_overflow: bool,
        recovery_period: float,
        stream_closed: bool,
        on_close: Callable[["_MixedReceiver[OutputT]"], None],
    ) -> None:
        self._name = name
        label = str(self)
        self._data = _MessageBuffer[OutputT](
            label=label,
            kind="data messages",
            maxsize=maxsize,
            warn_on_overflow=warn_on_overflow,
            recovery_period=recovery_period,
        )
        self._events = _MessageBuffer[StreamEvent](
            label=label,
            kind="events",
            maxsize=maxsize,
            warn_on_overflow=warn_on_overflow,
            recovery_period=recovery_period,
        )
        self._next_sequence = 0
        self._stream_closed = stream_closed
        self._closed = False
        self._on_close = on_close
        self._wakeup = asyncio.Event()

    def enqueue_data(self, message: OutputT) -> None:
        """Queue a data message."""
        self._enqueue(self._data, message)

    def enqueue_event(self, event: StreamEvent) -> None:
        """Queue a stream event."""
        self._enqueue(self._events, event)

    def _enqueue(self, buffer: _MessageBuffer[_MessageT], message: _MessageT) -> None:
        buffer.append(self._next_sequence, message)
        self._next_sequence += 1
        self._wakeup.set()

    def mark_stream_closed(self) -> None:
        """Stop the receiver once its queued messages are consumed."""
        self._stream_closed = True
        self._data.report_drops()
        self._events.report_drops()
        self._wakeup.set()

    @override
    async def ready(self) -> bool:
        """Wait for a message or for the receiver to stop.

        Returns:
            Whether the receiver has a message to consume.
        """
        while not self._data and not self._events:
            if self._closed or self._stream_closed:
                return False
            self._wakeup.clear()
            await self._wakeup.wait()
        return True

    @override
    def consume(self) -> StreamEvent | OutputT:
        """Return the oldest queued message once the receiver is ready.

        Returns:
            The next message in send order.

        Raises:
            channels.ReceiverStoppedError: If the receiver was closed, or if the stream ended
                and there are no queued messages left.
        """
        if self._closed or (
            self._stream_closed and not self._data and not self._events
        ):
            raise channels.ReceiverStoppedError(self)
        assert self._data or self._events, "Call ready() before consume()"
        if self._events and (
            not self._data or self._events.first_sequence < self._data.first_sequence
        ):
            return self._events.pop()
        return self._data.pop()

    @override
    def close(self) -> None:
        """Close the receiver and discard its queued messages."""
        if self._closed:
            return
        self._closed = True
        self._on_close(self)
        self._data.report_drops()
        self._events.report_drops()
        self._data.clear()
        self._events.clear()
        self._wakeup.set()

    def __str__(self) -> str:
        """Return a label that identifies this receiver in logs."""
        return f"{self._name}:{type(self).__name__}:{id(self):_}"


# pylint: disable-next=too-many-instance-attributes
class GrpcStreamBroadcaster(Generic[InputT, OutputT]):
    """Helper class to handle grpc streaming methods.

    This class handles the grpc streaming methods, automatically reconnecting
    when the connection is lost, and broadcasting the received messages to
    multiple receivers.

    The stream is started when the first receiver is created with the
    `new_receiver` method. It runs until it ends or is stopped with the `stop`
    method, even if all receivers are closed. More receivers can be created while
    it runs, and they will receive the messages streamed from then on.

    If `include_events=True` is passed to `new_receiver`, the receiver will
    also get state change messages (`StreamStarted`, `StreamRetrying`,
    `StreamFatalError`) indicating the state of the stream.

    Example:
        ```python
        import asyncio
        from collections.abc import AsyncIterable

        import grpc.aio
        from frequenz.channels import Receiver

        from frequenz.client.base.streaming import (
            GrpcStreamBroadcaster,
            StreamEvent,
            StreamFatalError,
            StreamRetrying,
            StreamStarted,
        )

        # Dummy async iterable for demonstration
        async def async_range(fail_after: int = -1) -> AsyncIterable[int]:
            for i in range(10):
                if fail_after != -1 and i >= fail_after:
                    raise grpc.aio.AioRpcError(
                        code=grpc.StatusCode.UNAVAILABLE,
                        initial_metadata=grpc.aio.Metadata(),
                        trailing_metadata=grpc.aio.Metadata(),
                        details="Simulated error"
                    )
                yield i
                await asyncio.sleep(0.1)

        async def main():
            streamer = GrpcStreamBroadcaster(
                stream_name="example_stream",
                stream_method=lambda: async_range(fail_after=3),
                transform=lambda msg: msg * 2, # transform messages
                retry_on_exhausted_stream=False,
            )

            # Receiver for data only
            data_recv: Receiver[int] = streamer.new_receiver()

            # Receiver for data and events
            mixed_recv: Receiver[int | StreamEvent] = streamer.new_receiver(
                include_events=True
            )

            async def consume_mixed():
                async for msg in mixed_recv:
                    match msg:
                        case StreamStarted():
                            print("Mixed: Stream started")
                        case StreamRetrying(delay, error):
                            print(
                                "Mixed: Stream retrying in " +
                                f"{delay.total_seconds():.1f}s: {error or 'closed'}"
                            )
                        case StreamFatalError(error):
                            print(f"Mixed: Stream fatal error: {error}")
                            break # Stop consuming on fatal error
                        case int() as output:
                            print(f"Mixed: Received data: {output}")
                    if isinstance(msg, StreamFatalError):
                        break
                print("Mixed: Consumer finished")


            async def consume_data():
                async for data_msg in data_recv:
                    print(f"DataOnly: Received data: {data_msg}")
                print("DataOnly: Consumer finished")

            mixed_consumer_task = asyncio.create_task(consume_mixed())
            data_consumer_task = asyncio.create_task(consume_data())

            await asyncio.sleep(5) # Let it run for a bit
            print("Stopping streamer...")
            await streamer.stop()
            await mixed_consumer_task
            await data_consumer_task
            print("Streamer stopped.")

        if __name__ == "__main__":
            asyncio.run(main())
        ```
    """

    def __init__(  # pylint: disable=too-many-arguments,too-many-positional-arguments
        self,
        stream_name: str,
        stream_method: Callable[[], AsyncIterable[InputT]],
        transform: Callable[[InputT], OutputT],
        retry_strategy: retry.Strategy | None = None,
        retry_on_exhausted_stream: bool = False,
    ):
        """Initialize the streaming helper.

        Args:
            stream_name: A name to identify the stream in the logs.
            stream_method: A function that returns the grpc stream. This function is
                called every time the connection is lost and we want to retry.
            transform: A function to transform the input type to the output type.
            retry_strategy: The retry strategy to use, when the connection is lost. Defaults
                to retries every 3 seconds, with a jitter of 1 second, indefinitely.
                The strategy resets on the first message of each attempt, even if
                transforming the message fails. A retry limit applies only to the
                retries since the last reset, not to the total.
            retry_on_exhausted_stream: Whether to retry when the stream is exhausted, i.e.
                when the server closes the stream. Defaults to False.
        """
        self._stream_name = stream_name
        self._stream_method = stream_method
        self._transform = transform
        self._retry_strategy = (
            retry.LinearBackoff() if retry_strategy is None else retry_strategy.copy()
        )
        self._retry_on_exhausted_stream = retry_on_exhausted_stream

        # Channel for transformed data messages (OutputT)
        self._data_channel: channels.Broadcast[OutputT] = channels.Broadcast(
            name=f"GrpcStreamBroadcaster-{stream_name}-Data"
        )

        self._mixed_receivers: weakref.WeakSet[_MixedReceiver[OutputT]] = (
            weakref.WeakSet()
        )
        self._task: asyncio.Task[None] | None = None
        """The task running the stream, or `None` if it was never started."""

    @overload
    def new_receiver(
        self,
        *,
        maxsize: int = 50,
        warn_on_overflow: bool = True,
        overflow_recovery_period: timedelta = timedelta(minutes=5),
        include_events: Literal[False] = False,
    ) -> channels.Receiver[OutputT]: ...

    @overload
    def new_receiver(
        self,
        *,
        maxsize: int = 50,
        warn_on_overflow: bool = True,
        overflow_recovery_period: timedelta = timedelta(minutes=5),
        include_events: bool,
    ) -> channels.Receiver[StreamEvent | OutputT]: ...

    # We need the `noqa: DOC503` because `pydoclint` can't figure out that
    # `asyncio.get_running_loop()` raises a `RuntimeError`.
    def new_receiver(  # noqa: DOC503
        self,
        *,
        maxsize: int = 50,
        warn_on_overflow: bool = True,
        overflow_recovery_period: timedelta = timedelta(minutes=5),
        include_events: bool = False,
    ) -> channels.Receiver[StreamEvent | OutputT]:
        """Create a new receiver for the stream.

        The first receiver starts the stream, so there must be a running event loop,
        and `stream_method` must be ready to be called, e.g. the client must be
        connected. If the stream already ended or was stopped, the new receiver stops
        immediately.

        Args:
            maxsize: The maximum number of messages to buffer. Must be at least 1.
                With `include_events=True`, this limit applies to data and events
                separately.
            warn_on_overflow: Whether to log when a full buffer drops messages.
                With `include_events=True`, each buffer logs a warning when it starts
                dropping messages, and later one info message with the number of
                messages dropped since then. The next drop after that info message
                logs a new warning. With `include_events=False`, the receiver comes
                from a [`frequenz.channels.Broadcast`][] channel, which logs a warning
                for every dropped message.
            overflow_recovery_period: How long a buffer must go without dropping
                messages before it logs that it recovered. This only affects logging,
                not which messages are kept or dropped. The period is checked only
                when a message of the same kind is queued without a drop, so the
                info message can come later than that. The dropped messages are also
                reported when the stream ends or the receiver is closed. Each info
                message says how many messages were dropped, over how long, and how
                long ago the last one was dropped. Ignored with `warn_on_overflow=False`
                or `include_events=False`.
            include_events: Whether to include stream events. If `False` (default),
                the receiver yields only transformed data messages.

        Returns:
            A new receiver. With `include_events=True`, it yields data and events in
            the order they were sent.

        Raises:
            ValueError: If `maxsize` is less than 1.
            RuntimeError: If this call has to start the stream and there is no running
                event loop.
        """
        if maxsize < 1:
            raise ValueError(f"maxsize must be at least 1, got {maxsize}")

        starts_stream = self._task is None and not self._data_channel.is_closed
        if starts_stream:
            # Raises if there is no running loop, before adding the receiver
            asyncio.get_running_loop()

        receiver: channels.Receiver[StreamEvent | OutputT]
        if include_events:
            mixed_receiver = _MixedReceiver[OutputT](
                name=f"GrpcStreamBroadcaster-{self._stream_name}",
                maxsize=maxsize,
                warn_on_overflow=warn_on_overflow,
                recovery_period=overflow_recovery_period.total_seconds(),
                stream_closed=self._data_channel.is_closed,
                on_close=self._mixed_receivers.discard,
            )
            self._mixed_receivers.add(mixed_receiver)
            receiver = mixed_receiver
        else:
            receiver = self._data_channel.new_receiver(
                limit=maxsize, warn_on_overflow=warn_on_overflow
            )

        # Start only after adding the receiver, so it doesn't miss anything
        if starts_stream:
            self._task = asyncio.create_task(self._run())
        return receiver

    @property
    def is_running(self) -> bool:
        """Return whether the stream is running or waiting for the first receiver.

        Returns:
            `True` until the stream ends or is stopped, even if it has not started yet.
        """
        if self._task is None:
            return not self._data_channel.is_closed
        return not self._task.done()

    async def stop(self) -> None:
        """Stop the streaming helper."""
        _logger.info("%s: stopping the stream", self._stream_name)
        try:
            if self._task is not None and not self._task.done():
                self._task.cancel()
                await asyncio.wait({self._task})
        finally:
            # `_run()` can't do this if the task never ran.
            if self._task is None or self._task.done():
                await self._end_stream()

    def _send_data(self, message: OutputT) -> None:
        """Send a data message to the receivers that include events."""
        # This loop is in its own method so no receiver stays referenced from
        # `_run()` while it waits for the next message.
        for receiver in self._mixed_receivers:
            receiver.enqueue_data(message)

    def _send_event(self, event: StreamEvent) -> None:
        """Send an event to the receivers that include events."""
        for receiver in self._mixed_receivers:
            receiver.enqueue_event(event)

    async def _end_stream(self) -> None:
        """Close the data channel and let mixed receivers drain their buffers."""
        await self._data_channel.aclose()
        for receiver in self._mixed_receivers:
            receiver.mark_stream_closed()

    async def _run(self) -> None:
        """Run the streaming helper."""
        try:
            await self._stream_until_done()
        except Exception:  # pylint: disable=broad-exception-caught
            _logger.exception("%s: unexpected error while streaming", self._stream_name)
        finally:
            await self._end_stream()

    async def _stream_until_done(self) -> None:
        """Stream messages and retry until the stream ends or gives up."""
        data_sender = self._data_channel.new_sender()

        while True:
            error: grpc.aio.AioRpcError | None = None
            _logger.info("%s: starting to stream", self._stream_name)
            try:
                call = self._stream_method()

                self._send_event(StreamStarted())

                received_message = False
                async for msg in call:
                    if not received_message:
                        self._retry_strategy.reset()
                        received_message = True
                    try:
                        transformed = self._transform(msg)
                    except Exception:  # pylint: disable=broad-exception-caught
                        _logger.exception(
                            "%s: error transforming message: %s",
                            self._stream_name,
                            msg,
                        )
                        continue

                    self._send_data(transformed)
                    await data_sender.send(transformed)

            except grpc.aio.AioRpcError as err:
                error = err

            if error is None and not self._retry_on_exhausted_stream:
                _logger.info(
                    "%s: connection closed, stream exhausted", self._stream_name
                )
                break

            interval = self._retry_strategy.next_interval()
            error_str = _format_error(error) if error else "Stream exhausted"
            delay: timedelta | None = None
            if interval is None:
                _logger.error(
                    "%s: connection ended, retry limit exceeded (%s), giving up. %s.",
                    self._stream_name,
                    self._retry_strategy.get_progress(),
                    error_str,
                )
            else:
                try:
                    delay = timedelta(seconds=interval)
                except (OverflowError, ValueError):
                    _logger.error(
                        "%s: connection ended, the retry strategy returned an invalid "
                        "interval (%r), giving up. %s.",
                        self._stream_name,
                        interval,
                        error_str,
                    )
            if interval is None or delay is None:
                if error is not None:
                    self._send_event(StreamFatalError(error))
                break
            _logger.warning(
                "%s: connection ended, retrying %s in %0.3f seconds. %s.",
                self._stream_name,
                self._retry_strategy.get_progress(),
                interval,
                error_str,
            )

            self._send_event(StreamRetrying(delay, error))
            await asyncio.sleep(interval)
