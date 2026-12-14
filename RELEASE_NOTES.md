# Frequenz Client Base Library Release Notes

## Summary

<!-- Here goes a general summary of what this release is about -->

## Upgrading

<!-- Here goes notes on how to upgrade from previous versions, including deprecations and what they should be replaced with -->

- Receivers created with `GrpcStreamBroadcaster.new_receiver(include_events=True)` are no longer a `frequenz.channels.Merger`. Replace `await receiver.stop()` with `receiver.close()`, which does not need `await`.
- For these receivers, overflow is no longer logged as one warning per dropped message by the `frequenz.channels._broadcast` logger. The `frequenz.client.base.streaming` logger now logs one warning when a buffer starts dropping messages and one info message afterwards. Update log filters and alerts that match the old message.

## New Features

<!-- Here goes the main new features and examples or instructions on how to use them -->

- `GrpcStreamBroadcaster.new_receiver()` has a new `overflow_recovery_period` argument, 5 minutes by default. It affects logging only. With `include_events=True` and `warn_on_overflow=True`, the first message of the same kind queued without a drop at least that long after the last drop triggers an info message. Pending drops are also reported when the stream ends or the receiver is closed, but not when the receiver is garbage-collected.

## Bug Fixes

<!-- Here goes notable bug fixes that are worth a special mention or explanation -->

- `ExponentialBackoff` raises `ValueError` at construction if `initial_interval`, `multiplier` or `jitter` is negative, infinite or NaN, or if `max_interval` is negative or NaN. `max_interval=math.inf` means no maximum.
- `LinearBackoff` raises `ValueError` at construction if `interval` or `jitter` is negative, infinite or NaN.
- `ExponentialBackoff` keeps retrying when the multiplier's power would overflow.
- Receivers created with `include_events=True` now yield data and events in the order they were sent.
- A receiver created with `include_events=True` after the stream ended now stops at once. It waited forever if it was the first such receiver.
- Closing a receiver created with `include_events=True` while a task waits in `receive()` now raises `ReceiverStoppedError` in that task, not `CancelledError`.
- If the retry strategy returns an interval that can't be converted to a `timedelta`, such as infinity or NaN, the broadcaster logs the invalid interval and ends the stream as if the retry limit was reached. It sends `StreamFatalError` to receivers created with `include_events=True` only if the attempt ended with a gRPC error. All receivers stop after draining their queues.
- `GrpcStreamBroadcaster.new_receiver()` raises `ValueError` if `maxsize` is less than 1. Before, `maxsize=0` stopped the stream for every receiver on the first message.
