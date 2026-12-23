# Frequenz Client Base Library Release Notes

## Summary

<!-- Here goes a general summary of what this release is about -->

## Upgrading

<!-- Here goes notes on how to upgrade from previous versions, including deprecations and what they should be replaced with -->

- `BaseApiClient.disconnect()` no longer calls `__aexit__()`. If your client overrides `__aexit__()` to clean up resources, move that cleanup to `disconnect()` and await `super().disconnect()`. The cleanup will then run on explicit disconnect and when leaving an `async with` block. Keep logic that needs the block's exception in `__aexit__()`.
- The minimum supported version of `grpcio` is now v1.83.0. With older versions, closing the gRPC channel can leave active streams waiting forever.
- `GrpcStreamBroadcaster` resets its retry strategy on the first message of each attempt, even if the message can't be transformed. Exponential backoff restarts at its initial delay, and retry logs show progress since the last reset. A finite retry limit now applies between resets instead of capping retries over the lifetime of the broadcaster. A stream that receives a message on every attempt can keep retrying indefinitely. If you need a cap on the total number of retries, count the `StreamRetrying` events from a receiver created with `include_events=True`, and call the broadcaster's `stop()` when there are more than you want to allow.

## New Features

<!-- Here goes the main new features and examples or instructions on how to use them -->

## Bug Fixes

<!-- Here goes notable bug fixes that are worth a special mention or explanation -->

- `GrpcStreamBroadcaster` receivers now drain queued messages and stop when closing the gRPC channel cancels the stream or an unexpected exception ends it. Unexpected exceptions are logged with a traceback.
