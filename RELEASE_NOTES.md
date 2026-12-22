# Frequenz Client Base Library Release Notes

## Summary

<!-- Here goes a general summary of what this release is about -->

## Upgrading

<!-- Here goes notes on how to upgrade from previous versions, including deprecations and what they should be replaced with -->

- `GrpcStreamBroadcaster` now starts streaming when the first receiver is created with `new_receiver()`, and not when the broadcaster is created. If your code or tests need the stream to start, create a receiver. `is_running` is `True` even before the stream starts, and only becomes `False` when the stream ends or is stopped.

## New Features

<!-- Here goes the main new features and examples or instructions on how to use them -->

- `GrpcStreamBroadcaster` can be created without a running event loop and before the client is connected, for example in the constructor of a client. Only `new_receiver()` needs them.

## Bug Fixes

<!-- Here goes notable bug fixes that are worth a special mention or explanation -->

- `GrpcStreamBroadcaster` receivers now return their queued messages and then stop if an unexpected error ends the stream, for example if the client is not connected. Before, they waited forever. The error is logged with a traceback. Receivers also stop when the gRPC channel is closed, for example by `disconnect()`, but only with `grpcio` v1.83.0 or newer. With older versions, call `stop()` on the broadcaster before disconnecting.
