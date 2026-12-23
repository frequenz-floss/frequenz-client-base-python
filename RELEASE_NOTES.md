# Frequenz Client Base Library Release Notes

## Summary

<!-- Here goes a general summary of what this release is about -->

## Upgrading

<!-- Here goes notes on how to upgrade from previous versions, including deprecations and what they should be replaced with -->

- `BaseApiClient` doesn't connect in its constructor anymore, and the `connect` argument was removed. Use the client with `async with`, which also disconnects it. If `async with` is not a good fit, call `connect()` inside a `try` block, because the client must be disconnected even if connecting fails:

    ```python
    client = MyApiClient(server_url)
    try:
        client.connect()
        ...
    finally:
        await client.disconnect()
    ```

- Errors such as an invalid URL are now raised by `connect()` or when entering the `async with` block, not by the `BaseApiClient` constructor.
- If your client has methods that create receivers from a `GrpcStreamBroadcaster`, make them raise `ClientNotConnected` when the client isn't connected. Otherwise the error only happens in the background, and the receiver just stops:

    ```python
    def stream_data(self) -> Receiver[Data]:
        if not self.is_connected:
            raise ClientNotConnected(server_url=self.server_url, operation="stream_data")
        return self._broadcaster.new_receiver()
    ```

- `BaseApiClient.connect()` doesn't take `server_url`, `auth_key` or `sign_secret` anymore. Pass them to the constructor instead.
- A `BaseApiClient` can't be connected again after it was disconnected. Calling `connect()` or entering an `async with` block again raises `RuntimeError`. Create a new client instead.
- `BaseApiClient.disconnect()` no longer calls `__aexit__()`. If your client overrides `__aexit__()` to clean up resources, move that cleanup to `disconnect()`. The cleanup will then run on explicit disconnect and when leaving an `async with` block. Keep logic that needs the block's exception in `__aexit__()`.
- `BaseApiClient.disconnect()` can now also run after a failed `connect()`. If your client overrides it, always call `super().disconnect()`, even if the client isn't connected or your own cleanup fails:

    ```python
    async def disconnect(self) -> None:
        try:
            await self._stop_streams()
        finally:
            await super().disconnect()
    ```

- The minimum supported version of `grpcio` is now v1.83.0. With older versions, closing the gRPC channel can leave active streams waiting forever.
- `GrpcStreamBroadcaster` resets its retry strategy on the first message of each attempt, even if the message can't be transformed. Exponential backoff restarts at its initial delay, and retry logs show progress since the last reset. A finite retry limit now applies between resets instead of capping retries over the lifetime of the broadcaster. A stream that receives a message on every attempt can keep retrying indefinitely. If you need a cap on the total number of retries, count the `StreamRetrying` events from a receiver created with `include_events=True`, and call the broadcaster's `stop()` when there are more than you want to allow.

## New Features

<!-- Here goes the main new features and examples or instructions on how to use them -->

## Bug Fixes

<!-- Here goes notable bug fixes that are worth a special mention or explanation -->

- `GrpcStreamBroadcaster` receivers now drain queued messages and stop when closing the gRPC channel cancels the stream or an unexpected exception ends it. Unexpected exceptions are logged with a traceback.
- `BaseApiClient.disconnect()` now closes the gRPC channel even if creating the stub failed.
