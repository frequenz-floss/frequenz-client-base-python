# Frequenz Client Base Library Release Notes

## Summary

Clients are now single-use: they don't connect in the constructor, and they can't be connected again after disconnecting. This avoids leaking channels and makes it clear when a client connects and disconnects.

## Upgrading

Update to v0.11.7 first and fix its deprecation warnings, because they show most of what has to change. Python hides most of these warnings by default. To see them, run your application with `python -W default::DeprecationWarning`. The v0.11.7 release notes also list the cases without a warning.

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
- If your client has methods that create receivers from a `GrpcStreamBroadcaster`, make them raise `ClientNotConnected` when the client isn't connected. Otherwise the error is only logged, and the receiver just stops:

    ```python
    def stream_data(self) -> Receiver[Data]:
        if not self.is_connected:
            raise ClientNotConnected(server_url=self.server_url, operation="stream_data")
        return self._broadcaster.new_receiver()
    ```

- `BaseApiClient.connect()` doesn't take `server_url`, `auth_key` or `sign_secret` anymore. Pass them to the constructor instead.
- A `BaseApiClient` can't be connected again after it was disconnected. Calling `connect()` or entering an `async with` block again raises `RuntimeError`. Create a new client instead.
- `BaseApiClient.disconnect()` no longer calls `__aexit__()`. Now `__aexit__()` calls `disconnect()`, which also runs if entering the `async with` block fails. If your client cleans up resources, do it only in `disconnect()`, and remove the cleanup from `__aexit__()`. Always call `super().disconnect()`, even if the client isn't connected or your own cleanup fails:

    ```python
    async def disconnect(self) -> None:
        try:
            await self._stop_streams()
        finally:
            await super().disconnect()
    ```

    Don't call `super().__aexit__()` from `disconnect()`, because it recurses forever. Override `__aexit__()` only if you need the exception raised in the `async with` block.

- The minimum supported version of `grpcio` is now v1.83.0. With older versions, closing the gRPC channel can leave active streams waiting forever.
- `GrpcStreamBroadcaster` now resets its retry strategy on the first message of each attempt, even if the message can't be transformed. Exponential backoff restarts at its initial delay, and a retry limit applies only to the retries since the last reset, not to the total. A stream that receives a message on every attempt can keep retrying indefinitely. If you need a cap on the total number of retries, count the `StreamRetrying` events from a receiver created with `include_events=True`, and call the broadcaster's `stop()` when there are more than you want to allow.

## Bug Fixes

- `BaseApiClient` now closes the gRPC channel if entering an `async with` block fails after creating it, for example because creating the stub failed. Before, the channel stayed open.
- `BaseApiClient.is_connected` is now `False` if creating the stub failed. Before, it was `True`.
