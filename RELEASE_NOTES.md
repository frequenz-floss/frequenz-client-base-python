# Frequenz Client Base Library Release Notes

## Summary

In v0.12.0 clients will be single-use: they won't connect in the constructor, and they can't be connected again after disconnecting. This release deprecates what will stop working, so you can prepare your code in advance. Some of the changes can't show a warning, so please read the upgrade notes too.

`GrpcStreamBroadcaster` now starts streaming when its first receiver is created, and its receivers don't wait forever anymore if an unexpected error ends the stream.

## Upgrading

Python hides most deprecation warnings by default. To see them, run your application with `python -W default::DeprecationWarning`.

- `GrpcStreamBroadcaster` now starts streaming when the first receiver is created with `new_receiver()`, and not when the broadcaster is created. If your code or tests need the stream to start, create a receiver. `is_running` is `True` even before the stream starts, and only becomes `False` when the stream ends or is stopped.
- Using a client without entering an `async with` block or calling `connect()` first is deprecated. Prefer `async with`, which also disconnects the client, and use `connect()` only where it's not a good fit. In v0.12.0 the constructor won't connect anymore, so using the client will raise `ClientNotConnected`. `async with` and `connect()` work in v0.11.x too, because connecting does nothing if the client is already connected. Call `connect()` even if `is_connected` is already `True`, otherwise you still get the warning in v0.11.x. Also check code that relies on `is_connected` being `True` for a new client, because that can't warn.
- If you use `connect()` instead of `async with`, call it inside a `try` block, and call `disconnect()` in the `finally` block. In v0.12.0 the channel can stay open if `connect()` fails and you don't call `disconnect()`. There is no warning for this.
- In v0.12.0, errors such as an invalid URL will be raised when connecting, not by the constructor. If you handle these errors, make sure your code covers both the constructor and connecting. There is no warning for this.
- The `connect` argument of the `BaseApiClient` constructor is deprecated, and v0.12.0 won't accept it. Omit it. If you use `connect=False`, note that v0.11.x still connects in the constructor when you omit it, so the client must be created in a running event loop and with a valid URL. If that's not possible, keep `connect=False` until you upgrade to v0.12.0. If your client has a `connect` argument of its own, deprecate that one too, and pass it to `BaseApiClient` only if the user passed it.
- Passing `server_url`, `auth_key` or `sign_secret` to `BaseApiClient.connect()` is deprecated, and v0.12.0 won't accept them. Pass them to the constructor instead.
- Connecting a client again after disconnecting it is deprecated, and v0.12.0 won't allow it. Create a new client instead. This includes entering an `async with` block again with the same client.
- Relying on `BaseApiClient.disconnect()` to call an overridden `__aexit__()` is deprecated. In v0.12.0 it's the other way around: `__aexit__()` calls `disconnect()`. If your client overrides `__aexit__()` to clean up resources, move the cleanup to a method that is safe to call twice, and call it from overrides of both `disconnect()` and `__aexit__()`. This works in all versions:

    ```python
    async def disconnect(self) -> None:
        try:
            await self._stop_streams()
        finally:
            await super().disconnect()

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> bool | None:
        try:
            await self._stop_streams()
        finally:
            result = await super().__aexit__(exc_type, exc_val, exc_tb)
        return result
    ```

    Once your client requires v0.12.0, you only need the `disconnect()` override.

    There is no warning in these cases, so please check them by hand:

    - Your client already overrides both methods, but only cleans up in `__aexit__()`. In v0.12.0 an explicit `disconnect()` would skip that cleanup.
    - Your `disconnect()` override calls `super().__aexit__()`. In v0.12.0 this would recurse forever. Change both overrides to look like the example above, where each one cleans up and calls the `super()` method with the same name. If you only change `disconnect()` and your `__aexit__()` calls `self.disconnect()`, v0.11.x recurses forever.
    - Your client overrides `disconnect()`. In v0.12.0 the override also runs when leaving an `async with` block, or if entering it fails. Always call `super().disconnect()`, even if the client isn't connected or your own cleanup fails.

- The minimum supported version of `typing-extensions` is now v4.16.0.

## New Features

- `GrpcStreamBroadcaster` can be created without a running event loop and before the client is connected, for example in the constructor of a client. Only `new_receiver()` needs them.

## Bug Fixes

- `GrpcStreamBroadcaster` receivers now return their queued messages and then stop if an unexpected error ends the stream, for example if the client is not connected. Before, they waited forever. The error is logged with a traceback. Receivers also stop when the gRPC channel is closed, for example by `disconnect()`, but only with `grpcio` v1.83.0 or newer. With older versions, call `stop()` on the broadcaster before disconnecting.
