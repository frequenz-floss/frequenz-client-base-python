# License: MIT
# Copyright © 2024 Frequenz Energy-as-a-Service GmbH

"""Tests for the BaseApiClient class."""

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from unittest import mock

import grpc.aio
import pytest
import pytest_mock

from frequenz.client.base.channel import ChannelOptions, SslOptions
from frequenz.client.base.client import (
    BaseApiClient,
    StubT,
    call_stub_method,
)
from frequenz.client.base.exception import ClientNotConnected, UnknownError


def _assert_is_disconnected(client: BaseApiClient[StubT]) -> None:
    """Assert that the client is disconnected."""
    assert not client.is_connected

    with pytest.raises(ClientNotConnected) as exc_info:
        _ = client.channel
    exc = exc_info.value
    assert exc.server_url == _DEFAULT_SERVER_URL
    assert exc.operation == "channel"

    with pytest.raises(ClientNotConnected) as exc_info:
        _ = client.channel
    exc = exc_info.value
    assert exc.server_url == _DEFAULT_SERVER_URL
    assert exc.operation == "channel"


@dataclass(kw_only=True, frozen=True)
class _ClientMocks:
    stub: mock.MagicMock
    create_stub: mock.MagicMock
    channel: mock.MagicMock
    parse_grpc_uri: mock.MagicMock


_DEFAULT_SERVER_URL = "grpc://localhost"


def create_client_with_mocks(  # pylint: disable=too-many-arguments
    mocker: pytest_mock.MockFixture,
    *,
    server_url: str = _DEFAULT_SERVER_URL,
    channel_defaults: ChannelOptions | None = None,
    auth_key: str | None = None,
    sign_secret: str | None = None,
) -> tuple[BaseApiClient[mock.MagicMock], _ClientMocks]:
    """Create a BaseApiClient instance with mocks."""
    mock_stub = mock.MagicMock(name="stub")
    mock_create_stub = mock.MagicMock(name="create_stub", return_value=mock_stub)
    mock_channel = mock.MagicMock(name="channel", spec=grpc.aio.Channel)
    mock_parse_grpc_uri = mocker.patch(
        "frequenz.client.base.client.parse_grpc_uri", return_value=mock_channel
    )
    kwargs = {}
    if channel_defaults is not None:
        kwargs["channel_defaults"] = channel_defaults
    client = BaseApiClient(
        server_url=server_url,
        create_stub=mock_create_stub,
        auth_key=auth_key,
        sign_secret=sign_secret,
        **kwargs,
    )
    return client, _ClientMocks(
        stub=mock_stub,
        create_stub=mock_create_stub,
        channel=mock_channel,
        parse_grpc_uri=mock_parse_grpc_uri,
    )


def test_init_does_not_connect(mocker: pytest_mock.MockFixture) -> None:
    """Don't create a channel until connecting."""
    client, mocks = create_client_with_mocks(mocker)
    assert client.server_url == _DEFAULT_SERVER_URL
    _assert_is_disconnected(client)
    mocks.parse_grpc_uri.assert_not_called()
    mocks.create_stub.assert_not_called()


def test_connect(mocker: pytest_mock.MockFixture) -> None:
    """Connect once with the settings passed to the constructor."""
    channel_defaults = ChannelOptions(ssl=SslOptions(enabled=False))
    client, mocks = create_client_with_mocks(mocker, channel_defaults=channel_defaults)

    client.connect()
    # Connecting again should be a no-op.
    client.connect()

    mocks.parse_grpc_uri.assert_called_once_with(
        _DEFAULT_SERVER_URL, [], defaults=channel_defaults
    )
    mocks.create_stub.assert_called_once_with(mocks.channel)
    assert client.channel is mocks.channel
    assert client._stub is mocks.stub  # pylint: disable=protected-access
    assert client.is_connected


async def test_disconnect(mocker: pytest_mock.MockFixture) -> None:
    """Close the channel once."""
    client, mocks = create_client_with_mocks(mocker)
    client.connect()

    await client.disconnect()
    # A second disconnect should be a no-op.
    await client.disconnect()

    mocks.channel.close.assert_awaited_once_with(grace=None)
    assert client.server_url == _DEFAULT_SERVER_URL
    _assert_is_disconnected(client)


async def test_context_manager(mocker: pytest_mock.MockFixture) -> None:
    """Connect when entering the context manager and disconnect when leaving it."""
    client, mocks = create_client_with_mocks(mocker)

    async with client as entered:
        assert entered is client
        assert client.is_connected
        mocks.channel.close.assert_not_awaited()

    mocks.parse_grpc_uri.assert_called_once()
    mocks.channel.close.assert_awaited_once_with(grace=None)
    _assert_is_disconnected(client)


@pytest.mark.parametrize("connect_first", [True, False])
@pytest.mark.parametrize("use_context_manager", [True, False])
async def test_reconnect_is_rejected(
    connect_first: bool, use_context_manager: bool, mocker: pytest_mock.MockFixture
) -> None:
    """Don't allow connecting after a disconnection, even if it never connected."""
    client, mocks = create_client_with_mocks(mocker)
    if connect_first:
        client.connect()
    await client.disconnect()
    mocks.parse_grpc_uri.reset_mock()

    with pytest.raises(RuntimeError, match="create a new one instead"):
        if use_context_manager:
            async with client:
                pass
        else:
            client.connect()

    mocks.parse_grpc_uri.assert_not_called()
    _assert_is_disconnected(client)


async def test_connect_retries_after_stub_failure(
    mocker: pytest_mock.MockFixture,
) -> None:
    """Reuse the channel when connecting again after failing to create the stub."""
    client, mocks = create_client_with_mocks(mocker)
    mocks.create_stub.side_effect = [ValueError("no stub"), mocks.stub]

    with pytest.raises(ValueError, match="no stub"):
        client.connect()
    _assert_is_disconnected(client)

    client.connect()
    assert client.is_connected
    assert client.channel is mocks.channel
    mocks.parse_grpc_uri.assert_called_once()

    await client.disconnect()
    mocks.channel.close.assert_awaited_once_with(grace=None)


@pytest.mark.parametrize("error", [ValueError("no stub"), asyncio.CancelledError()])
@pytest.mark.parametrize("use_context_manager", [True, False])
async def test_channel_is_closed_after_stub_failure(
    use_context_manager: bool, error: BaseException, mocker: pytest_mock.MockFixture
) -> None:
    """Don't leave the channel open if the stub was never created."""
    client, mocks = create_client_with_mocks(mocker)
    mocks.create_stub.side_effect = error

    with pytest.raises(type(error)) as exc_info:
        if use_context_manager:
            async with client:
                pass
        else:
            client.connect()
    assert exc_info.value is error
    if not use_context_manager:
        await client.disconnect()

    mocks.channel.close.assert_awaited_once_with(grace=None)
    _assert_is_disconnected(client)


@pytest.mark.parametrize("use_context_manager", [True, False])
async def test_disconnect_override(
    use_context_manager: bool, mocker: pytest_mock.MockFixture
) -> None:
    """Run subclass cleanup for explicit disconnect and exceptional context exit."""
    calls: list[bool] = []

    class Client(BaseApiClient[object]):
        """Record each call to the cleanup override."""

        async def disconnect(self) -> None:
            calls.append(self.is_connected)
            await super().disconnect()

    channel = mocker.patch("frequenz.client.base.client.parse_grpc_uri").return_value
    channel.close = mock.AsyncMock()
    client = Client(_DEFAULT_SERVER_URL, create_stub=lambda _: object())
    if use_context_manager:
        with pytest.raises(ValueError, match="body failed"):
            async with client:
                raise ValueError("body failed")
    else:
        client.connect()
        await client.disconnect()

    assert calls == [True]
    channel.close.assert_awaited_once_with(grace=None)
    _assert_is_disconnected(client)


@pytest.mark.parametrize("cleanup_fails", [True, False])
@pytest.mark.parametrize("stub_fails", [True, False])
@pytest.mark.parametrize("error", [ValueError("failed"), asyncio.CancelledError()])
async def test_disconnect_override_after_failed_connect(
    error: BaseException,
    stub_fails: bool,
    cleanup_fails: bool,
    mocker: pytest_mock.MockFixture,
) -> None:
    """Close the channel if connecting fails, even if the subclass cleanup fails too."""
    cleanup = mock.AsyncMock(side_effect=OSError("cleanup") if cleanup_fails else None)

    class Client(BaseApiClient[object]):
        """Override `disconnect()` as recommended in its documentation."""

        def connect(self) -> None:
            super().connect()
            raise error

        async def disconnect(self) -> None:
            try:
                await cleanup()
            finally:
                await super().disconnect()

    channel = mocker.patch("frequenz.client.base.client.parse_grpc_uri").return_value
    channel.close = mock.AsyncMock()
    create_stub = mock.MagicMock(side_effect=error if stub_fails else None)
    client = Client(_DEFAULT_SERVER_URL, create_stub=create_stub)

    with pytest.raises(OSError if cleanup_fails else type(error)) as exc_info:
        async with client:
            pass

    assert error in (exc_info.value, exc_info.value.__context__)
    cleanup.assert_awaited_once_with()
    channel.close.assert_awaited_once_with(grace=None)
    _assert_is_disconnected(client)


def _transform_name(transform: bool) -> str:
    return "transform" if transform else "no_transform"


@pytest.fixture
def mock_transform() -> mock.MagicMock:
    """Return a mock transform function."""
    return mock.MagicMock(name="transform", spec=Callable[[int], int], return_value=2)


@pytest.mark.parametrize(
    "method_name",
    [None, "method"],
)
@pytest.mark.parametrize(
    "transform",
    [True, False],
    ids=_transform_name,
)
async def test_call_stub_method_not_connected(
    method_name: str, transform: bool, mock_transform: mock.MagicMock | None
) -> None:
    """Test calling a stub method when the client is not connected."""
    mock_client = mock.MagicMock(name="client", spec=BaseApiClient)
    mock_client.is_connected = False
    mock_client.server_url = "server_url"
    mock_stub_method = mock.AsyncMock(name="stub_method")
    if not transform:
        mock_transform = None

    with pytest.raises(ClientNotConnected) as exc_info:
        _ = await call_stub_method(
            mock_client,
            mock_stub_method,
            transform=mock_transform,
            method_name=method_name,
        )
    mock_stub_method.assert_not_called()
    assert exc_info.value.server_url == "server_url"
    assert exc_info.value.operation == (
        method_name or "test_call_stub_method_not_connected"
    )
    if mock_transform:
        mock_transform.assert_not_called()


@pytest.mark.parametrize(
    "method_name",
    [None, "method"],
)
@pytest.mark.parametrize(
    "transform",
    [True, False],
    ids=_transform_name,
)
async def test_call_stub_method_exception(
    method_name: str,
    transform: bool,
    mock_transform: mock.MagicMock | None,
) -> None:
    """Test calling a stub method that raises an exception."""
    mock_client = mock.MagicMock(name="client", spec=BaseApiClient)
    mock_client.is_connected = True
    mock_client.server_url = "server_url"
    exception = grpc.aio.AioRpcError(
        grpc.StatusCode.UNKNOWN,
        mock.MagicMock(name="initial_metadata"),
        mock.MagicMock(name="trailing_metadata"),
        "details",
        "debug_error_string",
    )
    mock_stub_method = mock.MagicMock(name="stub_method", side_effect=exception)
    if not transform:
        mock_transform = None

    with pytest.raises(UnknownError) as exc_info:
        _ = await call_stub_method(
            mock_client,
            mock_stub_method,
            transform=mock_transform,
            method_name=method_name,
        )
    mock_stub_method.assert_called_once_with()
    assert exc_info.value.server_url == "server_url"
    assert exc_info.value.operation == (
        method_name or "test_call_stub_method_exception"
    )
    assert exc_info.value.__cause__ is exception
    assert exc_info.value.grpc_error is exception
    if mock_transform:
        mock_transform.assert_not_called()


@pytest.mark.parametrize(
    "method_name",
    [None, "method"],
)
@pytest.mark.parametrize(
    "transform",
    [True, False],
    ids=_transform_name,
)
async def test_call_stub_method_success(
    method_name: str,
    transform: bool,
    mock_transform: mock.MagicMock | None,
) -> None:
    """Test calling a stub method that succeeds."""
    mock_client = mock.MagicMock(name="client", spec=BaseApiClient)
    mock_client.is_connected = True
    mock_client.server_url = "server_url"
    mock_stub_method = mock.AsyncMock(name="stub_method", return_value=1)
    if not transform:
        mock_transform = None

    response = await call_stub_method(
        mock_client,
        mock_stub_method,
        transform=mock_transform,
        method_name=method_name,
    )

    mock_stub_method.assert_called_once_with()
    assert response == (2 if transform else 1)
    if mock_transform:
        mock_transform.assert_called_once_with(1)


async def test_create_interceptors(mocker: pytest_mock.MockFixture) -> None:
    """Test that connecting creates the interceptors as expected."""
    url = "grpc://localhost:2355?keep_alive=0"
    client, mocks = create_client_with_mocks(
        mocker,
        server_url=url,
        auth_key="hunter2",
        sign_secret="password1245",
    )
    client.connect()

    mocks.parse_grpc_uri.assert_called_once_with(
        url, [mock.ANY, mock.ANY, mock.ANY, mock.ANY], defaults=ChannelOptions()
    )
    args, _ = mocks.parse_grpc_uri.call_args
    interceptors = args[1]
    for interceptor in interceptors:
        assert isinstance(interceptor, grpc.aio.ClientInterceptor)
