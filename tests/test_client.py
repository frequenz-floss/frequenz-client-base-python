# License: MIT
# Copyright © 2024 Frequenz Energy-as-a-Service GmbH

"""Tests for the BaseApiClient class."""

import gc
import inspect
import re
import warnings
import weakref
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any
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


@contextmanager
def _asserting_no_deprecations() -> Iterator[None]:
    """Fail if the block raises a deprecation warning."""
    with warnings.catch_warnings():
        warnings.simplefilter("error", DeprecationWarning)
        yield


def _class_pattern(cls: type[Any]) -> str:
    """Return a pattern matching how warnings mention a class of this module."""
    return re.escape(f"{__name__}.{cls.__qualname__} ({__file__})")


def _auto_connect_name(auto_connect: bool) -> str:
    return f"{auto_connect=}"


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
    auto_connect: bool = True,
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
    kwargs: dict[str, Any] = {}
    if not auto_connect:
        kwargs["connect"] = False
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


@pytest.mark.parametrize("auto_connect", [True, False], ids=_auto_connect_name)
def test_base_api_client_init(
    auto_connect: bool,
    mocker: pytest_mock.MockFixture,
) -> None:
    """Test initializing the BaseApiClient."""
    client, mocks = create_client_with_mocks(mocker, auto_connect=auto_connect)
    assert client.server_url == _DEFAULT_SERVER_URL
    if auto_connect:
        mocks.parse_grpc_uri.assert_called_once_with(
            client.server_url,
            [],
            defaults=ChannelOptions(),
        )
        assert client.channel is mocks.channel
        assert client._stub is mocks.stub  # pylint: disable=protected-access
        assert client.is_connected
        mocks.create_stub.assert_called_once_with(mocks.channel)
    else:
        _assert_is_disconnected(client)
        mocks.parse_grpc_uri.assert_not_called()
        mocks.create_stub.assert_not_called()


def test_base_api_client_init_with_channel_defaults(
    mocker: pytest_mock.MockFixture,
) -> None:
    """Test initializing the BaseApiClient with channel defaults."""
    channel_defaults = ChannelOptions(ssl=SslOptions(enabled=False))
    client, mocks = create_client_with_mocks(mocker, channel_defaults=channel_defaults)
    assert client.server_url == _DEFAULT_SERVER_URL
    mocks.parse_grpc_uri.assert_called_once_with(
        client.server_url,
        [],
        defaults=channel_defaults,
    )
    assert client.channel is mocks.channel
    assert client._stub is mocks.stub  # pylint: disable=protected-access
    assert client.is_connected
    mocks.create_stub.assert_called_once_with(mocks.channel)


@pytest.mark.parametrize(
    "new_server_url", [None, _DEFAULT_SERVER_URL, "grpc://localhost:50051"]
)
@pytest.mark.parametrize("auto_connect", [True, False], ids=_auto_connect_name)
def test_base_api_client_connect(
    new_server_url: str | None,
    auto_connect: bool,
    mocker: pytest_mock.MockFixture,
) -> None:
    """Test connecting the BaseApiClient."""
    client, mocks = create_client_with_mocks(mocker, auto_connect=auto_connect)
    # We want to check only what happens when we call connect, so we reset the mocks
    # that were called during initialization
    mocks.parse_grpc_uri.reset_mock()
    mocks.create_stub.reset_mock()

    with pytest.deprecated_call(match="Passing settings to .* is deprecated"):
        client.connect(new_server_url)

    assert client.channel is mocks.channel
    assert client._stub is mocks.stub  # pylint: disable=protected-access
    assert client.is_connected

    same_url = new_server_url is None or new_server_url == _DEFAULT_SERVER_URL

    if same_url:
        assert client.server_url == _DEFAULT_SERVER_URL
    else:
        assert client.server_url == new_server_url

    # If we were previously connected and the URL didn't change, the client should not
    # reconnect
    if auto_connect and same_url:
        mocks.parse_grpc_uri.assert_not_called()
        mocks.create_stub.assert_not_called()
    else:
        mocks.parse_grpc_uri.assert_called_once_with(
            client.server_url,
            [],
            defaults=ChannelOptions(),
        )
        mocks.create_stub.assert_called_once_with(mocks.channel)


async def test_base_api_client_disconnect(mocker: pytest_mock.MockFixture) -> None:
    """Test disconnecting the BaseApiClient."""
    client, mocks = create_client_with_mocks(mocker, auto_connect=True)

    await client.disconnect()

    mocks.channel.__aexit__.assert_called_once_with(None, None, None)
    assert client.server_url == _DEFAULT_SERVER_URL
    _assert_is_disconnected(client)


@pytest.mark.parametrize("auto_connect", [True, False], ids=_auto_connect_name)
async def test_base_api_client_async_context_manager(
    auto_connect: bool,
    mocker: pytest_mock.MockFixture,
) -> None:
    """Test using the BaseApiClient as an async context manager."""
    client, mocks = create_client_with_mocks(mocker, auto_connect=auto_connect)
    # We want to check only what happens when we enter the context manager, so we reset
    # the mocks that were called during initialization
    mocks.parse_grpc_uri.reset_mock()
    mocks.create_stub.reset_mock()

    async with client:
        assert client.channel is mocks.channel
        assert client._stub is mocks.stub  # pylint: disable=protected-access
        assert client.is_connected
        mocks.channel.__aexit__.assert_not_called()
        # If we were previously connected, the client should not reconnect when entering
        # the context manager
        if auto_connect:
            mocks.parse_grpc_uri.assert_not_called()
            mocks.create_stub.assert_not_called()
        else:
            mocks.parse_grpc_uri.assert_called_once_with(
                client.server_url,
                [],
                defaults=ChannelOptions(),
            )
            mocks.create_stub.assert_called_once_with(mocks.channel)

    mocks.channel.__aexit__.assert_called_once_with(None, None, None)
    assert client.server_url == _DEFAULT_SERVER_URL
    _assert_is_disconnected(client)


@pytest.mark.parametrize("connect", [True, False])
def test_connect_argument_is_deprecated(
    connect: bool, mocker: pytest_mock.MockFixture
) -> None:
    """Warn at the caller and keep honoring the argument."""
    mocker.patch("frequenz.client.base.client.parse_grpc_uri")
    with pytest.deprecated_call(match="The argument connect in .*") as record:
        client = BaseApiClient(_DEFAULT_SERVER_URL, mock.MagicMock(), connect=connect)

    assert [warning.filename for warning in record] == [__file__]
    assert client.is_connected is connect


@pytest.mark.parametrize("attribute", ["channel", "_stub"])
def test_implicit_connection_is_deprecated(
    attribute: str, mocker: pytest_mock.MockFixture
) -> None:
    """Warn once, at the caller, if the client is used without connecting it."""
    client, mocks = create_client_with_mocks(mocker)
    with pytest.deprecated_call(match="The automatic connection in .*") as record:
        assert getattr(client, attribute) is getattr(mocks, attribute.strip("_"))

    assert [warning.filename for warning in record] == [__file__]
    with _asserting_no_deprecations():
        getattr(client, attribute)


def test_stub_can_be_patched(mocker: pytest_mock.MockFixture) -> None:
    """Restore the original stub after patching it."""
    client, mocks = create_client_with_mocks(mocker)
    client.connect()
    fake = mock.MagicMock()
    with mock.patch.object(client, "_stub", fake):
        assert client._stub is fake  # pylint: disable=protected-access
    assert client._stub is mocks.stub  # pylint: disable=protected-access


async def test_guarded_connect_is_not_deprecated(
    mocker: pytest_mock.MockFixture,
) -> None:
    """Don't warn in a context manager if `connect()` is overridden."""
    mocker.patch("frequenz.client.base.client.parse_grpc_uri")

    class _Client(BaseApiClient[mock.MagicMock]):
        def connect(self, *args: Any, **kwargs: Any) -> None:
            if not self.is_connected:
                super().connect(*args, **kwargs)

    with _asserting_no_deprecations():
        async with _Client(_DEFAULT_SERVER_URL, mock.MagicMock()) as client:
            assert client._stub is not None  # pylint: disable=protected-access


class _Application:
    """An application that creates a client in its constructor."""

    def __init__(self) -> None:
        """Create a client."""
        self.client = _CleanupClient()
        self.creation_line = inspect.getsourcelines(_Application.__init__)[1] + 2


class _Value:
    """A value that supports weak references."""


def test_implicit_connection_warning_mentions_the_client(
    mocker: pytest_mock.MockFixture,
) -> None:
    """Mention the client and its creation, as the warning might point to a library."""
    mocker.patch("frequenz.client.base.client.parse_grpc_uri")
    app = _Application()
    place = re.escape(f" created at {__file__}:{app.creation_line}.")
    with pytest.deprecated_call(match=_class_pattern(_CleanupClient) + place):
        _ = app.client.channel


def test_creating_a_client_keeps_no_variables_alive(
    mocker: pytest_mock.MockFixture,
) -> None:
    """Let the function creating a client delete its variables."""
    mocker.patch("frequenz.client.base.client.parse_grpc_uri")

    def create(value: _Value) -> tuple[_CleanupClient, bool]:
        reference = weakref.ref(value)
        client = _CleanupClient()
        del value
        gc.collect()
        return client, reference() is None

    _, is_deleted = create(_Value())
    assert is_deleted


async def test_explicit_connection_is_not_deprecated(
    mocker: pytest_mock.MockFixture,
) -> None:
    """Don't warn if the client is connected before using it."""
    with _asserting_no_deprecations():
        client, mocks = create_client_with_mocks(mocker)
        client.connect()
        assert client.channel is mocks.channel
        assert client._stub is mocks.stub  # pylint: disable=protected-access
        await client.disconnect()

        client, mocks = create_client_with_mocks(mocker)
        async with client:
            assert client.channel is mocks.channel
            assert client._stub is mocks.stub  # pylint: disable=protected-access


@pytest.mark.parametrize("credential", ["auth_key", "sign_secret"])
@pytest.mark.parametrize("value", ["new", None])
def test_connect_with_credentials_is_deprecated(
    credential: str, value: str | None, mocker: pytest_mock.MockFixture
) -> None:
    """Warn at the caller and apply the credentials."""
    client, mocks = create_client_with_mocks(mocker, auth_key="old", sign_secret="old")
    with pytest.deprecated_call(match="Passing settings to .* is deprecated") as record:
        client.connect(**{credential: value})

    assert [warning.filename for warning in record] == [__file__]
    assert mocks.parse_grpc_uri.call_count == 2
    _, interceptors = mocks.parse_grpc_uri.call_args.args
    assert len(interceptors) == (2 if value is None else 4)


@pytest.mark.parametrize(
    "kwargs", [{"server_url": None}, {"auth_key": ...}, {"sign_secret": ...}]
)
def test_connect_with_default_arguments_is_deprecated(
    kwargs: dict[str, Any], mocker: pytest_mock.MockFixture
) -> None:
    """Warn about arguments that don't change anything, as they will be removed too."""
    client, mocks = create_client_with_mocks(mocker)
    with pytest.deprecated_call(match="Passing settings to .* is deprecated"):
        client.connect(**kwargs)
    assert mocks.parse_grpc_uri.call_count == 1


def test_constructor_passes_settings_to_overridden_connect(
    mocker: pytest_mock.MockFixture,
) -> None:
    """Keep passing the settings to overrides, without warning."""
    mocker.patch("frequenz.client.base.client.parse_grpc_uri")
    calls: list[dict[str, Any]] = []

    class _Client(BaseApiClient[mock.MagicMock]):
        def connect(self, server_url: str | None = None, **kwargs: Any) -> None:
            calls.append({"server_url": server_url, **kwargs})
            super().connect(server_url, **kwargs)

    with _asserting_no_deprecations():
        client = _Client(_DEFAULT_SERVER_URL, mock.MagicMock(), auth_key="key")
    assert client.is_connected
    assert calls == [
        {"server_url": _DEFAULT_SERVER_URL, "auth_key": "key", "sign_secret": None}
    ]


@pytest.mark.parametrize("use_context_manager", [True, False])
async def test_reconnect_is_deprecated(
    use_context_manager: bool, mocker: pytest_mock.MockFixture
) -> None:
    """Warn once at the caller and reconnect."""
    client, _ = create_client_with_mocks(mocker)
    await client.disconnect()

    with pytest.deprecated_call(
        match=r"Create a new .*\.BaseApiClient \(.*client\.py\)"
    ) as record:
        if use_context_manager:
            await client.__aenter__()  # pylint: disable=unnecessary-dunder-call
        else:
            client.connect()

    assert [warning.filename for warning in record] == [__file__]
    assert client.is_connected


class _CleanupClient(BaseApiClient[mock.MagicMock]):
    """A client that records its cleanups."""

    def __init__(self) -> None:
        """Create a client."""
        super().__init__(_DEFAULT_SERVER_URL, mock.MagicMock())
        self.cleanups: list[str] = []


class _AexitClient(_CleanupClient):
    """A client that only overrides `__aexit__()`."""

    async def __aexit__(self, *args: Any) -> bool | None:
        """Clean up and disconnect."""
        self.cleanups.append("aexit")
        return await super().__aexit__(*args)


class _LoggingClient(_AexitClient):
    """A client that inherits the cleanup and overrides `disconnect()`."""

    async def disconnect(self) -> None:
        """Record the call and disconnect."""
        self.cleanups.append("disconnect")
        await super().disconnect()


class _MigratedClient(_CleanupClient):
    """A client that cleans up in both methods."""

    async def disconnect(self) -> None:
        """Clean up and disconnect."""
        self.cleanups.append("disconnect")
        await super().disconnect()

    async def __aexit__(self, *args: Any) -> bool | None:
        """Clean up and disconnect."""
        self.cleanups.append("aexit")
        return await super().__aexit__(*args)


class _DelegatingClient(_CleanupClient):
    """A client whose `disconnect()` calls the base `__aexit__()`."""

    async def disconnect(self) -> None:
        """Disconnect."""
        self.cleanups.append("disconnect")
        await super().__aexit__(None, None, None)


@pytest.mark.parametrize(
    "client_class, on_disconnect, on_exit, warns",
    [
        (_AexitClient, ["aexit"], ["aexit"], True),
        (_LoggingClient, ["disconnect", "aexit"], ["aexit"], True),
        (_MigratedClient, ["disconnect", "aexit"], ["aexit"], False),
        (_DelegatingClient, ["disconnect"], [], False),
    ],
)
async def test_cleanup_in_subclasses(
    client_class: type[_CleanupClient],
    on_disconnect: list[str],
    on_exit: list[str],
    warns: bool,
    mocker: pytest_mock.MockFixture,
) -> None:
    """Keep calling the same overrides, and warn if the cleanup will be lost."""
    channel = mock.MagicMock(name="channel", spec=grpc.aio.Channel)
    mocker.patch("frequenz.client.base.client.parse_grpc_uri", return_value=channel)

    client = client_class()
    with _asserting_no_deprecations():
        async with client:
            pass
    assert client.cleanups == on_exit
    assert not client.is_connected

    client = client_class()
    if warns:
        with pytest.deprecated_call(match=_class_pattern(_AexitClient)) as record:
            await client.disconnect()
        assert [warning.filename for warning in record] == [__file__]
    else:
        with _asserting_no_deprecations():
            await client.disconnect()
    assert client.cleanups == on_disconnect
    assert not client.is_connected
    assert channel.__aexit__.await_count == 2


async def test_disconnect_if_the_warning_is_an_error(
    mocker: pytest_mock.MockFixture,
) -> None:
    """Clean up and disconnect even if the deprecation warning is raised."""
    channel = mock.MagicMock(name="channel", spec=grpc.aio.Channel)
    mocker.patch("frequenz.client.base.client.parse_grpc_uri", return_value=channel)
    client = _AexitClient()

    with _asserting_no_deprecations(), pytest.raises(DeprecationWarning):
        await client.disconnect()

    assert client.cleanups == ["aexit"]
    assert not client.is_connected
    channel.__aexit__.assert_awaited_once_with(None, None, None)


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
    """Test that the client constructor creates the interceptors as expected."""
    url = "grpc://localhost:2355?keep_alive=0"
    _, mocks = create_client_with_mocks(
        mocker,
        auto_connect=True,
        server_url=url,
        auth_key="hunter2",
        sign_secret="password1245",
    )

    mocks.parse_grpc_uri.assert_called_once_with(
        url, [mock.ANY, mock.ANY, mock.ANY, mock.ANY], defaults=ChannelOptions()
    )
    args, _ = mocks.parse_grpc_uri.call_args
    interceptors = args[1]
    for interceptor in interceptors:
        assert isinstance(interceptor, grpc.aio.ClientInterceptor)
