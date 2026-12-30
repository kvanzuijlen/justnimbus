from __future__ import annotations

import asyncio
from collections.abc import Callable
import inspect
import logging
import math
import random
import ssl
import time
from types import TracebackType
from typing import Any, TypeVar

import aiomqtt

from justnimbus.exceptions import JustNimbusConnectionError
from justnimbus.model import (
    DEFAULT_TOPIC_PREFIX,
    MAX_MQTT_PAYLOAD_BYTES,
    JustNimbusLocalModel,
    normalize_topic_prefix,
    validate_max_payload_bytes,
)

_LOGGER = logging.getLogger(__name__)

DEFAULT_MQTT_PORT = 1883
DEFAULT_KEEPALIVE = 60
DEFAULT_TIMEOUT = 10.0
DEFAULT_RECONNECT_INTERVAL = 1.0
DEFAULT_MAX_RECONNECT_INTERVAL = 60.0
DEFAULT_MAX_QUEUED_INCOMING_MESSAGES = 1000
MIN_STABLE_CONNECTION_SECONDS = 30.0
MAX_KEEPALIVE = 65535

StateCallback = Callable[[JustNimbusLocalModel], None]
ConnectionCallback = Callable[[bool], None]
_CallbackT = TypeVar("_CallbackT", bound=Callable[..., None])


def _validate_positive_finite(name: str, value: float) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a positive number")
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be > 0 and finite")
    return float(value)


def _validate_int(
    name: str,
    value: Any,
    *,
    min_value: int,
    max_value: int | None = None,
) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{name} must be an integer")
    if value < min_value or (max_value is not None and value > max_value):
        bounds = (
            f"between {min_value} and {max_value}"
            if max_value is not None
            else f">= {min_value}"
        )
        raise ValueError(f"{name} must be {bounds}")
    return value


def _validate_optional_str(
    name: str,
    value: Any,
    *,
    allow_empty: bool = False,
) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or "\x00" in value or (not allow_empty and not value):
        req = "a string" if allow_empty else "a non-empty string"
        raise ValueError(f"{name} must be {req} without NUL bytes")
    return value


def _validate_sync_callback(callback: Any) -> None:
    if not callable(callback):
        raise TypeError("callback must be callable")
    if inspect.iscoroutinefunction(callback) or inspect.iscoroutinefunction(
        getattr(callback, "__call__", None)
    ):
        raise TypeError("callback must be a synchronous function")


def _format_error(err: BaseException) -> str:
    raw = (
        str(err) or "timed out"
        if isinstance(err, asyncio.TimeoutError)
        else str(err) or type(err).__name__
    )
    return "".join(" " if ord(ch) < 32 or ord(ch) == 127 else ch for ch in raw)


def _check_suback(result: Any) -> None:
    if result is None:
        return
    codes = result if isinstance(result, (list, tuple)) else (result,)
    for rc in codes:
        if getattr(rc, "is_failure", False) or (isinstance(rc, int) and rc >= 0x80):
            raise JustNimbusConnectionError(f"MQTT subscription rejected by broker: {rc}")


class JustNimbusLocalClient:
    """Async MQTT push client for the JustNimbus local broker.

    State snapshots are retained across automatic reconnects while the client
    remains started, and reset to an empty ``JustNimbusLocalModel`` on explicit
    ``disconnect()`` or an aborted ``connect()``.
    """

    def __init__(
        self,
        host: str,
        port: int = DEFAULT_MQTT_PORT,
        *,
        username: str | None = None,
        password: str | None = None,
        tls_context: ssl.SSLContext | None = None,
        keepalive: int = DEFAULT_KEEPALIVE,
        timeout: float = DEFAULT_TIMEOUT,
        reconnect_interval: float = DEFAULT_RECONNECT_INTERVAL,
        max_reconnect_interval: float = DEFAULT_MAX_RECONNECT_INTERVAL,
        topic_prefix: str = DEFAULT_TOPIC_PREFIX,
        client_id: str | None = None,
        max_queued_incoming_messages: int = DEFAULT_MAX_QUEUED_INCOMING_MESSAGES,
        max_payload_bytes: int = MAX_MQTT_PAYLOAD_BYTES,
    ) -> None:
        """Initialize the local MQTT client.

        ``max_queued_incoming_messages`` bounds the internal ``aiomqtt`` queue
        (passing ``0`` configures an unbounded queue). ``max_payload_bytes`` is
        enforced post-receive before decoding payloads into state.
        """
        if not isinstance(host, str):
            raise ValueError("host must be a non-empty string")
        stripped_host = host.strip()
        if not stripped_host or any(
            ch.isspace() or ord(ch) < 32 or ord(ch) == 127 for ch in stripped_host
        ):
            raise ValueError("host must be a non-empty string without control characters")

        validated_port = _validate_int("port", port, min_value=1, max_value=65535)
        validated_username = _validate_optional_str("username", username)
        validated_password = _validate_optional_str(
            "password", password, allow_empty=True
        )
        if validated_password is not None and validated_username is None:
            raise ValueError("password cannot be set without username")
        validated_client_id = _validate_optional_str("client_id", client_id)
        if tls_context is not None and not isinstance(tls_context, ssl.SSLContext):
            raise TypeError("tls_context must be an ssl.SSLContext or None")
        validated_keepalive = _validate_int(
            "keepalive", keepalive, min_value=0, max_value=MAX_KEEPALIVE
        )
        validated_max_queue = _validate_int(
            "max_queued_incoming_messages",
            max_queued_incoming_messages,
            min_value=0,
        )
        validated_max_payload = validate_max_payload_bytes(max_payload_bytes)
        validated_timeout = _validate_positive_finite("timeout", timeout)
        validated_reconnect = _validate_positive_finite(
            "reconnect_interval", reconnect_interval
        )
        validated_max_reconnect = _validate_positive_finite(
            "max_reconnect_interval", max_reconnect_interval
        )
        if validated_max_reconnect < validated_reconnect:
            raise ValueError("max_reconnect_interval must be >= reconnect_interval")

        if validated_password is not None and tls_context is None:
            _LOGGER.warning(
                "MQTT password configured without tls_context; "
                "credentials will be transmitted in cleartext"
            )

        self._host = stripped_host
        self._port = validated_port
        self._username = validated_username
        self._password = validated_password
        self._tls_context = tls_context
        self._keepalive = validated_keepalive
        self._timeout = validated_timeout
        self._reconnect_interval = validated_reconnect
        self._max_reconnect_interval = validated_max_reconnect
        self._topic_prefix = normalize_topic_prefix(topic_prefix)
        self._client_id = validated_client_id
        self._max_queued_incoming_messages = validated_max_queue
        self._max_payload_bytes = validated_max_payload

        self._state = JustNimbusLocalModel()
        self._connected = False
        self._closing = False
        self._disconnect_epoch = 0
        self._task: asyncio.Task[None] | None = None
        self._lifecycle_lock: asyncio.Lock | None = None
        self._lifecycle_lock_loop: asyncio.AbstractEventLoop | None = None
        self._listeners: dict[object, StateCallback] = {}
        self._connection_listeners: dict[object, ConnectionCallback] = {}
        self._clock: Callable[[], float] = time.monotonic
        self._session_connected_at: float | None = None

    def _aborted_error(self) -> JustNimbusConnectionError:
        return JustNimbusConnectionError(
            f"Connection to JustNimbus MQTT broker at "
            f"{self._host}:{self._port} aborted"
        )

    def _connect_error(self, err: BaseException) -> JustNimbusConnectionError:
        conn_err = JustNimbusConnectionError(
            f"Failed to connect to JustNimbus MQTT broker at "
            f"{self._host}:{self._port}: {_format_error(err)}"
        )
        conn_err.__cause__ = err
        return conn_err

    def _get_lifecycle_lock(self) -> asyncio.Lock:
        loop = asyncio.get_running_loop()
        if self._lifecycle_lock is not None and self._lifecycle_lock_loop is not loop:
            if self._task is not None and not self._task.done():
                raise RuntimeError(
                    "JustNimbusLocalClient cannot be controlled from a different "
                    "event loop while active"
                )
            self._lifecycle_lock = None
        if self._lifecycle_lock is None:
            self._lifecycle_lock = asyncio.Lock()
            self._lifecycle_lock_loop = loop
        return self._lifecycle_lock

    @property
    def host(self) -> str:
        """Return the broker host."""
        return self._host

    @property
    def port(self) -> int:
        """Return the broker port."""
        return self._port

    @property
    def connected(self) -> bool:
        """Return True if currently connected to the MQTT broker."""
        return self._connected

    @property
    def state(self) -> JustNimbusLocalModel:
        """Return the current immutable device state snapshot."""
        return self._state

    @staticmethod
    def _register_listener(
        registry: dict[object, _CallbackT], callback: _CallbackT
    ) -> Callable[[], None]:
        _validate_sync_callback(callback)
        token = object()
        registry[token] = callback

        def _remove() -> None:
            registry.pop(token, None)

        return _remove

    @staticmethod
    def _notify_listeners(
        registry: dict[object, Callable[[Any], None]],
        value: Any,
        label: str,
    ) -> None:
        for callback in list(registry.values()):
            try:
                callback(value)
            except Exception:  # noqa: BLE001 - isolate caller callback errors from MQTT loop
                _LOGGER.exception("Error in JustNimbus %s listener", label)

    def add_listener(self, callback: StateCallback) -> Callable[[], None]:
        """Register a synchronous, non-blocking callback for state changes.

        Returns an idempotent callable that unregisters this registration.
        """
        return self._register_listener(self._listeners, callback)

    def add_connection_listener(
        self, callback: ConnectionCallback
    ) -> Callable[[], None]:
        """Register a synchronous, non-blocking callback for connection changes.

        Returns an idempotent callable that unregisters this registration.
        """
        return self._register_listener(self._connection_listeners, callback)

    def _create_mqtt_client(
        self,
        *,
        timeout: float | None = None,
        use_client_id: bool = True,
    ) -> aiomqtt.Client:
        return aiomqtt.Client(
            hostname=self._host,
            port=self._port,
            username=self._username,
            password=self._password,
            tls_context=self._tls_context,
            keepalive=self._keepalive,
            timeout=self._timeout if timeout is None else timeout,
            identifier=self._client_id if use_client_id else None,
            max_queued_incoming_messages=self._max_queued_incoming_messages,
        )

    async def validate_connection(
        self,
        *,
        timeout: float | None = None,
        wait_for_message: bool = True,
    ) -> JustNimbusLocalModel:
        """Validate connectivity to the JustNimbus MQTT broker.

        Uses an ephemeral client identifier so probing does not collide with
        an active session. When ``wait_for_message`` is True, waits for at
        least one recognized JustNimbus topic message.

        Raises ``JustNimbusConnectionError`` if connecting or validation fails.
        """
        effective_timeout = (
            self._timeout
            if timeout is None
            else _validate_positive_finite("timeout", timeout)
        )

        async def _probe() -> JustNimbusLocalModel:
            async with self._create_mqtt_client(
                timeout=effective_timeout,
                use_client_id=False,
            ) as client:
                suback = await client.subscribe(f"{self._topic_prefix}/#")
                _check_suback(suback)
                if not wait_for_message:
                    return JustNimbusLocalModel()
                async for message in client.messages:
                    snapshot = JustNimbusLocalModel.from_message(
                        str(message.topic),
                        message.payload,
                        topic_prefix=self._topic_prefix,
                        max_payload_bytes=self._max_payload_bytes,
                    )
                    if snapshot is not None:
                        return snapshot
            raise JustNimbusConnectionError(
                f"Connection to {self._host}:{self._port} closed before receiving a message"
            )

        try:
            return await asyncio.wait_for(_probe(), timeout=effective_timeout)
        except JustNimbusConnectionError:
            raise
        except (aiomqtt.MqttError, OSError, asyncio.TimeoutError) as err:
            raise self._connect_error(err) from err

    async def connect(self, *, timeout: float | None = None) -> None:
        """Connect to the broker and start listening for state updates.

        Enforces ``timeout`` (defaulting to the client's ``timeout``) for the
        broker connection handshake after acquiring the lifecycle lock, and
        raises ``JustNimbusConnectionError`` on connection, timeout, or
        concurrent disconnect abort. Once started, subsequent calls while the
        background listener is active (including during automatic reconnect
        backoff) are no-ops until ``disconnect()`` is called.
        """
        effective_timeout = (
            self._timeout
            if timeout is None
            else _validate_positive_finite("timeout", timeout)
        )
        epoch = self._disconnect_epoch

        async with self._get_lifecycle_lock():
            if self._disconnect_epoch != epoch:
                raise self._aborted_error()
            if self._task is not None:
                if not self._task.done() and not self._closing:
                    return
                await self._cancel_task()
                if self._disconnect_epoch != epoch:
                    raise self._aborted_error()

            self._closing = False
            initial_ready: asyncio.Future[None] = (
                asyncio.get_running_loop().create_future()
            )
            task = asyncio.create_task(
                self._listen_loop(initial_ready, initial_timeout=effective_timeout),
                name=f"justnimbus-mqtt-{self._host}:{self._port}",
            )

            def _on_task_done(_: asyncio.Task[None]) -> None:
                if not initial_ready.done():
                    initial_ready.set_exception(self._aborted_error())

            task.add_done_callback(_on_task_done)
            self._task = task

            try:
                await asyncio.wait_for(
                    asyncio.shield(initial_ready), timeout=effective_timeout
                )
            except BaseException as err:
                if not initial_ready.done():
                    initial_ready.cancel()
                elif not initial_ready.cancelled():
                    initial_ready.exception()
                await self._cancel_task()
                if isinstance(err, asyncio.TimeoutError):
                    raise JustNimbusConnectionError(
                        f"Timed out connecting to JustNimbus MQTT broker at "
                        f"{self._host}:{self._port}"
                    ) from err
                raise

    async def disconnect(self) -> None:
        """Stop listening, disconnect from the broker, and reset cached state."""
        lock = self._get_lifecycle_lock()
        self._disconnect_epoch += 1
        self._closing = True
        in_flight = self._task
        if in_flight is not None:
            in_flight.cancel()

        async with lock:
            await self._cancel_task()

    async def _cancel_task(self) -> None:
        self._closing = True
        task = self._task
        if task is None:
            self._state = JustNimbusLocalModel()
            self._set_connected(False)
            return

        task.cancel()
        try:
            await asyncio.wait((task,))
        finally:
            if task.done():
                if not task.cancelled():
                    exc = task.exception()
                    if exc is not None:
                        _LOGGER.debug(
                            "Ignoring background task error during disconnect",
                            exc_info=exc,
                        )
                self._task = None
                self._state = JustNimbusLocalModel()
                self._set_connected(False)

    async def __aenter__(self) -> JustNimbusLocalClient:
        await self.connect()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        await self.disconnect()

    def _set_connected(self, connected: bool) -> None:
        if self._connected == connected:
            return
        self._connected = connected
        self._notify_listeners(self._connection_listeners, connected, "connection")

    def _handle_message(self, topic: str, payload: Any) -> None:
        new_state = self._state.apply_message(
            topic,
            payload,
            topic_prefix=self._topic_prefix,
            max_payload_bytes=self._max_payload_bytes,
        )
        if new_state is self._state:
            return

        self._state = new_state
        self._notify_listeners(self._listeners, new_state, "state")

    async def _run_session(
        self,
        *,
        timeout: float,
        initial_ready: asyncio.Future[None] | None = None,
    ) -> None:
        self._session_connected_at = None
        async with self._create_mqtt_client(timeout=timeout) as client:
            suback = await client.subscribe(f"{self._topic_prefix}/#")
            _check_suback(suback)
            if self._closing or (
                initial_ready is not None and initial_ready.cancelled()
            ):
                return
            # Restore configured timeout after any connect(timeout=...) override.
            client.timeout = self._timeout
            self._session_connected_at = self._clock()
            self._set_connected(True)
            if initial_ready is not None and not initial_ready.done():
                initial_ready.set_result(None)

            async for message in client.messages:
                self._handle_message(str(message.topic), message.payload)

    async def _listen_loop(
        self,
        initial_ready: asyncio.Future[None],
        *,
        initial_timeout: float,
    ) -> None:
        backoff = self._reconnect_interval
        stable_threshold = min(
            MIN_STABLE_CONNECTION_SECONDS, self._max_reconnect_interval
        )

        try:
            # Phase 1: fail-fast initial connection handshake.
            disconnect_reason = "stream closed"
            try:
                await self._run_session(
                    timeout=initial_timeout,
                    initial_ready=initial_ready,
                )
            except JustNimbusConnectionError as err:
                if self._closing:
                    return
                if not initial_ready.done():
                    initial_ready.set_exception(err)
                    return
                disconnect_reason = _format_error(err)
            except (aiomqtt.MqttError, OSError, asyncio.TimeoutError) as err:
                if self._closing:
                    return
                if not initial_ready.done():
                    initial_ready.set_exception(self._connect_error(err))
                    return
                disconnect_reason = _format_error(err)
            except Exception as err:  # noqa: BLE001 - propagate startup errors and keep reconnect loop alive
                if self._closing:
                    return
                if not initial_ready.done():
                    initial_ready.set_exception(err)
                    return
                _LOGGER.exception(
                    "Unexpected error in JustNimbus MQTT listener for %s:%s",
                    self._host,
                    self._port,
                )
                disconnect_reason = _format_error(err)

            # Phase 2: steady-state reconnect loop after initial connection succeeded.
            while not self._closing:
                self._set_connected(False)
                if (
                    self._session_connected_at is not None
                    and (self._clock() - self._session_connected_at)
                    >= stable_threshold
                ):
                    backoff = self._reconnect_interval

                delay = min(
                    backoff * random.uniform(0.8, 1.2), self._max_reconnect_interval
                )
                _LOGGER.warning(
                    "Lost connection to JustNimbus MQTT broker %s:%s (%s); "
                    "reconnecting in %.1fs",
                    self._host,
                    self._port,
                    disconnect_reason,
                    delay,
                )
                await asyncio.sleep(delay)
                backoff = min(backoff * 2, self._max_reconnect_interval)

                if self._closing:
                    return

                disconnect_reason = "stream closed"
                try:
                    await self._run_session(timeout=self._timeout)
                except (
                    JustNimbusConnectionError,
                    aiomqtt.MqttError,
                    OSError,
                    asyncio.TimeoutError,
                ) as err:
                    if self._closing:
                        return
                    disconnect_reason = _format_error(err)
                except Exception as err:  # noqa: BLE001 - keep reconnect loop alive after unexpected runtime errors
                    if self._closing:
                        return
                    _LOGGER.exception(
                        "Unexpected error in JustNimbus MQTT listener for %s:%s",
                        self._host,
                        self._port,
                    )
                    disconnect_reason = _format_error(err)
        finally:
            self._set_connected(False)
            if self._closing:
                self._state = JustNimbusLocalModel()
