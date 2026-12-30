from __future__ import annotations

import asyncio
from dataclasses import dataclass
import logging
import ssl
import threading
from typing import Any
from unittest.mock import MagicMock, patch

import aiomqtt
import pytest

from justnimbus import (
    JustNimbusConnectionError,
    JustNimbusLocalClient,
    JustNimbusLocalModel,
)
from justnimbus.local import _format_error

_REAL_SLEEP = asyncio.sleep


@dataclass
class FakeMessage:
    topic: str
    payload: bytes | bytearray | memoryview | str | None


@dataclass
class FakeReasonCode:
    is_failure: bool
    name: str = "Granted QoS 0"


class FakeMQTTClient:
    """Scriptable fake aiomqtt.Client for unit tests."""

    def __init__(
        self,
        *,
        messages: list[FakeMessage | Exception] | None = None,
        connect_error: Exception | None = None,
        exit_error: Exception | None = None,
        suback: Any = None,
        block_after_messages: bool = True,
        connect_gate: asyncio.Event | None = None,
        subscribe_gate: asyncio.Event | None = None,
        on_subscribe_enter: asyncio.Event | None = None,
    ) -> None:
        self._messages = list(messages or [])
        self._connect_error = connect_error
        self._exit_error = exit_error
        self._suback = suback
        self._block_after_messages = block_after_messages
        self._connect_gate = connect_gate
        self._subscribe_gate = subscribe_gate
        self._on_subscribe_enter = on_subscribe_enter
        self.subscribed: list[str] = []
        self.timeout: float | None = None

    async def __aenter__(self) -> FakeMQTTClient:
        if self._connect_gate is not None:
            await self._connect_gate.wait()
        if self._connect_error is not None:
            raise self._connect_error
        return self

    async def __aexit__(self, *args: Any) -> None:
        if self._exit_error is not None:
            raise self._exit_error
        return None

    async def subscribe(self, topic: str) -> Any:
        self.subscribed.append(topic)
        if self._on_subscribe_enter is not None:
            self._on_subscribe_enter.set()
        if self._subscribe_gate is not None:
            await self._subscribe_gate.wait()
        return self._suback

    @property
    def messages(self):
        return self._iter_messages()

    async def _iter_messages(self):
        for item in self._messages:
            if isinstance(item, Exception):
                raise item
            yield item
            await _REAL_SLEEP(0)
        if self._block_after_messages:
            await asyncio.Event().wait()


@pytest.mark.parametrize(
    "kwargs",
    [
        {"host": ""},
        {"host": "   "},
        {"host": "192.168.178.100\nforged"},
        {"host": "192.168.178.100\x00"},
        {"host": "192.168.178.100 bad"},
        {"host": 123},
        {"host": "192.168.178.100", "port": 0},
        {"host": "192.168.178.100", "port": 70000},
        {"host": "192.168.178.100", "port": True},
        {"host": "192.168.178.100", "password": "secret"},
        {"host": "192.168.178.100", "username": ""},
        {"host": "192.168.178.100", "username": "alice\x00"},
        {"host": "192.168.178.100", "username": 123},
        {"host": "192.168.178.100", "username": "alice", "password": "bad\x00"},
        {"host": "192.168.178.100", "username": "alice", "password": 123},
        {"host": "192.168.178.100", "client_id": ""},
        {"host": "192.168.178.100", "client_id": "id\x00"},
        {"host": "192.168.178.100", "client_id": 123},
        {"host": "192.168.178.100", "keepalive": -1},
        {"host": "192.168.178.100", "keepalive": 65536},
        {"host": "192.168.178.100", "keepalive": True},
        {"host": "192.168.178.100", "timeout": 0},
        {"host": "192.168.178.100", "timeout": float("nan")},
        {"host": "192.168.178.100", "timeout": True},
        {"host": "192.168.178.100", "reconnect_interval": 0},
        {"host": "192.168.178.100", "reconnect_interval": 10.0, "max_reconnect_interval": 5.0},
        {"host": "192.168.178.100", "topic_prefix": ""},
        {"host": "192.168.178.100", "topic_prefix": "justnimbus/#"},
        {"host": "192.168.178.100", "max_queued_incoming_messages": -1},
        {"host": "192.168.178.100", "max_payload_bytes": 0},
    ],
)
def test_constructor_validation(kwargs: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        JustNimbusLocalClient(**kwargs)


def test_constructor_rejects_invalid_tls_context_and_warns_on_cleartext_password(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with pytest.raises(TypeError):
        JustNimbusLocalClient("192.168.178.100", tls_context=True)  # type: ignore[arg-type]

    with caplog.at_level(logging.WARNING, logger="justnimbus.local"):
        JustNimbusLocalClient("192.168.178.100", username="alice", password="secret")
    assert "cleartext" in caplog.text


def test_format_error_sanitizes_control_chars() -> None:
    assert _format_error(ValueError("line1\r\nline2\x00end")) == "line1  line2 end"
    assert _format_error(asyncio.TimeoutError()) == "timed out"


async def test_real_aiomqtt_client_instantiation_and_timeout_mutation() -> None:
    client = JustNimbusLocalClient("192.168.178.100", timeout=7.5, client_id="jn-test")
    mqtt_client = client._create_mqtt_client(timeout=20.0)
    assert isinstance(mqtt_client, aiomqtt.Client)
    assert mqtt_client.timeout == 20.0
    mqtt_client.timeout = 7.5
    assert mqtt_client.timeout == 7.5


def test_add_listener_rejects_non_callables_and_async_callables() -> None:
    client = JustNimbusLocalClient("192.168.178.100")

    async def bad_state_cb(_: JustNimbusLocalModel) -> None:
        return None

    async def bad_conn_cb(_: bool) -> None:
        return None

    class AsyncCallable:
        async def __call__(self, _: Any) -> None:
            return None

    for bad in (None, 123, bad_state_cb, AsyncCallable()):
        with pytest.raises(TypeError):
            client.add_listener(bad)  # type: ignore[arg-type]

    for bad in (None, 123, bad_conn_cb, AsyncCallable()):
        with pytest.raises(TypeError):
            client.add_connection_listener(bad)  # type: ignore[arg-type]


async def test_invalid_per_call_timeouts_raise() -> None:
    client = JustNimbusLocalClient("192.168.178.100")
    for bad in (0, -1.0, float("nan"), True):
        with pytest.raises(ValueError):
            await client.validate_connection(timeout=bad)  # type: ignore[arg-type]
        with pytest.raises(ValueError):
            await client.connect(timeout=bad)  # type: ignore[arg-type]


async def test_aiomqtt_client_constructor_forwarding_and_connect_timeout_override() -> None:
    tls_ctx = ssl.create_default_context()
    fake = FakeMQTTClient(messages=[FakeMessage("custom/sensor/water/temp", b"12.0")])
    mock_ctor = MagicMock(return_value=fake)

    client = JustNimbusLocalClient(
        " 192.168.178.100 ",
        port=8883,
        username="alice",
        password="secret",
        tls_context=tls_ctx,
        keepalive=30,
        timeout=7.5,
        topic_prefix="custom/",
        client_id="ha-justnimbus",
        max_queued_incoming_messages=250,
    )
    assert client.host == "192.168.178.100"
    assert client.port == 8883

    with patch("justnimbus.local.aiomqtt.Client", mock_ctor):
        model = await client.validate_connection(timeout=3.0)
        assert model.water_temp == 12.0
        mock_ctor.assert_called_once_with(
            hostname="192.168.178.100",
            port=8883,
            username="alice",
            password="secret",
            tls_context=tls_ctx,
            keepalive=30,
            timeout=3.0,
            identifier=None,
            max_queued_incoming_messages=250,
        )
        assert fake.subscribed == ["custom/#"]

        mock_ctor.reset_mock()
        fake2 = FakeMQTTClient(messages=[])
        mock_ctor.return_value = fake2
        await client.connect(timeout=25.0)
        mock_ctor.assert_called_once_with(
            hostname="192.168.178.100",
            port=8883,
            username="alice",
            password="secret",
            tls_context=tls_ctx,
            keepalive=30,
            timeout=25.0,
            identifier="ha-justnimbus",
            max_queued_incoming_messages=250,
        )
        assert fake2.timeout == 7.5
        await client.disconnect()


@pytest.mark.parametrize(
    "granted_suback",
    [
        [FakeReasonCode(is_failure=False)],
        (0, 1),
        0,
        FakeReasonCode(is_failure=False),
    ],
)
async def test_granted_suback_codes_succeed(granted_suback: Any) -> None:
    fake = FakeMQTTClient(
        suback=granted_suback,
        messages=[FakeMessage("justnimbus/sensor/water/temp", b"11.12")],
    )
    client = JustNimbusLocalClient("192.168.178.100")
    with patch("justnimbus.local.aiomqtt.Client", return_value=fake):
        model = await client.validate_connection(timeout=2.0)
    assert model.water_temp == 11.12


async def test_connect_rejected_suback_raises_connection_error() -> None:
    fake = FakeMQTTClient(suback=[FakeReasonCode(is_failure=True, name="Not authorized")])
    client = JustNimbusLocalClient("192.168.178.100")
    with patch("justnimbus.local.aiomqtt.Client", return_value=fake):
        with pytest.raises(JustNimbusConnectionError, match="rejected"):
            await client.connect()
    assert client.connected is False


async def test_max_payload_bytes_end_to_end() -> None:
    client = JustNimbusLocalClient("192.168.178.100", max_payload_bytes=5)
    fake_probe = FakeMQTTClient(
        messages=[
            FakeMessage("justnimbus/system/status", b"too-long-status"),
            FakeMessage("justnimbus/sensor/water/temp", b"11.5"),
        ]
    )
    with patch("justnimbus.local.aiomqtt.Client", return_value=fake_probe):
        model = await client.validate_connection(timeout=2.0)
    assert model == JustNimbusLocalModel(water_temp=11.5)

    got_ok = asyncio.Event()
    client.add_listener(lambda m: got_ok.set() if m.water_temp == 12.0 else None)
    fake_live = FakeMQTTClient(
        messages=[
            FakeMessage("justnimbus/system/status", b"oversized-payload"),
            FakeMessage("justnimbus/sensor/water/temp", b"12.0"),
        ]
    )
    with patch("justnimbus.local.aiomqtt.Client", return_value=fake_live):
        async with client:
            await asyncio.wait_for(got_ok.wait(), timeout=2.0)
            assert client.state.system_status is None
            assert client.state.water_temp == 12.0


async def test_validate_connection_receives_message() -> None:
    fake = FakeMQTTClient(
        messages=[
            FakeMessage("node-red-keep-alive", b"BEEP!"),
            FakeMessage("justnimbus/sensor/water/temp", b"11.12"),
        ]
    )
    client = JustNimbusLocalClient("192.168.178.100")
    with patch("justnimbus.local.aiomqtt.Client", return_value=fake):
        model = await client.validate_connection(timeout=2.0)

    assert fake.subscribed == ["justnimbus/#"]
    assert model.water_temp == 11.12


async def test_validate_connection_accepts_known_topic_with_nan() -> None:
    fake = FakeMQTTClient(
        messages=[FakeMessage("justnimbus/stats/water/used/24h", b"NaN")]
    )
    client = JustNimbusLocalClient("192.168.178.100")
    with patch("justnimbus.local.aiomqtt.Client", return_value=fake):
        model = await client.validate_connection(timeout=2.0)

    assert model.water_used_24h is None


async def test_validate_connection_without_waiting_for_message() -> None:
    fake = FakeMQTTClient(messages=[])
    client = JustNimbusLocalClient("192.168.178.100")
    with patch("justnimbus.local.aiomqtt.Client", return_value=fake):
        model = await client.validate_connection(timeout=2.0, wait_for_message=False)

    assert isinstance(model, JustNimbusLocalModel)
    assert model.water_temp is None


@pytest.mark.parametrize(
    ("fake_kwargs", "expected_text"),
    [
        ({"connect_error": aiomqtt.MqttError("Connection refused")}, "Connection refused"),
        ({"connect_error": OSError("network unreachable")}, "network unreachable"),
        ({"suback": [FakeReasonCode(is_failure=True, name="Not authorized")]}, "rejected"),
        ({"suback": [0x80]}, "rejected"),
        ({"messages": [], "block_after_messages": False}, "closed before receiving"),
        ({"messages": [], "block_after_messages": True}, "timed out"),
        (
            {
                "messages": [FakeMessage("other/topic", b"1")],
                "block_after_messages": True,
            },
            "timed out",
        ),
    ],
)
async def test_validate_connection_error_paths(
    fake_kwargs: dict[str, Any], expected_text: str
) -> None:
    fake = FakeMQTTClient(**fake_kwargs)
    client = JustNimbusLocalClient("192.168.178.100")
    with patch("justnimbus.local.aiomqtt.Client", return_value=fake):
        with pytest.raises(JustNimbusConnectionError, match=expected_text):
            await client.validate_connection(timeout=0.05)


async def test_connect_initial_failure_preserves_cause_and_propagates_unexpected() -> None:
    client = JustNimbusLocalClient("192.168.178.100")
    root_err = aiomqtt.MqttError("Unreachable")

    with patch(
        "justnimbus.local.aiomqtt.Client",
        return_value=FakeMQTTClient(connect_error=root_err),
    ):
        with pytest.raises(JustNimbusConnectionError) as exc_info:
            await client.connect()
    assert exc_info.value.__cause__ is root_err
    assert client.connected is False

    with patch(
        "justnimbus.local.aiomqtt.Client",
        return_value=FakeMQTTClient(connect_error=RuntimeError("unexpected setup bug")),
    ):
        with pytest.raises(RuntimeError, match="unexpected setup bug"):
            await client.connect()
    assert client.connected is False


async def test_connect_enforces_timeout() -> None:
    never_connects = asyncio.Event()
    fake = FakeMQTTClient(connect_gate=never_connects)
    client = JustNimbusLocalClient("192.168.178.100", timeout=0.05)

    with patch("justnimbus.local.aiomqtt.Client", return_value=fake):
        with pytest.raises(JustNimbusConnectionError, match="Timed out"):
            await client.connect()
    assert client.connected is False
    assert client._task is None


async def test_connect_cancellation_cleans_up_task() -> None:
    never_connects = asyncio.Event()
    fake = FakeMQTTClient(connect_gate=never_connects)
    client = JustNimbusLocalClient("192.168.178.100", timeout=5.0)

    with patch("justnimbus.local.aiomqtt.Client", return_value=fake):
        connect_task = asyncio.create_task(client.connect())
        await _REAL_SLEEP(0)
        connect_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await connect_task

    assert client.connected is False
    assert client._task is None


async def test_disconnect_before_first_task_step_aborts_immediately() -> None:
    fake = FakeMQTTClient(connect_gate=asyncio.Event())
    client = JustNimbusLocalClient("192.168.178.100", timeout=10.0)

    with patch("justnimbus.local.aiomqtt.Client", return_value=fake):
        t_conn = asyncio.create_task(client.connect())
        t_disc = asyncio.create_task(client.disconnect())
        await asyncio.wait_for(t_disc, timeout=1.0)
        with pytest.raises(JustNimbusConnectionError, match="aborted"):
            await asyncio.wait_for(t_conn, timeout=1.0)

    assert client.connected is False
    assert client._task is None


async def test_queued_connect_aborted_by_concurrent_disconnect() -> None:
    gate = asyncio.Event()
    created = 0

    def make_client(**_: Any) -> FakeMQTTClient:
        nonlocal created
        created += 1
        return FakeMQTTClient(connect_gate=gate)

    client = JustNimbusLocalClient("192.168.178.100", timeout=5.0)
    with patch("justnimbus.local.aiomqtt.Client", side_effect=make_client):
        t_conn_1 = asyncio.create_task(client.connect())
        await _REAL_SLEEP(0)
        t_conn_2 = asyncio.create_task(client.connect())
        await _REAL_SLEEP(0)
        t_disc = asyncio.create_task(client.disconnect())

        await asyncio.wait_for(t_disc, timeout=1.0)
        for task in (t_conn_1, t_conn_2):
            with pytest.raises(JustNimbusConnectionError):
                await asyncio.wait_for(task, timeout=1.0)

    assert created == 1
    assert client.connected is False


async def test_disconnect_cancellation_then_reconnect_and_state_reset() -> None:
    in_exit = asyncio.Event()
    exit_gate = asyncio.Event()
    got_initial = asyncio.Event()

    class UncancellableExitFake(FakeMQTTClient):
        async def __aexit__(self, *args: Any) -> None:
            in_exit.set()
            while not exit_gate.is_set():
                try:
                    await exit_gate.wait()
                except asyncio.CancelledError:
                    pass

    client = JustNimbusLocalClient("192.168.178.100")
    client.add_listener(lambda m: got_initial.set() if m.water_temp == 11.0 else None)

    with patch(
        "justnimbus.local.aiomqtt.Client",
        return_value=UncancellableExitFake(
            messages=[FakeMessage("justnimbus/sensor/water/temp", b"11.0")]
        ),
    ):
        await client.connect()
        await asyncio.wait_for(got_initial.wait(), timeout=2.0)
        assert client.state.water_temp == 11.0

        disc_task = asyncio.create_task(client.disconnect())
        await asyncio.wait_for(in_exit.wait(), timeout=2.0)
        disc_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await disc_task

        assert client._task is not None
        assert not client._task.done()

        # Release the dying task and let it finish BEFORE the next connect().
        exit_gate.set()
        await asyncio.wait((client._task,))
        assert client._task.done()
        assert client.state == JustNimbusLocalModel()

        got_reconnected = asyncio.Event()
        client.add_listener(
            lambda m: got_reconnected.set() if m.water_temp == 11.0 else None
        )
        replacement = FakeMQTTClient(
            messages=[FakeMessage("justnimbus/sensor/water/temp", b"11.0")]
        )
        with patch("justnimbus.local.aiomqtt.Client", return_value=replacement):
            await client.connect()
            await asyncio.wait_for(got_reconnected.wait(), timeout=2.0)
            assert client.connected is True
            await client.disconnect()

    assert client._task is None
    assert client.connected is False


async def test_connect_aborted_when_disconnect_arrives_during_prior_teardown() -> None:
    in_exit = asyncio.Event()
    exit_gate = asyncio.Event()

    class UncancellableExitFake(FakeMQTTClient):
        async def __aexit__(self, *args: Any) -> None:
            in_exit.set()
            while not exit_gate.is_set():
                try:
                    await exit_gate.wait()
                except asyncio.CancelledError:
                    pass

    client = JustNimbusLocalClient("192.168.178.100")
    with patch("justnimbus.local.aiomqtt.Client", return_value=UncancellableExitFake()):
        await client.connect()
        disc_1 = asyncio.create_task(client.disconnect())
        await asyncio.wait_for(in_exit.wait(), timeout=2.0)
        disc_1.cancel()
        with pytest.raises(asyncio.CancelledError):
            await disc_1

        # connect() now waits in _cancel_task() for the dying task while disc_2 arrives.
        conn_2 = asyncio.create_task(client.connect())
        await _REAL_SLEEP(0)
        disc_2 = asyncio.create_task(client.disconnect())
        await _REAL_SLEEP(0)
        exit_gate.set()

        await asyncio.wait_for(disc_2, timeout=2.0)
        with pytest.raises(JustNimbusConnectionError, match="aborted"):
            await asyncio.wait_for(conn_2, timeout=2.0)


async def test_no_spurious_connected_flap_when_disconnect_called_during_subscribe() -> None:
    in_subscribe = asyncio.Event()
    release_subscribe = asyncio.Event()
    conn_events: list[bool] = []
    client = JustNimbusLocalClient("192.168.178.100")
    client.add_connection_listener(conn_events.append)

    fake = FakeMQTTClient(
        messages=[],
        on_subscribe_enter=in_subscribe,
        subscribe_gate=release_subscribe,
    )
    with patch("justnimbus.local.aiomqtt.Client", return_value=fake):
        t_conn = asyncio.create_task(client.connect())
        await asyncio.wait_for(in_subscribe.wait(), timeout=2.0)
        t_disc = asyncio.create_task(client.disconnect())
        release_subscribe.set()
        await asyncio.wait_for(t_disc, timeout=2.0)
        with pytest.raises(JustNimbusConnectionError):
            await asyncio.wait_for(t_conn, timeout=2.0)

    assert conn_events == []
    assert client.connected is False


async def test_cross_loop_connect_and_disconnect_raise_without_corrupting_active_session() -> None:
    client = JustNimbusLocalClient("192.168.178.100")
    with patch("justnimbus.local.aiomqtt.Client", return_value=FakeMQTTClient()):
        await client.connect()
        assert client.connected is True

        errors: list[Exception] = []

        def run_from_other_loop() -> None:
            async def _probe() -> None:
                for coro in (client.disconnect(), client.connect()):
                    try:
                        await coro
                    except RuntimeError as err:
                        errors.append(err)

            asyncio.run(_probe())

        thread = threading.Thread(target=run_from_other_loop)
        thread.start()
        thread.join(timeout=5.0)

        assert len(errors) == 2
        assert all("different event loop" in str(e) for e in errors)
        # Active session must remain completely unaffected.
        assert client.connected is True
        assert client._task is not None and not client._task.done()

        await client.disconnect()


async def test_concurrent_connect_opens_single_mqtt_client() -> None:
    gate = asyncio.Event()
    fake = FakeMQTTClient(connect_gate=gate)
    mock_ctor = MagicMock(return_value=fake)
    client = JustNimbusLocalClient("192.168.178.100", timeout=2.0)

    with patch("justnimbus.local.aiomqtt.Client", mock_ctor):
        t1 = asyncio.create_task(client.connect())
        t2 = asyncio.create_task(client.connect())
        await _REAL_SLEEP(0)
        assert not t1.done()
        assert not t2.done()
        gate.set()
        await asyncio.gather(t1, t2)
        assert client.connected is True
        await client.connect()
        assert mock_ctor.call_count == 1
        await client.disconnect()
        await client.disconnect()


async def test_disconnect_does_not_hang_when_aexit_raises_mqtt_error() -> None:
    fake = FakeMQTTClient(
        messages=[],
        exit_error=aiomqtt.MqttError("Operation timed out during DISCONNECT"),
    )
    client = JustNimbusLocalClient("192.168.178.100", reconnect_interval=5.0)

    with patch("justnimbus.local.aiomqtt.Client", return_value=fake):
        await client.connect()
        assert client.connected is True
        await asyncio.wait_for(client.disconnect(), timeout=1.0)

    assert client.connected is False


async def test_push_callbacks_deduplicate_unsubscribe_and_idempotency() -> None:
    release_last = asyncio.Event()
    received: list[JustNimbusLocalModel] = []
    received_dup: list[JustNimbusLocalModel] = []
    conn_events: list[bool] = []
    reached_four = asyncio.Event()
    got_final = asyncio.Event()

    class GatedFake(FakeMQTTClient):
        async def _iter_messages(self):
            for msg in [
                FakeMessage("justnimbus/sensor/water/pressure", b"2.21"),
                FakeMessage("justnimbus/sensor/water/pressure", b"2.21"),
                FakeMessage("justnimbus/sensor/water/temp", b"11.12"),
                FakeMessage("justnimbus/actuator/pump", b"relay.off"),
                FakeMessage("justnimbus/actuator/pump", b"relay.off"),
                FakeMessage("justnimbus/system/status", b" System Just Right!"),
            ]:
                yield msg
                await _REAL_SLEEP(0)
            await release_last.wait()
            yield FakeMessage("justnimbus/sensor/water/pressure", b"2.50")
            await asyncio.Event().wait()

    def on_state(model: JustNimbusLocalModel) -> None:
        received.append(model)
        if model.system_status == "System Just Right!":
            reached_four.set()
        if model.water_pressure == 2.50:
            got_final.set()

    client = JustNimbusLocalClient("192.168.178.100")
    unsub_state_1 = client.add_listener(on_state)
    unsub_state_2 = client.add_listener(on_state)
    client.add_listener(received_dup.append)
    unsub_conn = client.add_connection_listener(conn_events.append)

    with patch("justnimbus.local.aiomqtt.Client", return_value=GatedFake()):
        async with client:
            await asyncio.wait_for(reached_four.wait(), timeout=2.0)
            assert client.connected is True
            assert len(received_dup) == 4
            assert len(received) == 8
            assert client.state.water_pressure == 2.21
            assert client.state.water_temp == 11.12
            assert client.state.pump_active is False
            assert client.state.system_status == "System Just Right!"

            # Double-unsubscribing handle 1 must not remove handle 2.
            unsub_state_1()
            unsub_state_1()
            release_last.set()
            await asyncio.wait_for(got_final.wait(), timeout=2.0)

            assert client.state.water_pressure == 2.50
            assert len(received) == 9
            assert len(received_dup) == 5
            assert received_dup[-1].water_pressure == 2.50

            unsub_state_2()
            unsub_conn()
            unsub_conn()

    assert client.connected is False
    assert client.state == JustNimbusLocalModel()
    assert conn_events == [True]


async def test_listener_and_connection_listener_exception_isolation() -> None:
    fake = FakeMQTTClient(
        messages=[
            FakeMessage("justnimbus/sensor/water/volume", b"4325"),
            FakeMessage("justnimbus/sensor/water/height", b"464"),
        ]
    )
    seen_state: list[JustNimbusLocalModel] = []
    seen_conn: list[bool] = []
    done = asyncio.Event()

    def broken_state(_: JustNimbusLocalModel) -> None:
        raise RuntimeError("state boom")

    def healthy_state(model: JustNimbusLocalModel) -> None:
        seen_state.append(model)
        if model.water_height == 464:
            done.set()

    def broken_conn(_: bool) -> None:
        raise RuntimeError("conn boom")

    client = JustNimbusLocalClient("192.168.178.100")
    client.add_listener(broken_state)
    client.add_listener(healthy_state)
    client.add_connection_listener(broken_conn)
    client.add_connection_listener(seen_conn.append)

    with patch("justnimbus.local.aiomqtt.Client", return_value=fake):
        async with client:
            await asyncio.wait_for(done.wait(), timeout=2.0)

    assert len(seen_state) == 2
    assert seen_state[-1].water_volume == 4325
    assert seen_state[-1].water_height == 464
    assert seen_conn == [True, False]


async def test_reconnect_retains_state_handles_broker_down_and_restores_timeout() -> None:
    attempts = [
        FakeMQTTClient(
            messages=[
                FakeMessage("justnimbus/sensor/water/volume", b"4300"),
                FakeMessage("justnimbus/sensor/water/temp", b"11.0"),
            ],
            block_after_messages=False,
        ),
        FakeMQTTClient(connect_error=aiomqtt.MqttError("Broker down")),
        FakeMQTTClient(
            messages=[RuntimeError("Unexpected drop 2")],
            block_after_messages=False,
        ),
        FakeMQTTClient(
            messages=[FakeMessage("justnimbus/sensor/water/temp", b"11.5")],
            block_after_messages=True,
        ),
    ]
    clients = iter(attempts)
    seen_timeouts: list[float] = []
    sleep_delays: list[float] = []
    conn_events: list[bool] = []
    recovered = asyncio.Event()

    def make_client(**kwargs: Any) -> FakeMQTTClient:
        seen_timeouts.append(kwargs["timeout"])
        return next(clients)

    async def fake_sleep(delay: float) -> None:
        sleep_delays.append(delay)
        await _REAL_SLEEP(0)

    def on_state(model: JustNimbusLocalModel) -> None:
        if model.water_temp == 11.5:
            recovered.set()

    client = JustNimbusLocalClient(
        "192.168.178.100",
        timeout=7.5,
        reconnect_interval=1.0,
        max_reconnect_interval=3.0,
    )
    client.add_listener(on_state)
    client.add_connection_listener(conn_events.append)

    # Verify jitter factor 1.2 scales earlier attempts but never exceeds max_reconnect_interval.
    with (
        patch("justnimbus.local.aiomqtt.Client", side_effect=make_client),
        patch("justnimbus.local.asyncio.sleep", side_effect=fake_sleep),
        patch("justnimbus.local.random.uniform", return_value=1.2),
    ):
        await client.connect(timeout=20.0)
        await asyncio.wait_for(recovered.wait(), timeout=2.0)
        # Previously populated field is preserved across automatic reconnects.
        assert client.state.water_volume == 4300
        assert client.state.water_temp == 11.5
        await client.disconnect()

    assert seen_timeouts == [20.0, 7.5, 7.5, 7.5]
    assert sleep_delays == [1.2, 2.4, 3.0]
    # Attempt 2 failed in __aenter__, so it must not emit a spurious True/False flap.
    assert conn_events == [True, False, True, False, True, False]


async def test_reconnect_resets_backoff_after_stable_connection() -> None:
    now = 100.0

    class StableFake(FakeMQTTClient):
        async def _iter_messages(self):
            nonlocal now
            now += 35.0
            raise aiomqtt.MqttError("Dropped after being stable")
            yield  # pragma: no cover

    attempts = [
        FakeMQTTClient(
            messages=[aiomqtt.MqttError("Fast drop")],
            block_after_messages=False,
        ),
        StableFake(),
        FakeMQTTClient(
            messages=[FakeMessage("justnimbus/sensor/water/temp", b"12.0")],
            block_after_messages=True,
        ),
    ]
    clients = iter(attempts)
    sleep_delays: list[float] = []
    recovered = asyncio.Event()

    async def record_sleep(delay: float) -> None:
        sleep_delays.append(delay)
        await _REAL_SLEEP(0)

    def on_state(model: JustNimbusLocalModel) -> None:
        if model.water_temp == 12.0:
            recovered.set()

    client = JustNimbusLocalClient(
        "192.168.178.100",
        reconnect_interval=1.0,
        max_reconnect_interval=60.0,
    )
    client._clock = lambda: now
    client.add_listener(on_state)

    with (
        patch("justnimbus.local.aiomqtt.Client", side_effect=lambda **_: next(clients)),
        patch("justnimbus.local.asyncio.sleep", side_effect=record_sleep),
        patch("justnimbus.local.random.uniform", return_value=1.0),
    ):
        await client.connect()
        await asyncio.wait_for(recovered.wait(), timeout=2.0)
        await client.disconnect()

    assert sleep_delays == [1.0, 1.0]


async def test_reconnect_after_disconnect_resets_state() -> None:
    client = JustNimbusLocalClient("192.168.178.100")
    seen: list[float | None] = []
    got_first = asyncio.Event()
    got_second = asyncio.Event()

    def on_state(model: JustNimbusLocalModel) -> None:
        seen.append(model.water_temp)
        if len(seen) == 1:
            got_first.set()
        elif len(seen) == 2:
            got_second.set()

    client.add_listener(on_state)

    with patch(
        "justnimbus.local.aiomqtt.Client",
        return_value=FakeMQTTClient(
            messages=[FakeMessage("justnimbus/sensor/water/temp", b"11.0")]
        ),
    ):
        async with client:
            await asyncio.wait_for(got_first.wait(), timeout=2.0)
            assert client.state.water_temp == 11.0

    assert client.state.water_temp is None

    with patch(
        "justnimbus.local.aiomqtt.Client",
        return_value=FakeMQTTClient(
            messages=[FakeMessage("justnimbus/sensor/water/temp", b"11.0")]
        ),
    ):
        async with client:
            await asyncio.wait_for(got_second.wait(), timeout=2.0)

    assert seen == [11.0, 11.0]


def test_client_reusable_across_event_loops() -> None:
    client = JustNimbusLocalClient("192.168.178.100")

    async def run_once() -> None:
        gate = asyncio.Event()
        fake = FakeMQTTClient(connect_gate=gate)
        with patch("justnimbus.local.aiomqtt.Client", return_value=fake):
            t1 = asyncio.create_task(client.connect())
            t2 = asyncio.create_task(client.connect())
            await _REAL_SLEEP(0)
            gate.set()
            await asyncio.gather(t1, t2)
            await client.disconnect()

    asyncio.run(run_once())
    asyncio.run(run_once())
