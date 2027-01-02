# JustNimbus

Python library for the [JustNimbus](https://justnimbus.com/) rainwater harvesting system, supporting both the **cloud REST API** and the **local MQTT push API**.

**NOTE:** I'm not affiliated with JustNimbus in any way.

## Local MQTT API (async push)

The JustNimbus controller hosts an MQTT broker on port `1883` publishing sensor, statistics, system, and actuator updates under `justnimbus/#`.

```python
import asyncio
from justnimbus import JustNimbusLocalClient, JustNimbusLocalModel


async def main() -> None:
    client = JustNimbusLocalClient("192.168.178.100")

    # Validate connectivity (e.g., for a Home Assistant config flow)
    await client.validate_connection()

    def on_state_change(state: JustNimbusLocalModel) -> None:
        print(f"Volume: {state.water_volume} L, Pressure: {state.water_pressure} bar")

    def on_connection_change(connected: bool) -> None:
        print(f"Connected: {connected}")

    unsub_state = client.add_listener(on_state_change)
    unsub_conn = client.add_connection_listener(on_connection_change)

    async with client:
        await asyncio.sleep(30)

    unsub_state()
    unsub_conn()


asyncio.run(main())
```

### Behavior & Features
- Async push client built on `aiomqtt` with optional TLS (`tls_context`), automatic reconnection with capped exponential backoff and jitter, and bounded incoming queueing (`max_queued_incoming_messages`, `0` = unbounded).
- Deduplicates unchanged high-frequency MQTT updates (~2 Hz) and delivers immutable `JustNimbusLocalModel` snapshots to synchronous, non-blocking listeners.
- Exposes connection status changes via `add_connection_listener()` and `client.connected`.
- While started, `client.state` is preserved across automatic reconnects and calling `connect()` again is a no-op; calling `disconnect()` resets `client.state` to an empty `JustNimbusLocalModel`.
- Parses all 23 local `justnimbus/#` topics into `JustNimbusLocalModel` (handling `NaN` values, whitespace trimming, actuator states, and `max_payload_bytes` post-receive bounds; assumes a trusted LAN broker).

## Cloud REST API

A subscription is needed to use the cloud REST API. Both clients validate `client_id` and `zip_code`, bound final response reads (`max_response_bytes`, default `1 MiB`), and redact query parameters from HTTP and transport error messages (`InvalidClientID` still exposes the rejected `client_id`).

### Async (`aiohttp`)

```python
import asyncio
import aiohttp
from justnimbus import AsyncJustNimbusClient


async def main() -> None:
    async with aiohttp.ClientSession() as session:
        client = AsyncJustNimbusClient(
            client_id="YOUR_CLIENT_ID",
            zip_code="YOUR_ZIP_CODE",
            session=session,
        )
        data = await client.get_data()
        print(data.reservoir_content, data.pump_pressure)


asyncio.run(main())
```

- **Session lifecycle:** Caller-provided sessions are never closed; if using an injected session with `total=None` (or a `(connect, read)` tuple), cancel in-flight requests before closing the session so body reads cannot stall. If `session` is omitted, `AsyncJustNimbusClient` lazily creates and manages its own `aiohttp.ClientSession` (use `async with client:` or call `await client.close()`, which cancels in-flight requests before closing). Calling `get_data()` after `close()` raises `JustNimbusConnectionError` unless re-entered with `async with`. Note that nested `async with client:` closes the owned session on inner exit, reusing an owned client across event loops raises `RuntimeError`, and proxy environment variables are ignored by default unless you inject a `ClientSession(trust_env=True)` (unlike the sync client).
- **Timeouts:** Defaults to `10.0`s total (`aiohttp.ClientTimeout(total=10.0)`). Also accepts a `(connect, read)` tuple (mapped to `connect`, `sock_connect`, and `sock_read`), an explicit `aiohttp.ClientTimeout`, or `timeout=None` to disable timeouts (`0` is rejected).

### Sync (`requests`)

Requests default to a `10.0`s per-stage timeout (pass `timeout=None` to disable, or a `(connect, read)` tuple). Note that `max_response_bytes` applies to the final response body (intermediate redirect bodies read by `requests` are not bounded).

```python
from justnimbus import JustNimbusClient

client = JustNimbusClient(client_id="YOUR_CLIENT_ID", zip_code="YOUR_ZIP_CODE", timeout=10.0)
data = client.get_data()
print(data.reservoir_content, data.pump_pressure)
```
