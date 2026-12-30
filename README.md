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

A subscription is needed to use the cloud REST API. Requests default to a `10.0`s timeout (pass `timeout=None` to disable, or a `(connect, read)` tuple).

```python
from justnimbus import JustNimbusClient

client = JustNimbusClient(client_id="YOUR_CLIENT_ID", zip_code="YOUR_ZIP_CODE", timeout=10.0)
data = client.get_data()
print(data.reservoir_content, data.pump_pressure)
```
