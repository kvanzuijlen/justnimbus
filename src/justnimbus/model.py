from __future__ import annotations

from collections.abc import Callable
import dataclasses
from datetime import datetime
import math
from types import MappingProxyType
from typing import Any

DEFAULT_TOPIC_PREFIX = "justnimbus"
MAX_MQTT_PAYLOAD_BYTES = 65_536

_MIN_INT64 = -(2**63)
_MAX_INT64 = 2**63 - 1
# 14,000 bits (~4,215 decimal digits) stays below Python's default 4,300-digit
# int-to-str conversion limit before str(int) is attempted.
_MAX_INT_STR_BITS = 14_000
_OVERSIZED_PAYLOAD = object()

__all__ = [
    "DEFAULT_TOPIC_PREFIX",
    "LOCAL_MQTT_TOPICS",
    "MAX_MQTT_PAYLOAD_BYTES",
    "JustNimbusLocalModel",
    "JustNimbusModel",
    "normalize_topic_prefix",
    "parse_mqtt_message",
    "validate_max_payload_bytes",
]


@dataclasses.dataclass
class JustNimbusModel:
    api_version: str
    system_last_update: datetime
    system_flow: str
    reservoir_capacity: float | None
    reservoir_content: float | None
    reservoir_temp: float | None
    pump_type: str
    pump_pressure: float | None
    water_saved: float | None
    water_used: float | None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> JustNimbusModel:
        return JustNimbusModel(
            api_version=str(data["api_version"]),
            system_last_update=datetime.fromisoformat(data["system_last_update"]),
            system_flow=str(data["system_flow"]),
            reservoir_capacity=_to_float(data["reservoir_capacity"]),
            reservoir_content=_to_float(data["reservoir_content"]),
            reservoir_temp=_to_float(data["reservoir_temp"]),
            pump_type=str(data["pump_type"]),
            pump_pressure=_to_float(data["pump_pressure"]),
            water_saved=_to_float(data["water_saved"]),
            water_used=_to_float(data["water_used"]),
        )


def _to_float(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        parsed = float(value)
    except (ValueError, TypeError, OverflowError):
        return None
    if not math.isfinite(parsed):
        return None
    return parsed


def _to_int(value: Any) -> int | None:
    parsed = _to_float(value)
    if parsed is None:
        return None
    rounded = round(parsed)
    if not (_MIN_INT64 <= rounded <= _MAX_INT64):
        return None
    return rounded


def _to_strict_int(value: Any) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        parsed = value
    else:
        try:
            parsed = int(str(value).strip())
        except (ValueError, TypeError):
            return None
    if not (_MIN_INT64 <= parsed <= _MAX_INT64):
        return None
    return parsed


def _to_str(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _to_bool(value: Any) -> bool | None:
    if isinstance(value, bool):
        return value
    if value is None:
        return None
    # Controller wire values include "relay.on"/"relay.off" (pump) and
    # "valve.on"/"valve.off" (valves) in addition to "1"/"0".
    normalized = str(value).strip().lower()
    if normalized in {"1", "true", "on", "relay.on", "valve.on"}:
        return True
    if normalized in {"0", "false", "off", "relay.off", "valve.off"}:
        return False
    return None


_MQTT_TOPIC_MAP: MappingProxyType[str, tuple[str, Callable[[Any], Any]]] = (
    MappingProxyType(
        {
            "sensor/waterflow/out": ("waterflow_out", _to_float),
            "sensor/waterflow/in": ("waterflow_in", _to_float),
            "sensor/water/temp": ("water_temp", _to_float),
            "sensor/water/pressure": ("water_pressure", _to_float),
            "sensor/water/height": ("water_height", _to_int),
            "sensor/water/volume": ("water_volume", _to_int),
            "sensor/overflow": ("overflow", _to_bool),
            "stats/water/used/hour": ("water_used_hour", _to_float),
            "stats/water/used/24h": ("water_used_24h", _to_float),
            "stats/water/used/total": ("water_used_total", _to_float),
            "stats/water/added/hour": ("water_added_hour", _to_float),
            "stats/water/added/24h": ("water_added_24h", _to_float),
            "stats/water/added/total": ("water_added_total", _to_float),
            "stats/pump/starts/hour": ("pump_starts_hour", _to_int),
            "stats/pump/starts/24h": ("pump_starts_24h", _to_int),
            "stats/pump/starts/total": ("pump_starts_total", _to_int),
            "stats/pump/totalminutes": ("pump_total_minutes", _to_int),
            "system/status": ("system_status", _to_str),
            "system/mode": ("system_mode", _to_str),
            "system/error": ("system_error", _to_strict_int),
            "actuator/pump": ("pump_active", _to_bool),
            "actuator/valve/in": ("valve_in_active", _to_bool),
            "actuator/valve/out": ("valve_out_active", _to_bool),
        }
    )
)

LOCAL_MQTT_TOPICS: frozenset[str] = frozenset(_MQTT_TOPIC_MAP)


def normalize_topic_prefix(topic_prefix: str) -> str:
    """Validate and normalize an MQTT topic prefix (stripping trailing slashes)."""
    if not isinstance(topic_prefix, str):
        raise ValueError("topic_prefix must be a string")
    normalized = topic_prefix.rstrip("/")
    if (
        not normalized
        or normalized.startswith("/")
        or normalized != normalized.strip()
        or any(
            ch in ("#", "+") or ord(ch) < 32 or ord(ch) == 127 for ch in normalized
        )
    ):
        raise ValueError(f"Invalid MQTT topic_prefix: {topic_prefix!r}")
    return normalized


def validate_max_payload_bytes(
    max_payload_bytes: int, *, name: str = "max_payload_bytes"
) -> int:
    """Validate that a byte-limit parameter is a positive non-bool integer."""
    if (
        isinstance(max_payload_bytes, bool)
        or not isinstance(max_payload_bytes, int)
        or max_payload_bytes <= 0
    ):
        raise ValueError(f"{name} must be a positive integer")
    return max_payload_bytes


def _decode_payload(payload: Any, *, max_bytes: int) -> Any:
    if payload is None or isinstance(payload, (bool, float)):
        return payload
    if isinstance(payload, int):
        if payload.bit_length() > min(max_bytes * 4, _MAX_INT_STR_BITS):
            return _OVERSIZED_PAYLOAD
        try:
            text = str(payload)
        except ValueError:
            return _OVERSIZED_PAYLOAD
        if len(text) > max_bytes:
            return _OVERSIZED_PAYLOAD
        return payload
    if isinstance(payload, memoryview):
        if payload.nbytes > max_bytes:
            return _OVERSIZED_PAYLOAD
        return bytes(payload).decode("utf-8", errors="replace")
    if isinstance(payload, (bytes, bytearray)):
        if len(payload) > max_bytes:
            return _OVERSIZED_PAYLOAD
        return payload.decode("utf-8", errors="replace")
    text = payload if isinstance(payload, str) else str(payload)
    if len(text) > max_bytes or len(text.encode("utf-8")) > max_bytes:
        return _OVERSIZED_PAYLOAD
    return text


def parse_mqtt_message(
    topic: str,
    payload: Any,
    *,
    topic_prefix: str = DEFAULT_TOPIC_PREFIX,
    max_payload_bytes: int = MAX_MQTT_PAYLOAD_BYTES,
) -> tuple[str, Any] | None:
    """Resolve and parse a JustNimbus MQTT message into ``(field_name, value)``.

    Returns ``None`` if the topic is unrecognized or the payload exceeds
    ``max_payload_bytes``.
    """
    validated_max_bytes = validate_max_payload_bytes(max_payload_bytes)
    prefix = f"{normalize_topic_prefix(topic_prefix)}/"
    if not topic.startswith(prefix):
        return None

    mapping = _MQTT_TOPIC_MAP.get(topic[len(prefix) :])
    if mapping is None:
        return None

    raw_value = _decode_payload(payload, max_bytes=validated_max_bytes)
    if raw_value is _OVERSIZED_PAYLOAD:
        return None

    field_name, parser = mapping
    return field_name, parser(raw_value)


@dataclasses.dataclass(frozen=True)
class JustNimbusLocalModel:
    """Immutable state snapshot populated from the JustNimbus local MQTT API.

    Units:
        - ``waterflow_out``, ``waterflow_in``: L/min
        - ``water_temp``: degrees Celsius
        - ``water_pressure``: bar
        - ``water_height``: mm
        - ``water_volume``, ``water_used_*``, ``water_added_*``: L
        - ``pump_total_minutes``: minutes
        - ``pump_starts_*``: count
        - ``system_error``: integer controller error code (0 = no error)
    """

    waterflow_out: float | None = None
    waterflow_in: float | None = None
    water_temp: float | None = None
    water_pressure: float | None = None
    water_height: int | None = None
    water_volume: int | None = None
    overflow: bool | None = None

    water_used_hour: float | None = None
    water_used_24h: float | None = None
    water_used_total: float | None = None
    water_added_hour: float | None = None
    water_added_24h: float | None = None
    water_added_total: float | None = None
    pump_starts_hour: int | None = None
    pump_starts_24h: int | None = None
    pump_starts_total: int | None = None
    pump_total_minutes: int | None = None

    system_status: str | None = None
    system_mode: str | None = None
    system_error: int | None = None

    pump_active: bool | None = None
    valve_in_active: bool | None = None
    valve_out_active: bool | None = None

    @classmethod
    def from_message(
        cls,
        topic: str,
        payload: Any,
        *,
        topic_prefix: str = DEFAULT_TOPIC_PREFIX,
        max_payload_bytes: int = MAX_MQTT_PAYLOAD_BYTES,
    ) -> JustNimbusLocalModel | None:
        """Build a snapshot from a single MQTT message, or ``None`` if ignored."""
        parsed = parse_mqtt_message(
            topic,
            payload,
            topic_prefix=topic_prefix,
            max_payload_bytes=max_payload_bytes,
        )
        if parsed is None:
            return None
        field_name, parsed_value = parsed
        return cls(**{field_name: parsed_value})

    def apply_message(
        self,
        topic: str,
        payload: Any,
        *,
        topic_prefix: str = DEFAULT_TOPIC_PREFIX,
        max_payload_bytes: int = MAX_MQTT_PAYLOAD_BYTES,
    ) -> JustNimbusLocalModel:
        """Return an updated snapshot after applying a single MQTT message.

        Returns ``self`` unchanged when the topic is unknown, the payload is
        oversized, or the parsed field value equals the current value.
        """
        parsed = parse_mqtt_message(
            topic,
            payload,
            topic_prefix=topic_prefix,
            max_payload_bytes=max_payload_bytes,
        )
        if parsed is None:
            return self

        field_name, parsed_value = parsed
        if getattr(self, field_name) == parsed_value:
            return self

        return dataclasses.replace(self, **{field_name: parsed_value})
