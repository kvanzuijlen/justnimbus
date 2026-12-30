import dataclasses
from datetime import datetime
import sys

import pytest

from justnimbus.model import (
    LOCAL_MQTT_TOPICS,
    JustNimbusLocalModel,
    JustNimbusModel,
    normalize_topic_prefix,
    parse_mqtt_message,
)


def test_cloud_model_from_dict() -> None:
    model = JustNimbusModel.from_dict(
        {
            "api_version": "4",
            "system_last_update": "2026-12-20 16:27",
            "system_flow": "2.0.19",
            "reservoir_capacity": "4500",
            "reservoir_content": "3749",
            "reservoir_temp": "11.25",
            "pump_type": "Hydrofoor",
            "pump_pressure": "2.7",
            "water_saved": "0",
            "water_used": "89227",
        }
    )
    assert model.api_version == "4"
    assert model.system_last_update == datetime(2026, 12, 20, 16, 27)
    assert model.reservoir_capacity == 4500.0
    assert model.reservoir_content == 3749.0
    assert model.reservoir_temp == 11.25
    assert model.pump_pressure == 2.7
    assert model.water_used == 89227.0


def test_cloud_model_invalid_and_bool_values_become_none() -> None:
    model = JustNimbusModel.from_dict(
        {
            "api_version": "4",
            "system_last_update": "2026-12-20 16:27",
            "system_flow": "2.0.19",
            "reservoir_capacity": "NaN",
            "reservoir_content": None,
            "reservoir_temp": "invalid",
            "pump_type": "Hydrofoor",
            "pump_pressure": "inf",
            "water_saved": False,
            "water_used": True,
        }
    )
    assert model.reservoir_capacity is None
    assert model.reservoir_content is None
    assert model.reservoir_temp is None
    assert model.pump_pressure is None
    assert model.water_saved is None
    assert model.water_used is None


@pytest.mark.parametrize(
    ("topic", "payload", "field", "expected"),
    [
        ("justnimbus/sensor/waterflow/out", "12.5", "waterflow_out", 12.5),
        ("justnimbus/sensor/waterflow/in", "8.2", "waterflow_in", 8.2),
        ("justnimbus/sensor/water/temp", "11.12", "water_temp", 11.12),
        ("justnimbus/sensor/water/pressure", "2.21", "water_pressure", 2.21),
        ("justnimbus/sensor/water/height", "465", "water_height", 465),
        ("justnimbus/sensor/water/volume", "4331", "water_volume", 4331),
        ("justnimbus/sensor/overflow", "0", "overflow", False),
        ("justnimbus/sensor/overflow", "1", "overflow", True),
        ("justnimbus/stats/water/used/hour", "2", "water_used_hour", 2.0),
        ("justnimbus/stats/water/used/24h", "145.5", "water_used_24h", 145.5),
        ("justnimbus/stats/water/used/total", "89595.18", "water_used_total", 89595.18),
        ("justnimbus/stats/water/added/hour", "0.5", "water_added_hour", 0.5),
        ("justnimbus/stats/water/added/24h", "20.0", "water_added_24h", 20.0),
        ("justnimbus/stats/water/added/total", "97953.54", "water_added_total", 97953.54),
        ("justnimbus/stats/pump/starts/hour", "1", "pump_starts_hour", 1),
        ("justnimbus/stats/pump/starts/24h", "12", "pump_starts_24h", 12),
        ("justnimbus/stats/pump/starts/total", "36083", "pump_starts_total", 36083),
        ("justnimbus/stats/pump/totalminutes", "1925", "pump_total_minutes", 1925),
        ("justnimbus/system/status", " System Just Right!", "system_status", "System Just Right!"),
        ("justnimbus/system/mode", "AUTO", "system_mode", "AUTO"),
        ("justnimbus/system/error", "0", "system_error", 0),
        ("justnimbus/actuator/pump", "relay.off", "pump_active", False),
        ("justnimbus/actuator/pump", "relay.on", "pump_active", True),
        ("justnimbus/actuator/valve/in", "valve.off", "valve_in_active", False),
        ("justnimbus/actuator/valve/in", "valve.on", "valve_in_active", True),
        ("justnimbus/actuator/valve/out", "valve.off", "valve_out_active", False),
        ("justnimbus/actuator/valve/out", "valve.on", "valve_out_active", True),
    ],
)
def test_local_model_all_topics(topic: str, payload: str, field: str, expected: object) -> None:
    model = JustNimbusLocalModel()
    updated = model.apply_message(topic, payload)
    assert updated is not model
    assert getattr(updated, field) == expected


def test_local_model_from_message() -> None:
    snapshot = JustNimbusLocalModel.from_message("justnimbus/sensor/water/temp", b"11.5")
    assert snapshot == JustNimbusLocalModel(water_temp=11.5)
    assert JustNimbusLocalModel.from_message("justnimbus/stats/water/used/24h", b"NaN") == JustNimbusLocalModel()
    assert JustNimbusLocalModel.from_message("unknown/topic", b"1") is None


def test_local_model_topic_set_has_23_topics() -> None:
    assert len(LOCAL_MQTT_TOPICS) == 23


def test_local_model_is_immutable() -> None:
    model = JustNimbusLocalModel(water_temp=11.0)
    with pytest.raises(dataclasses.FrozenInstanceError):
        model.water_temp = 12.0  # type: ignore[misc]


def test_local_model_deduplicates_unchanged_values() -> None:
    model = JustNimbusLocalModel()
    updated = model.apply_message("justnimbus/sensor/water/pressure", b"2.21")
    assert updated is not model
    assert updated.apply_message("justnimbus/sensor/water/pressure", b"2.21") is updated
    changed = updated.apply_message("justnimbus/sensor/water/pressure", b"2.22")
    assert changed is not updated
    assert changed.water_pressure == 2.22


def test_local_model_nan_noop_when_already_none() -> None:
    model = JustNimbusLocalModel()
    assert model.apply_message("justnimbus/stats/water/used/24h", "NaN") is model
    assert model.water_used_24h is None


def test_local_model_nan_resets_existing_value() -> None:
    model = JustNimbusLocalModel().apply_message("justnimbus/stats/water/used/24h", "12.5")
    assert model.water_used_24h == 12.5
    reset = model.apply_message("justnimbus/stats/water/used/24h", "NaN")
    assert reset is not model
    assert reset.water_used_24h is None


def test_local_model_ignores_unknown_topics_and_prefixes() -> None:
    model = JustNimbusLocalModel()
    assert model.apply_message("node-red-keep-alive", "BEEP!") is model
    assert model.apply_message("justnimbus/unknown/topic", "42") is model
    assert model.apply_message("other/sensor/water/temp", "11") is model


def test_local_model_custom_prefix_and_trailing_slash() -> None:
    model = JustNimbusLocalModel()
    updated = model.apply_message("custom/sensor/water/temp", "14.5", topic_prefix="custom/")
    assert updated.water_temp == 14.5


@pytest.mark.parametrize(
    "bad_prefix",
    ["", "/", "   ", "justnimbus/#", "just+nimbus", "a\x00b", "just\nnimbus", "just\rnimbus", "/leading", 123],
)
def test_normalize_topic_prefix_rejects_invalid(bad_prefix: object) -> None:
    with pytest.raises(ValueError):
        normalize_topic_prefix(bad_prefix)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("topic", "payload", "expected"),
    [
        ("justnimbus/sensor/water/temp", 11.5, ("water_temp", 11.5)),
        ("justnimbus/sensor/water/temp", float("nan"), ("water_temp", None)),
        ("justnimbus/sensor/water/temp", float("inf"), ("water_temp", None)),
        ("justnimbus/sensor/water/temp", 10**400, ("water_temp", None)),
        ("justnimbus/sensor/water/height", "465.6", ("water_height", 466)),
        ("justnimbus/sensor/water/height", "NaN", ("water_height", None)),
        ("justnimbus/sensor/water/height", True, ("water_height", None)),
        ("justnimbus/sensor/water/height", "1e308", ("water_height", None)),
        ("justnimbus/sensor/water/height", "-1e308", ("water_height", None)),
        ("justnimbus/system/error", "7", ("system_error", 7)),
        ("justnimbus/system/error", 3, ("system_error", 3)),
        ("justnimbus/system/error", 2**64, ("system_error", None)),
        ("justnimbus/system/error", "1.5", ("system_error", None)),
        ("justnimbus/system/error", True, ("system_error", None)),
        ("justnimbus/system/error", None, ("system_error", None)),
        ("justnimbus/system/status", "", ("system_status", None)),
        ("justnimbus/system/status", "   ", ("system_status", None)),
        ("justnimbus/system/status", None, ("system_status", None)),
        ("justnimbus/system/status", bytearray(b" OK "), ("system_status", "OK")),
        ("justnimbus/system/status", memoryview(b" READY "), ("system_status", "READY")),
        ("justnimbus/system/status", b"bad\xffutf8", ("system_status", "bad\ufffdutf8")),
        ("justnimbus/actuator/pump", True, ("pump_active", True)),
        ("justnimbus/actuator/pump", False, ("pump_active", False)),
        ("justnimbus/actuator/pump", " RELAY.ON ", ("pump_active", True)),
        ("justnimbus/actuator/pump", "true", ("pump_active", True)),
        ("justnimbus/actuator/pump", "on", ("pump_active", True)),
        ("justnimbus/actuator/pump", "FALSE", ("pump_active", False)),
        ("justnimbus/actuator/pump", "off", ("pump_active", False)),
        ("justnimbus/actuator/pump", "unknown", ("pump_active", None)),
        ("justnimbus/actuator/pump", None, ("pump_active", None)),
    ],
)
def test_parse_mqtt_message_edge_cases(
    topic: str, payload: object, expected: tuple[str, object]
) -> None:
    assert parse_mqtt_message(topic, payload) == expected


def test_parse_mqtt_message_payload_bounds_and_validation() -> None:
    class BigObj:
        def __str__(self) -> str:
            return "€" * 20

    class SmallObj:
        def __str__(self) -> str:
            return "small"

    model = JustNimbusLocalModel(system_status="OK")
    assert parse_mqtt_message("justnimbus/system/status", b"x" * 100, max_payload_bytes=50) is None
    assert parse_mqtt_message("justnimbus/system/status", "x" * 100, max_payload_bytes=50) is None
    assert parse_mqtt_message("justnimbus/system/status", "€" * 20, max_payload_bytes=50) is None
    assert parse_mqtt_message("justnimbus/system/status", memoryview(b"x" * 100), max_payload_bytes=50) is None
    assert parse_mqtt_message("justnimbus/system/status", 10**5000) is None
    assert parse_mqtt_message("justnimbus/system/status", 100_000, max_payload_bytes=5) is None
    assert parse_mqtt_message("justnimbus/system/status", BigObj(), max_payload_bytes=50) is None
    assert parse_mqtt_message("justnimbus/system/status", SmallObj(), max_payload_bytes=50) == (
        "system_status",
        "small",
    )
    assert model.apply_message("justnimbus/system/status", b"x" * 100, max_payload_bytes=50) is model

    old_limit = sys.get_int_max_str_digits()
    try:
        sys.set_int_max_str_digits(640)
        assert parse_mqtt_message("justnimbus/system/status", 10**700) is None
    finally:
        sys.set_int_max_str_digits(old_limit)

    for bad_max in (0, -5, True, "10"):
        with pytest.raises(ValueError):
            parse_mqtt_message("justnimbus/system/status", "OK", max_payload_bytes=bad_max)  # type: ignore[arg-type]
