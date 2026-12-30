from unittest.mock import MagicMock, patch

import pytest
import requests

from justnimbus import (
    InvalidClientID,
    JustNimbusClient,
    JustNimbusConnectionError,
    JustNimbusError,
)


def _sample_payload() -> list[dict[str, str]]:
    return [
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
    ]


@pytest.mark.parametrize(
    "bad_timeout",
    [0, -1.0, float("nan"), float("inf"), True, "5", (1.0,), (1.0, 2.0, 3.0), (1.0, 0)],
)
def test_cloud_client_invalid_timeout_raises(bad_timeout: object) -> None:
    with pytest.raises(ValueError):
        JustNimbusClient("TESTCLIENT01", "1234AB", timeout=bad_timeout)  # type: ignore[arg-type]


def test_cloud_client_default_and_custom_timeouts() -> None:
    mock_resp = MagicMock()
    mock_resp.json.return_value = _sample_payload()

    with patch("justnimbus.cloud.requests.get", return_value=mock_resp) as mock_get:
        data = JustNimbusClient("TESTCLIENT01", "1234AB").get_data()

    mock_get.assert_called_once_with(
        url="https://dashboard.justnimbus.com/user/view.php",
        params={"system": "TESTCLIENT01", "zip": "1234AB", "output": "json"},
        timeout=10.0,
    )
    assert data.reservoir_content == 3749.0
    assert data.pump_type == "Hydrofoor"

    with patch("justnimbus.cloud.requests.get", return_value=mock_resp) as mock_get:
        JustNimbusClient("TESTCLIENT01", "1234AB", timeout=(2.0, 5.0)).get_data()
    assert mock_get.call_args.kwargs["timeout"] == (2.0, 5.0)

    with patch("justnimbus.cloud.requests.get", return_value=mock_resp) as mock_get:
        JustNimbusClient("TESTCLIENT01", "1234AB", timeout=None).get_data()
    assert mock_get.call_args.kwargs["timeout"] is None


def test_cloud_client_404_raises_invalid_client_id() -> None:
    mock_resp = MagicMock()
    mock_resp.status_code = 404
    err = requests.HTTPError("404", response=mock_resp)
    mock_resp.raise_for_status.side_effect = err

    with patch("justnimbus.cloud.requests.get", return_value=mock_resp):
        with pytest.raises(InvalidClientID) as exc_info:
            JustNimbusClient("BADID", "1234AB").get_data()
    assert exc_info.value.client_id == "BADID"
    assert exc_info.value.__cause__ is err


def test_cloud_client_http_500_network_and_malformed_response_errors() -> None:
    mock_resp = MagicMock()
    mock_resp.status_code = 500
    http_err = requests.HTTPError("500", response=mock_resp)
    mock_resp.raise_for_status.side_effect = http_err
    with patch("justnimbus.cloud.requests.get", return_value=mock_resp):
        with pytest.raises(JustNimbusError) as exc_info:
            JustNimbusClient("TESTCLIENT01", "1234AB").get_data()
    assert type(exc_info.value) is JustNimbusError
    assert exc_info.value.__cause__ is http_err

    net_err = requests.ConnectionError("dns failed")
    with patch("justnimbus.cloud.requests.get", side_effect=net_err):
        with pytest.raises(JustNimbusConnectionError) as conn_exc:
            JustNimbusClient("TESTCLIENT01", "1234AB").get_data()
    assert conn_exc.value.__cause__ is net_err

    for bad_json in ([], [{}], None):
        resp = MagicMock()
        resp.json.return_value = bad_json
        with patch("justnimbus.cloud.requests.get", return_value=resp):
            with pytest.raises(JustNimbusError) as parse_exc:
                JustNimbusClient("TESTCLIENT01", "1234AB").get_data()
        assert type(parse_exc.value) is JustNimbusError

    bad_decode_resp = MagicMock()
    bad_decode_resp.json.side_effect = ValueError("not json")
    with patch("justnimbus.cloud.requests.get", return_value=bad_decode_resp):
        with pytest.raises(JustNimbusError) as decode_exc:
            JustNimbusClient("TESTCLIENT01", "1234AB").get_data()
    assert type(decode_exc.value) is JustNimbusError
