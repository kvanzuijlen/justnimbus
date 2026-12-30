from __future__ import annotations

import math
from typing import Any

import requests

from justnimbus.exceptions import (
    InvalidClientID,
    JustNimbusConnectionError,
    JustNimbusError,
)
from justnimbus.model import JustNimbusModel

DEFAULT_CLOUD_TIMEOUT = 10.0
CLOUD_API_URL = "https://dashboard.justnimbus.com/user/view.php"

CloudTimeout = float | tuple[float, float] | None


def _validate_positive_timeout(value: Any) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("timeout values must be positive finite numbers")
    if not math.isfinite(value) or value <= 0:
        raise ValueError("timeout values must be > 0 and finite")
    return float(value)


def _validate_cloud_timeout(timeout: CloudTimeout) -> CloudTimeout:
    if timeout is None:
        return None
    if isinstance(timeout, tuple):
        if len(timeout) != 2:
            raise ValueError("timeout tuple must contain exactly (connect, read)")
        return (
            _validate_positive_timeout(timeout[0]),
            _validate_positive_timeout(timeout[1]),
        )
    return _validate_positive_timeout(timeout)


class JustNimbusClient:
    """Synchronous client for the JustNimbus cloud REST API."""

    def __init__(
        self,
        client_id: str,
        zip_code: str,
        *,
        timeout: CloudTimeout = DEFAULT_CLOUD_TIMEOUT,
    ) -> None:
        self._client_id = client_id
        self._zip_code = zip_code
        self._timeout = _validate_cloud_timeout(timeout)

    def get_data(self) -> JustNimbusModel:
        try:
            response = requests.get(
                url=CLOUD_API_URL,
                params={
                    "system": self._client_id,
                    "zip": self._zip_code,
                    "output": "json",
                },
                timeout=self._timeout,
            )
            response.raise_for_status()
            return JustNimbusModel.from_dict(response.json()[0])
        except requests.HTTPError as error:
            if error.response is not None and error.response.status_code == 404:
                raise InvalidClientID(client_id=self._client_id) from error
            raise JustNimbusError(str(error)) from error
        except requests.RequestException as error:
            raise JustNimbusConnectionError(
                f"Failed to fetch JustNimbus cloud data: {error}"
            ) from error
        except (LookupError, ValueError, TypeError) as error:
            raise JustNimbusError(
                f"Invalid JustNimbus cloud response: {error}"
            ) from error
