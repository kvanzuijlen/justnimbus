from __future__ import annotations

import asyncio
import json
import math
import re
from types import TracebackType
from typing import Any, NoReturn, TypeAlias

import aiohttp
import requests

from justnimbus.exceptions import (
    InvalidClientID,
    JustNimbusConnectionError,
    JustNimbusError,
)
from justnimbus.model import JustNimbusModel, validate_max_payload_bytes

DEFAULT_CLOUD_TIMEOUT = 10.0
MAX_CLOUD_RESPONSE_BYTES = 1_048_576
CLOUD_API_URL = "https://dashboard.justnimbus.com/user/view.php"

_CHUNK_SIZE = 65_536
_MAX_ERROR_DETAIL_CHARS = 256
_URL_QUERY_RE = re.compile(r"(https?://[^\s?'\"<>]+)\?[^\s'\"<>]*")
_CREDENTIAL_PARAM_RE = re.compile(r"([?&](?:system|zip)=)[^&\s'\"<>]+", re.IGNORECASE)

CloudTimeout: TypeAlias = float | tuple[float, float] | None
AsyncCloudTimeout: TypeAlias = CloudTimeout | aiohttp.ClientTimeout

__all__ = [
    "CLOUD_API_URL",
    "DEFAULT_CLOUD_TIMEOUT",
    "MAX_CLOUD_RESPONSE_BYTES",
    "AsyncCloudTimeout",
    "AsyncJustNimbusClient",
    "CloudTimeout",
    "JustNimbusClient",
]


def _validate_credential(name: str, value: Any) -> str:
    if not isinstance(value, str):
        raise ValueError(f"{name} must be a non-empty string")
    stripped = value.strip()
    if not stripped or any(ord(ch) < 32 or ord(ch) == 127 for ch in stripped):
        raise ValueError(
            f"{name} must be a non-empty string without control characters"
        )
    return stripped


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


def _validate_async_cloud_timeout(
    timeout: AsyncCloudTimeout,
) -> aiohttp.ClientTimeout:
    if isinstance(timeout, aiohttp.ClientTimeout):
        for field_name in (
            "total",
            "connect",
            "sock_connect",
            "sock_read",
            "ceil_threshold",
        ):
            field_value = getattr(timeout, field_name)
            if field_value is not None:
                _validate_positive_timeout(field_value)
        return timeout
    validated = _validate_cloud_timeout(timeout)
    if validated is None:
        return aiohttp.ClientTimeout(total=None)
    if isinstance(validated, tuple):
        return aiohttp.ClientTimeout(
            connect=validated[0],
            sock_connect=validated[0],
            sock_read=validated[1],
        )
    return aiohttp.ClientTimeout(total=validated)


def _build_cloud_params(client_id: str, zip_code: str) -> dict[str, str]:
    return {
        "system": client_id,
        "zip": zip_code,
        "output": "json",
    }


def _sanitize_error_text(
    text: str, *, max_length: int = _MAX_ERROR_DETAIL_CHARS
) -> str:
    redacted = _URL_QUERY_RE.sub(r"\1?[REDACTED]", text)
    redacted = _CREDENTIAL_PARAM_RE.sub(r"\1[REDACTED]", redacted)
    cleaned = "".join(" " if ord(ch) < 32 or ord(ch) == 127 else ch for ch in redacted)
    if len(cleaned) > max_length:
        return f"{cleaned[:max_length]}..."
    return cleaned


def _format_transport_error(error: BaseException) -> str:
    raw = (
        str(error) or "timed out"
        if isinstance(error, asyncio.TimeoutError)
        else str(error) or type(error).__name__
    )
    return _sanitize_error_text(raw)


def _raise_connection_error(error: BaseException) -> NoReturn:
    # Suppress exception chaining so raw transport errors with query credentials
    # are not printed by logger.exception() / traceback formatting.
    raise JustNimbusConnectionError(
        f"Failed to fetch JustNimbus cloud data: {_format_transport_error(error)}"
    ) from None


def _raise_for_http_error(
    status: int | None,
    reason: str | None,
    client_id: str,
    error: BaseException | None = None,
) -> NoReturn:
    if status == 404:
        raise InvalidClientID(client_id=client_id) from None
    if status is None:
        detail = _format_transport_error(error) if error is not None else "unknown"
        raise JustNimbusError(
            f"JustNimbus cloud API HTTP error: {detail}"
        ) from None
    clean_reason = _sanitize_error_text(reason).strip() if reason else ""
    suffix = f": {clean_reason}" if clean_reason else ""
    raise JustNimbusError(
        f"JustNimbus cloud API returned HTTP {status}{suffix}"
    ) from None


def _read_bounded_sync(response: requests.Response, max_bytes: int) -> bytes:
    buf = bytearray()
    for chunk in response.iter_content(chunk_size=_CHUNK_SIZE):
        if not chunk:
            continue
        if len(buf) + len(chunk) > max_bytes:
            raise JustNimbusError(
                f"JustNimbus cloud response exceeded {max_bytes} bytes"
            )
        buf.extend(chunk)
    return bytes(buf)


async def _read_bounded_async(
    response: aiohttp.ClientResponse, max_bytes: int
) -> bytes:
    buf = bytearray()
    async for chunk in response.content.iter_chunked(_CHUNK_SIZE):
        if not chunk:
            continue
        if len(buf) + len(chunk) > max_bytes:
            raise JustNimbusError(
                f"JustNimbus cloud response exceeded {max_bytes} bytes"
            )
        buf.extend(chunk)
    return bytes(buf)


def _decode_response_text(raw_bytes: bytes, encoding: str | None) -> str:
    try:
        return raw_bytes.decode("utf-8")
    except UnicodeDecodeError:
        if encoding and encoding.lower().replace("_", "-") != "utf-8":
            return raw_bytes.decode(encoding)
        raise


def _decode_and_parse_cloud_payload(
    raw_bytes: bytes, *, encoding: str | None = None
) -> JustNimbusModel:
    try:
        # The cloud PHP endpoint may return a non-JSON Content-Type header, so
        # decode JSON directly from the bounded response bytes.
        text = _decode_response_text(raw_bytes, encoding)
        payload: Any = json.loads(text)
        if (
            not isinstance(payload, list)
            or not payload
            or not isinstance(payload[0], dict)
        ):
            raise TypeError("Expected a non-empty JSON array of objects")
        return JustNimbusModel.from_dict(payload[0])
    except (LookupError, ValueError, TypeError, RecursionError) as error:
        raise JustNimbusError(
            f"Invalid JustNimbus cloud response: {_sanitize_error_text(str(error))}"
        ) from None


class JustNimbusClient:
    """Synchronous client for the JustNimbus cloud REST API."""

    def __init__(
        self,
        client_id: str,
        zip_code: str,
        *,
        timeout: CloudTimeout = DEFAULT_CLOUD_TIMEOUT,
        max_response_bytes: int = MAX_CLOUD_RESPONSE_BYTES,
    ) -> None:
        self._client_id = _validate_credential("client_id", client_id)
        self._zip_code = _validate_credential("zip_code", zip_code)
        self._timeout = _validate_cloud_timeout(timeout)
        self._max_response_bytes = validate_max_payload_bytes(
            max_response_bytes, name="max_response_bytes"
        )

    def get_data(self) -> JustNimbusModel:
        """Fetch current system data from the JustNimbus cloud API.

        ``max_response_bytes`` bounds the final response body (intermediate
        redirect bodies read by ``requests`` are not bounded). Raises
        ``InvalidClientID`` on HTTP 404, ``JustNimbusConnectionError`` on
        transport/timeout errors, and ``JustNimbusError`` on other HTTP
        errors, oversized responses, or malformed payloads.
        """
        try:
            with requests.get(
                url=CLOUD_API_URL,
                params=_build_cloud_params(self._client_id, self._zip_code),
                timeout=self._timeout,
                stream=True,
            ) as response:
                if response.status_code >= 400:
                    _raise_for_http_error(
                        response.status_code, response.reason, self._client_id
                    )
                encoding = response.encoding
                raw_bytes = _read_bounded_sync(response, self._max_response_bytes)
        except requests.HTTPError as error:
            status = error.response.status_code if error.response is not None else None
            reason = error.response.reason if error.response is not None else None
            _raise_for_http_error(status, reason, self._client_id, error)
        except requests.RequestException as error:
            _raise_connection_error(error)
        except ValueError as error:
            raise JustNimbusError(
                f"Invalid JustNimbus cloud response: "
                f"{_format_transport_error(error)}"
            ) from None

        return _decode_and_parse_cloud_payload(raw_bytes, encoding=encoding)


class AsyncJustNimbusClient:
    """Async client for the JustNimbus cloud REST API.

    Accepts an externally managed ``aiohttp.ClientSession`` (which this client
    never closes) or manages its own session when ``session`` is ``None``.
    """

    def __init__(
        self,
        client_id: str,
        zip_code: str,
        *,
        session: aiohttp.ClientSession | None = None,
        timeout: AsyncCloudTimeout = DEFAULT_CLOUD_TIMEOUT,
        max_response_bytes: int = MAX_CLOUD_RESPONSE_BYTES,
    ) -> None:
        """Initialize the async cloud client.

        ``timeout`` accepts a positive scalar (mapped to a cumulative
        ``aiohttp.ClientTimeout(total=...)``), a ``(connect, read)`` tuple
        (mapped to ``connect``, ``sock_connect``, and ``sock_read``), an
        explicit ``aiohttp.ClientTimeout``, or ``None`` to disable timeouts
        (passing ``0`` is rejected). For externally managed sessions, prefer a
        ``total`` timeout or cancel in-flight requests before closing the
        session so body reads cannot stall on close.
        """
        if session is not None and not isinstance(session, aiohttp.ClientSession):
            raise TypeError("session must be an aiohttp.ClientSession or None")
        self._client_id = _validate_credential("client_id", client_id)
        self._zip_code = _validate_credential("zip_code", zip_code)
        self._session = session
        self._owns_session = session is None
        self._closed = False
        self._inflight_tasks: set[asyncio.Task[Any]] = set()
        self._timeout = _validate_async_cloud_timeout(timeout)
        self._max_response_bytes = validate_max_payload_bytes(
            max_response_bytes, name="max_response_bytes"
        )

    def _get_session(self) -> aiohttp.ClientSession:
        if self._owns_session:
            if self._closed:
                raise JustNimbusConnectionError("AsyncJustNimbusClient is closed")
            if self._session is None or self._session.closed:
                self._session = aiohttp.ClientSession()
            return self._session
        if self._session is None or self._session.closed:
            raise JustNimbusConnectionError("Injected aiohttp ClientSession is closed")
        return self._session

    async def close(self) -> None:
        """Cancel in-flight owned requests and close the managed HTTP session.

        Caller-provided sessions are never closed.
        """
        if self._owns_session:
            self._closed = True
            current = asyncio.current_task()
            pending = [t for t in self._inflight_tasks if t is not current]
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
            if self._session is not None:
                session = self._session
                self._session = None
                if not session.closed:
                    await session.close()

    async def __aenter__(self) -> AsyncJustNimbusClient:
        if self._owns_session:
            self._closed = False
            self._get_session()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        await self.close()

    async def get_data(self) -> JustNimbusModel:
        """Fetch current system data from the JustNimbus cloud API.

        Lazily creates an owned ``aiohttp.ClientSession`` when none was
        provided. Raises ``InvalidClientID`` on HTTP 404,
        ``JustNimbusConnectionError`` on closed sessions or network/proxy/
        redirect/parse/timeout errors, and ``JustNimbusError`` on other HTTP
        errors, oversized responses, or malformed payloads.
        """
        session = self._get_session()
        task = asyncio.current_task() if self._owns_session else None
        if task is not None:
            self._inflight_tasks.add(task)
        try:
            async with session.get(
                url=CLOUD_API_URL,
                params=_build_cloud_params(self._client_id, self._zip_code),
                timeout=self._timeout,
            ) as response:
                if response.status >= 400:
                    _raise_for_http_error(
                        response.status, response.reason, self._client_id
                    )
                charset = response.charset
                raw_bytes = await _read_bounded_async(
                    response, self._max_response_bytes
                )
        except aiohttp.TooManyRedirects:
            raise JustNimbusConnectionError(
                "Failed to fetch JustNimbus cloud data: too many redirects"
            ) from None
        except (aiohttp.ClientError, asyncio.TimeoutError, OSError) as error:
            _raise_connection_error(error)
        except RuntimeError:
            if session.closed:
                raise JustNimbusConnectionError(
                    "HTTP session closed during JustNimbus cloud request"
                ) from None
            raise
        finally:
            if task is not None:
                self._inflight_tasks.discard(task)

        return _decode_and_parse_cloud_payload(raw_bytes, encoding=charset)
