from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
import io
import json
import traceback
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp
from aiohttp import http_exceptions
from multidict import CIMultiDict, CIMultiDictProxy
import pytest
import requests
from yarl import URL

from justnimbus import (
    AsyncJustNimbusClient,
    InvalidClientID,
    JustNimbusClient,
    JustNimbusConnectionError,
    JustNimbusError,
)

_TEST_CLIENT_ID = "TESTCLIENT01"
_TEST_ZIP_CODE = "1234AB"
_TEST_URL = (
    f"https://dashboard.justnimbus.com/user/view.php"
    f"?system={_TEST_CLIENT_ID}&zip={_TEST_ZIP_CODE}&output=json"
)

_INVALID_CLOUD_TIMEOUTS: tuple[Any, ...] = (
    0,
    -1.0,
    float("nan"),
    float("inf"),
    True,
    "5",
    (1.0,),
    (1.0, 2.0, 3.0),
    (1.0, 0),
)

_INVALID_CREDENTIALS: tuple[Any, ...] = (
    None,
    123,
    "",
    "   ",
    "bad\nid",
    "bad\x00id",
    "bad\x7fid",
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


def _make_requests_response(
    body: bytes,
    *,
    status_code: int = 200,
    reason: str = "OK",
    encoding: str | None = "utf-8",
    url: str = _TEST_URL,
) -> requests.Response:
    response = requests.Response()
    response.status_code = status_code
    response.reason = reason
    response.encoding = encoding
    response.url = url
    response.raw = io.BytesIO(body)
    return response


def _make_request_info() -> aiohttp.RequestInfo:
    return aiohttp.RequestInfo(
        url=URL(_TEST_URL), method="GET", headers=CIMultiDictProxy(CIMultiDict())
    )


def _make_real_aiohttp_response(
    body: bytes,
    *,
    status: int = 200,
    reason: str = "OK",
    content_type: str = "application/json",
    stream_err: Exception | None = None,
) -> aiohttp.ClientResponse:
    loop = asyncio.get_running_loop()
    req_info = _make_request_info()
    response = aiohttp.ClientResponse(
        method="GET",
        url=req_info.url,
        writer=None,
        continue100=None,
        timer=aiohttp.helpers.TimerNoop(),
        request_info=req_info,
        traces=[],
        loop=loop,
        session=None,  # type: ignore[arg-type]  # unit-test ClientResponse without a live session
        stream_writer=MagicMock(output_size=0),
    )
    response.status = status
    response.reason = reason
    response._headers = CIMultiDictProxy(CIMultiDict({"Content-Type": content_type}))
    reader = aiohttp.StreamReader(
        protocol=MagicMock(_reading_paused=False), limit=2**16, loop=loop
    )
    if body:
        reader.feed_data(body)
    if stream_err is not None:
        reader.set_exception(stream_err)
    else:
        reader.feed_eof()
    response.content = reader
    return response


def _make_chunked_async_response(
    chunks: list[bytes], *, status: int = 200, charset: str | None = "utf-8"
) -> MagicMock:
    async def _iter_chunked(_chunk_size: int) -> AsyncIterator[bytes]:
        for chunk in chunks:
            yield chunk

    resp = MagicMock()
    resp.status = status
    resp.reason = "OK"
    resp.charset = charset
    resp.content.iter_chunked = _iter_chunked
    resp.__aenter__ = AsyncMock(return_value=resp)
    resp.__aexit__ = AsyncMock(return_value=False)
    return resp


@pytest.mark.parametrize("bad_timeout", _INVALID_CLOUD_TIMEOUTS)
def test_cloud_client_invalid_timeout_raises(bad_timeout: Any) -> None:
    with pytest.raises(ValueError):
        JustNimbusClient(_TEST_CLIENT_ID, _TEST_ZIP_CODE, timeout=bad_timeout)


@pytest.mark.parametrize("bad_value", _INVALID_CREDENTIALS)
def test_cloud_client_invalid_credentials_raise(bad_value: Any) -> None:
    with pytest.raises(ValueError):
        JustNimbusClient(bad_value, _TEST_ZIP_CODE)
    with pytest.raises(ValueError):
        JustNimbusClient(_TEST_CLIENT_ID, bad_value)


@pytest.mark.parametrize("bad_limit", [0, -1, True, "1024"])
def test_cloud_client_invalid_max_response_bytes_raises(bad_limit: Any) -> None:
    with pytest.raises(ValueError, match="max_response_bytes"):
        JustNimbusClient(_TEST_CLIENT_ID, _TEST_ZIP_CODE, max_response_bytes=bad_limit)


def test_cloud_client_default_and_custom_timeouts() -> None:
    payload_bytes = json.dumps(_sample_payload()).encode("utf-8")

    with patch(
        "justnimbus.cloud.requests.get",
        return_value=_make_requests_response(payload_bytes),
    ) as mock_get:
        data = JustNimbusClient(f" {_TEST_CLIENT_ID} ", f" {_TEST_ZIP_CODE} ").get_data()

    mock_get.assert_called_once_with(
        url="https://dashboard.justnimbus.com/user/view.php",
        params={"system": _TEST_CLIENT_ID, "zip": _TEST_ZIP_CODE, "output": "json"},
        timeout=10.0,
        stream=True,
    )
    assert data.reservoir_content == 3749.0
    assert data.pump_type == "Hydrofoor"

    with patch(
        "justnimbus.cloud.requests.get",
        return_value=_make_requests_response(payload_bytes),
    ) as mock_get:
        JustNimbusClient(_TEST_CLIENT_ID, _TEST_ZIP_CODE, timeout=(2.0, 5.0)).get_data()
    assert mock_get.call_args.kwargs["timeout"] == (2.0, 5.0)

    with patch(
        "justnimbus.cloud.requests.get",
        return_value=_make_requests_response(payload_bytes),
    ) as mock_get:
        JustNimbusClient(_TEST_CLIENT_ID, _TEST_ZIP_CODE, timeout=None).get_data()
    assert mock_get.call_args.kwargs["timeout"] is None


def test_cloud_client_chunk_boundaries_and_charset_fallback() -> None:
    payload_bytes = json.dumps(_sample_payload()).encode("utf-8")

    exact_resp = MagicMock()
    exact_resp.status_code = 200
    exact_resp.encoding = "utf-8"
    exact_resp.__enter__.return_value = exact_resp
    exact_resp.iter_content.return_value = [b"", payload_bytes[:20], payload_bytes[20:]]
    with patch("justnimbus.cloud.requests.get", return_value=exact_resp):
        data = JustNimbusClient(
            _TEST_CLIENT_ID, _TEST_ZIP_CODE, max_response_bytes=len(payload_bytes)
        ).get_data()
    assert data.reservoir_capacity == 4500.0

    # Cumulative multi-chunk overflow where each individual chunk is under the limit.
    multi_chunk_resp = MagicMock()
    multi_chunk_resp.status_code = 200
    multi_chunk_resp.encoding = "utf-8"
    multi_chunk_resp.__enter__.return_value = multi_chunk_resp
    multi_chunk_resp.iter_content.return_value = [b"a" * 20, b"b" * 20]
    with patch("justnimbus.cloud.requests.get", return_value=multi_chunk_resp):
        with pytest.raises(JustNimbusError, match="exceeded 32 bytes"):
            JustNimbusClient(
                _TEST_CLIENT_ID, _TEST_ZIP_CODE, max_response_bytes=32
            ).get_data()

    latin1_payload = _sample_payload()
    latin1_payload[0]["pump_type"] = "Hydrof\u00f6\u00f6r"
    latin1_bytes = json.dumps(latin1_payload, ensure_ascii=False).encode("iso-8859-1")
    with patch(
        "justnimbus.cloud.requests.get",
        return_value=_make_requests_response(latin1_bytes, encoding="iso-8859-1"),
    ):
        latin1_data = JustNimbusClient(_TEST_CLIENT_ID, _TEST_ZIP_CODE).get_data()
    assert latin1_data.pump_type == "Hydrof\u00f6\u00f6r"


def test_cloud_client_404_raises_invalid_client_id() -> None:
    resp = _make_requests_response(b"not found", status_code=404, reason="Not Found")

    with patch("justnimbus.cloud.requests.get", return_value=resp):
        with pytest.raises(InvalidClientID) as exc_info:
            JustNimbusClient("BADID", _TEST_ZIP_CODE).get_data()
    assert exc_info.value.client_id == "BADID"
    assert exc_info.value.__cause__ is None


def test_cloud_client_http_500_redacts_credentials_and_tracebacks() -> None:
    resp = _make_requests_response(
        b"err",
        status_code=500,
        reason="Internal\r\nError",
    )
    with patch("justnimbus.cloud.requests.get", return_value=resp):
        try:
            JustNimbusClient(_TEST_CLIENT_ID, _TEST_ZIP_CODE).get_data()
        except JustNimbusError as err:
            tb = traceback.format_exc()
            assert type(err) is JustNimbusError
            assert err.__cause__ is None
            assert "HTTP 500" in str(err)
            assert "\n" not in str(err)
            assert _TEST_CLIENT_ID not in tb
            assert _TEST_ZIP_CODE not in tb
        else:
            pytest.fail("Expected JustNimbusError")

    no_reason_resp = _make_requests_response(b"err", status_code=502, reason="")
    with patch("justnimbus.cloud.requests.get", return_value=no_reason_resp):
        with pytest.raises(JustNimbusError) as no_reason_exc:
            JustNimbusClient(_TEST_CLIENT_ID, _TEST_ZIP_CODE).get_data()
    assert str(no_reason_exc.value) == "JustNimbus cloud API returned HTTP 502"

    orphan_http_err = requests.HTTPError(
        f"Failed for {_TEST_URL}",
        response=None,
    )
    with patch("justnimbus.cloud.requests.get", side_effect=orphan_http_err):
        try:
            JustNimbusClient(_TEST_CLIENT_ID, _TEST_ZIP_CODE).get_data()
        except JustNimbusError as err:
            tb = traceback.format_exc()
            assert type(err) is JustNimbusError
            assert _TEST_CLIENT_ID not in tb
            assert _TEST_ZIP_CODE not in tb
        else:
            pytest.fail("Expected JustNimbusError")


def test_cloud_client_network_redirect_and_malformed_response_errors() -> None:
    net_err = requests.ConnectionError(f"HTTPSConnectionPool: {_TEST_URL}")
    with patch("justnimbus.cloud.requests.get", side_effect=net_err):
        try:
            JustNimbusClient(_TEST_CLIENT_ID, _TEST_ZIP_CODE).get_data()
        except JustNimbusConnectionError as err:
            tb = traceback.format_exc()
            assert err.__cause__ is None
            assert _TEST_CLIENT_ID not in tb
            assert _TEST_ZIP_CODE not in tb
        else:
            pytest.fail("Expected JustNimbusConnectionError")

    # Malformed redirect Location header in requests raises bare ValueError.
    with patch(
        "justnimbus.cloud.requests.get", side_effect=ValueError("Invalid IPv6 URL")
    ):
        with pytest.raises(JustNimbusError) as redirect_url_exc:
            JustNimbusClient(_TEST_CLIENT_ID, _TEST_ZIP_CODE).get_data()
    assert type(redirect_url_exc.value) is JustNimbusError

    nested_json = b"[" * 2000 + b"]" * 2000
    huge_date_payload = _sample_payload()
    huge_date_payload[0]["system_last_update"] = "x" * 1000
    huge_date_bytes = json.dumps(huge_date_payload).encode("utf-8")

    for bad_body in (
        b"[]",
        b"[{}]",
        b"null",
        b'{"error": "bad"}',
        b'"not-a-list"',
        b'["not-a-dict"]',
        b"<html>maintenance</html>",
        b"\xff\xfe",
        nested_json,
        huge_date_bytes,
    ):
        with patch(
            "justnimbus.cloud.requests.get",
            return_value=_make_requests_response(bad_body),
        ):
            with pytest.raises(JustNimbusError) as parse_exc:
                JustNimbusClient(_TEST_CLIENT_ID, _TEST_ZIP_CODE).get_data()
        assert type(parse_exc.value) is JustNimbusError
        assert len(str(parse_exc.value)) <= 320


def test_async_cloud_client_invalid_session_raises() -> None:
    invalid_session: Any = "not-a-session"
    with pytest.raises(TypeError, match="ClientSession"):
        AsyncJustNimbusClient(
            _TEST_CLIENT_ID, _TEST_ZIP_CODE, session=invalid_session
        )


@pytest.mark.parametrize("bad_value", _INVALID_CREDENTIALS)
def test_async_cloud_client_invalid_credentials_raise(bad_value: Any) -> None:
    with pytest.raises(ValueError):
        AsyncJustNimbusClient(bad_value, _TEST_ZIP_CODE)
    with pytest.raises(ValueError):
        AsyncJustNimbusClient(_TEST_CLIENT_ID, bad_value)


@pytest.mark.parametrize("bad_limit", [0, -1, True, "1024"])
def test_async_cloud_client_invalid_max_response_bytes_raises(bad_limit: Any) -> None:
    with pytest.raises(ValueError, match="max_response_bytes"):
        AsyncJustNimbusClient(
            _TEST_CLIENT_ID, _TEST_ZIP_CODE, max_response_bytes=bad_limit
        )


@pytest.mark.parametrize(
    "bad_timeout",
    [
        *_INVALID_CLOUD_TIMEOUTS,
        aiohttp.ClientTimeout(total=-1.0),
        aiohttp.ClientTimeout(connect=0.0),
        aiohttp.ClientTimeout(sock_connect=float("inf")),
        aiohttp.ClientTimeout(sock_read=float("nan")),
        aiohttp.ClientTimeout(ceil_threshold=-1.0),
    ],
)
def test_async_cloud_client_invalid_timeout_raises(bad_timeout: Any) -> None:
    with pytest.raises(ValueError):
        AsyncJustNimbusClient(_TEST_CLIENT_ID, _TEST_ZIP_CODE, timeout=bad_timeout)


async def test_async_cloud_client_injected_session_and_timeouts() -> None:
    payload_bytes = json.dumps(_sample_payload()).encode("utf-8")

    async with aiohttp.ClientSession() as session:
        with patch.object(
            session,
            "get",
            return_value=_make_chunked_async_response(
                [b"", payload_bytes[:20], payload_bytes[20:]]
            ),
        ) as mock_get:
            async with AsyncJustNimbusClient(
                f" {_TEST_CLIENT_ID} ",
                f" {_TEST_ZIP_CODE} ",
                session=session,
                max_response_bytes=len(payload_bytes),
            ) as client:
                data = await client.get_data()
            await client.close()

        assert not session.closed
        mock_get.assert_called_once_with(
            url="https://dashboard.justnimbus.com/user/view.php",
            params={"system": _TEST_CLIENT_ID, "zip": _TEST_ZIP_CODE, "output": "json"},
            timeout=aiohttp.ClientTimeout(total=10.0),
        )
        assert data.reservoir_content == 3749.0
        assert data.pump_type == "Hydrofoor"

        with patch.object(
            session, "get", return_value=_make_real_aiohttp_response(payload_bytes)
        ) as mock_get:
            await AsyncJustNimbusClient(
                _TEST_CLIENT_ID, _TEST_ZIP_CODE, session=session, timeout=(2.0, 5.0)
            ).get_data()
        assert mock_get.call_args.kwargs["timeout"] == aiohttp.ClientTimeout(
            connect=2.0, sock_connect=2.0, sock_read=5.0
        )

        with patch.object(
            session, "get", return_value=_make_real_aiohttp_response(payload_bytes)
        ) as mock_get:
            await AsyncJustNimbusClient(
                _TEST_CLIENT_ID, _TEST_ZIP_CODE, session=session, timeout=None
            ).get_data()
        assert mock_get.call_args.kwargs["timeout"] == aiohttp.ClientTimeout(total=None)

        custom_timeout = aiohttp.ClientTimeout(total=3.5)
        with patch.object(
            session, "get", return_value=_make_real_aiohttp_response(payload_bytes)
        ) as mock_get:
            await AsyncJustNimbusClient(
                _TEST_CLIENT_ID, _TEST_ZIP_CODE, session=session, timeout=custom_timeout
            ).get_data()
        assert mock_get.call_args.kwargs["timeout"] is custom_timeout


async def test_async_cloud_client_real_aiohttp_responses_and_errors() -> None:
    payload_bytes = json.dumps(_sample_payload()).encode("utf-8")

    async with aiohttp.ClientSession() as session:
        client = AsyncJustNimbusClient(_TEST_CLIENT_ID, _TEST_ZIP_CODE, session=session)

        with patch.object(
            session,
            "get",
            return_value=_make_real_aiohttp_response(
                payload_bytes, content_type="text/html"
            ),
        ):
            data = await client.get_data()
        assert data.reservoir_content == 3749.0

        latin1_payload = _sample_payload()
        latin1_payload[0]["pump_type"] = "Hydrof\u00f6\u00f6r"
        latin1_bytes = json.dumps(latin1_payload, ensure_ascii=False).encode(
            "iso-8859-1"
        )
        with patch.object(
            session,
            "get",
            return_value=_make_real_aiohttp_response(
                latin1_bytes, content_type="text/html; charset=iso-8859-1"
            ),
        ):
            latin1_data = await client.get_data()
        assert latin1_data.pump_type == "Hydrof\u00f6\u00f6r"

        nested_json = b"[" * 2000 + b"]" * 2000
        for bad_body in (
            b"<html>maintenance</html>",
            b"\xff\xfe",
            b"[]",
            b"[{}]",
            b"null",
            b'"not-a-list"',
            b'["not-a-dict"]',
            nested_json,
        ):
            with patch.object(
                session,
                "get",
                return_value=_make_real_aiohttp_response(
                    bad_body, content_type="text/html"
                ),
            ):
                with pytest.raises(JustNimbusError) as parse_exc:
                    await client.get_data()
            assert type(parse_exc.value) is JustNimbusError

        small_client = AsyncJustNimbusClient(
            _TEST_CLIENT_ID, _TEST_ZIP_CODE, session=session, max_response_bytes=32
        )
        with patch.object(
            session,
            "get",
            return_value=_make_chunked_async_response([b"a" * 20, b"b" * 20]),
        ):
            with pytest.raises(JustNimbusError, match="exceeded 32 bytes"):
                await small_client.get_data()

        with patch.object(
            session,
            "get",
            return_value=_make_real_aiohttp_response(
                b"not found", status=404, reason="Not Found"
            ),
        ):
            with pytest.raises(InvalidClientID) as not_found_exc:
                await client.get_data()
        assert not_found_exc.value.client_id == _TEST_CLIENT_ID
        assert not_found_exc.value.__cause__ is None

        with patch.object(
            session,
            "get",
            return_value=_make_real_aiohttp_response(
                b"err", status=500, reason="Internal\r\nError"
            ),
        ):
            try:
                await client.get_data()
            except JustNimbusError as err:
                tb = traceback.format_exc()
                assert type(err) is JustNimbusError
                assert err.__cause__ is None
                assert "HTTP 500" in str(err)
                assert "\n" not in str(err)
                assert _TEST_CLIENT_ID not in tb
                assert _TEST_ZIP_CODE not in tb
            else:
                pytest.fail("Expected JustNimbusError")

        payload_err = aiohttp.ClientPayloadError("truncated body")
        with patch.object(
            session,
            "get",
            return_value=_make_real_aiohttp_response(
                b"partial", stream_err=payload_err
            ),
        ):
            with pytest.raises(JustNimbusConnectionError) as payload_exc:
                await client.get_data()
        assert payload_exc.value.__cause__ is None


async def test_async_cloud_client_owned_session_lifecycle_and_reentry() -> None:
    payload_bytes = json.dumps(_sample_payload()).encode("utf-8")
    created_sessions: list[aiohttp.ClientSession] = []
    real_session_cls = aiohttp.ClientSession

    def _track_session(*args: Any, **kwargs: Any) -> aiohttp.ClientSession:
        sess = real_session_cls(*args, **kwargs)
        sess.get = MagicMock(  # type: ignore[method-assign]  # stub HTTP transport on real session
            side_effect=lambda *_a, **_kw: _make_real_aiohttp_response(payload_bytes)
        )
        created_sessions.append(sess)
        return sess

    with patch("justnimbus.cloud.aiohttp.ClientSession", side_effect=_track_session):
        client = AsyncJustNimbusClient(_TEST_CLIENT_ID, _TEST_ZIP_CODE)
        results = await asyncio.gather(client.get_data(), client.get_data())
        assert [r.reservoir_capacity for r in results] == [4500.0, 4500.0]
        assert len(created_sessions) == 1
        assert not created_sessions[0].closed

        await client.close()
        assert created_sessions[0].closed
        await client.close()

        with pytest.raises(JustNimbusConnectionError, match="closed"):
            await client.get_data()
        assert len(created_sessions) == 1

        async with client:
            data = await client.get_data()
            assert data.reservoir_content == 3749.0
        assert len(created_sessions) == 2
        assert created_sessions[1].closed


async def test_async_cloud_client_close_cancels_inflight_owned_request() -> None:
    started = asyncio.Event()
    blocked = asyncio.Event()

    async def _hanging_iter(_chunk_size: int) -> AsyncIterator[bytes]:
        started.set()
        await blocked.wait()
        yield b""

    resp = MagicMock()
    resp.status = 200
    resp.reason = "OK"
    resp.charset = "utf-8"
    resp.content.iter_chunked = _hanging_iter
    resp.__aenter__ = AsyncMock(return_value=resp)
    resp.__aexit__ = AsyncMock(return_value=False)

    real_session_cls = aiohttp.ClientSession

    def _track_session(*args: Any, **kwargs: Any) -> aiohttp.ClientSession:
        sess = real_session_cls(*args, **kwargs)
        sess.get = MagicMock(return_value=resp)  # type: ignore[method-assign]  # stub HTTP transport on real session
        return sess

    with patch("justnimbus.cloud.aiohttp.ClientSession", side_effect=_track_session):
        client = AsyncJustNimbusClient(_TEST_CLIENT_ID, _TEST_ZIP_CODE, timeout=None)
        req_task = asyncio.create_task(client.get_data())
        await started.wait()
        await asyncio.wait_for(client.close(), timeout=2.0)
        assert req_task.cancelled()


async def test_async_cloud_client_owned_session_externally_closed() -> None:
    payload_bytes = json.dumps(_sample_payload()).encode("utf-8")
    created_sessions: list[aiohttp.ClientSession] = []
    real_session_cls = aiohttp.ClientSession

    def _track_session(*args: Any, **kwargs: Any) -> aiohttp.ClientSession:
        sess = real_session_cls(*args, **kwargs)
        sess.get = MagicMock(  # type: ignore[method-assign]  # stub HTTP transport on real session
            side_effect=lambda *_a, **_kw: _make_real_aiohttp_response(payload_bytes)
        )
        created_sessions.append(sess)
        return sess

    with patch("justnimbus.cloud.aiohttp.ClientSession", side_effect=_track_session):
        client = AsyncJustNimbusClient(_TEST_CLIENT_ID, _TEST_ZIP_CODE)
        await client.get_data()
        assert len(created_sessions) == 1
        await created_sessions[0].close()

        await client.close()
        assert len(created_sessions) == 1

        async with client:
            await created_sessions[1].close()
            data = await client.get_data()
            assert data.reservoir_content == 3749.0
        assert len(created_sessions) == 3
        assert created_sessions[2].closed


async def test_async_cloud_client_closed_injected_session_raises() -> None:
    session = aiohttp.ClientSession()
    await session.close()
    client = AsyncJustNimbusClient(_TEST_CLIENT_ID, _TEST_ZIP_CODE, session=session)

    with patch("justnimbus.cloud.aiohttp.ClientSession") as mock_session_cls:
        with pytest.raises(JustNimbusConnectionError, match="closed"):
            await client.get_data()
        mock_session_cls.assert_not_called()

    live_session = aiohttp.ClientSession()
    client2 = AsyncJustNimbusClient(
        _TEST_CLIENT_ID, _TEST_ZIP_CODE, session=live_session
    )

    cm = MagicMock()

    async def _close_during_enter() -> Any:
        await live_session.close()
        raise RuntimeError("Session is closed")

    cm.__aenter__ = AsyncMock(side_effect=_close_during_enter)
    cm.__aexit__ = AsyncMock(return_value=False)

    with patch.object(live_session, "get", return_value=cm):
        with pytest.raises(JustNimbusConnectionError, match="closed"):
            await client2.get_data()

    async with aiohttp.ClientSession() as other_session:
        client3 = AsyncJustNimbusClient(
            _TEST_CLIENT_ID, _TEST_ZIP_CODE, session=other_session
        )
        with patch.object(
            other_session, "get", side_effect=RuntimeError("unexpected bug")
        ):
            with pytest.raises(RuntimeError, match="unexpected bug"):
                await client3.get_data()


async def test_async_cloud_client_proxy_redirect_parse_timeout_and_redaction() -> None:
    req_info = _make_request_info()

    async with aiohttp.ClientSession() as session:
        client = AsyncJustNimbusClient(_TEST_CLIENT_ID, _TEST_ZIP_CODE, session=session)

        proxy_404 = aiohttp.ClientHttpProxyError(
            request_info=req_info,
            history=(),
            status=404,
            message="Proxy Not Found",
        )
        malformed_http = aiohttp.ClientResponseError(
            request_info=req_info,
            history=(),
            status=400,
            message="Bad status line",
        )
        malformed_http.__cause__ = http_exceptions.BadStatusLine("garbage")
        for err in (
            proxy_404,
            malformed_http,
            aiohttp.ClientConnectionError(f"Connection failed for {_TEST_URL}"),
            OSError("network unreachable"),
        ):
            with patch.object(session, "get", side_effect=err):
                try:
                    await client.get_data()
                except JustNimbusConnectionError as conn_err:
                    tb = traceback.format_exc()
                    assert conn_err.__cause__ is None
                    assert _TEST_CLIENT_ID not in tb
                    assert _TEST_ZIP_CODE not in tb
                else:
                    pytest.fail("Expected JustNimbusConnectionError")

        redirect_err = aiohttp.TooManyRedirects(
            request_info=req_info,
            history=(),
            status=0,
            message="",
        )
        with patch.object(session, "get", side_effect=redirect_err):
            try:
                await client.get_data()
            except JustNimbusConnectionError as redirect_exc:
                tb = traceback.format_exc()
                assert (
                    str(redirect_exc)
                    == "Failed to fetch JustNimbus cloud data: too many redirects"
                )
                assert redirect_exc.__cause__ is None
                assert _TEST_CLIENT_ID not in tb
                assert _TEST_ZIP_CODE not in tb
            else:
                pytest.fail("Expected JustNimbusConnectionError")

        bare_timeout = asyncio.TimeoutError()
        with patch.object(session, "get", side_effect=bare_timeout):
            with pytest.raises(JustNimbusConnectionError) as timeout_exc:
                await client.get_data()
        assert (
            str(timeout_exc.value)
            == "Failed to fetch JustNimbus cloud data: timed out"
        )
        assert timeout_exc.value.__cause__ is None
