"""Tests for _validate_token — the core of the config/options flow. Mocks the
aiohttp session so no real HA instance or network is needed."""
import json
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp
import pytest

from custom_components.voltahub.config_flow import _validate_token


def _fake_session(status: int, payload: dict | None = None, raise_exc: Exception | None = None):
    session = MagicMock()

    @asynccontextmanager
    async def _get(*args, **kwargs):
        if raise_exc:
            raise raise_exc
        resp = MagicMock()
        resp.status = status
        resp.json = AsyncMock(return_value=payload or {})
        yield resp

    session.get = _get
    return session


@pytest.mark.asyncio
async def test_validate_token_rejects_bad_prefix():
    error, device_id = await _validate_token(hass=None, token="not_a_valid_token")
    assert error == "invalid_token"
    assert device_id is None


@pytest.mark.asyncio
async def test_validate_token_success():
    session = _fake_session(200, {"device_id": "abc123"})
    with patch("custom_components.voltahub.config_flow.async_get_clientsession", return_value=session):
        error, device_id = await _validate_token(hass=MagicMock(), token="vh_br_xyz")
    assert error is None
    assert device_id == "abc123"


@pytest.mark.asyncio
async def test_validate_token_401_is_invalid_token():
    session = _fake_session(401)
    with patch("custom_components.voltahub.config_flow.async_get_clientsession", return_value=session):
        error, device_id = await _validate_token(hass=MagicMock(), token="vh_br_xyz")
    assert error == "invalid_token"
    assert device_id is None


@pytest.mark.asyncio
async def test_validate_token_500_is_cannot_connect():
    session = _fake_session(500)
    with patch("custom_components.voltahub.config_flow.async_get_clientsession", return_value=session):
        error, device_id = await _validate_token(hass=MagicMock(), token="vh_br_xyz")
    assert error == "cannot_connect"
    assert device_id is None


@pytest.mark.asyncio
async def test_validate_token_connection_error_is_cannot_connect():
    session = _fake_session(0, raise_exc=aiohttp.ClientConnectorError(MagicMock(), OSError("boom")))
    with patch("custom_components.voltahub.config_flow.async_get_clientsession", return_value=session):
        error, device_id = await _validate_token(hass=MagicMock(), token="vh_br_xyz")
    assert error == "cannot_connect"
    assert device_id is None


@pytest.mark.asyncio
async def test_validate_token_unexpected_error_propagates():
    """An unexpected error (e.g. a programming error) must not be silently
    shown as 'cannot_connect' — it must stay visible so it doesn't disappear
    behind a misleading error message."""
    session = _fake_session(0, raise_exc=ValueError("something unexpected"))
    with patch("custom_components.voltahub.config_flow.async_get_clientsession", return_value=session):
        with pytest.raises(ValueError):
            await _validate_token(hass=MagicMock(), token="vh_br_xyz")
