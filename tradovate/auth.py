from __future__ import annotations

import asyncio
import hashlib
import logging
import platform
import time
from datetime import datetime, timezone
from typing import Optional

import aiohttp

from config.settings import Settings
from tradovate.exceptions import AuthenticationError, TokenExpiredError
from tradovate.models import AccessTokenRequest, AccessTokenResponse

logger = logging.getLogger(__name__)


def _generate_device_id(username: str) -> str:
    """Generate a stable device ID from system info + username."""
    raw = f"{platform.system()}{platform.machine()}{username}"
    return hashlib.sha256(raw.encode()).hexdigest()


class TradovateAuth:
    """
    Manages Tradovate API token acquisition and automatic refresh.

    Tradovate returns two tokens on auth:
    - accessToken: used for REST calls and the trading WebSocket
    - mdAccessToken: used for the market data WebSocket
    """

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._access_token: str = ""
        self._md_access_token: str = ""
        self._expiration_time: Optional[float] = None  # Unix timestamp
        self._lock = asyncio.Lock()
        self._session: Optional[aiohttp.ClientSession] = None

    def set_session(self, session: aiohttp.ClientSession) -> None:
        self._session = session

    @property
    def is_authenticated(self) -> bool:
        return bool(self._access_token) and not self._is_expired()

    def _is_expired(self) -> bool:
        if self._expiration_time is None:
            return True
        return time.time() >= self._expiration_time - 60  # 60s buffer

    def _parse_expiration(self, expiration_str: Optional[str]) -> Optional[float]:
        if not expiration_str:
            # Default to 24 hours from now if not provided
            return time.time() + 86400
        try:
            # Format: "2026-04-13T22:30:00Z" or similar
            expiration_str = expiration_str.replace("Z", "+00:00")
            dt = datetime.fromisoformat(expiration_str)
            return dt.timestamp()
        except (ValueError, TypeError):
            return time.time() + 3600

    async def acquire_token(self) -> AccessTokenResponse:
        """POST /auth/accessTokenRequest and store tokens."""
        async with self._lock:
            s = self._settings
            device_id = _generate_device_id(s.username)

            payload = AccessTokenRequest(
                name=s.username,
                password=s.password,
                appId=s.app_id,
                appVersion=s.app_version,
                deviceId=device_id,
                cid=s.cid,
                sec=s.secret,
            )

            url = f"{s.rest_base_url}/auth/accessTokenRequest"
            logger.debug("Requesting access token from %s", url)

            try:
                assert self._session is not None, "HTTP session not set"
                async with self._session.post(
                    url,
                    json=payload.model_dump(),
                    headers={"Content-Type": "application/json"},
                ) as resp:
                    data = await resp.json()
            except Exception as exc:
                raise AuthenticationError(f"HTTP error during auth: {exc}") from exc

            response = AccessTokenResponse.model_validate(data)

            if response.errorText:
                raise AuthenticationError(f"Tradovate auth error: {response.errorText}")

            if not response.accessToken:
                raise AuthenticationError("No accessToken in auth response")

            self._access_token = response.accessToken
            self._md_access_token = response.mdAccessToken or response.accessToken
            self._expiration_time = self._parse_expiration(response.expirationTime)

            logger.info(
                "Authenticated as %s (expires %s)",
                response.name,
                response.expirationTime,
            )
            return response

    async def get_valid_token(self, kind: str = "access") -> str:
        """Return a valid token, refreshing if needed."""
        if self._is_expired():
            await self.acquire_token()
        if kind == "md":
            return self._md_access_token
        return self._access_token

    @property
    def authorization_header(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self._access_token}"}

    async def refresh_loop(self) -> None:
        """Long-running task that proactively refreshes the token before expiry."""
        while True:
            if self._expiration_time is not None:
                sleep_for = max(0, self._expiration_time - time.time() - 120)
                logger.debug("Auth refresh loop sleeping %.0fs", sleep_for)
                await asyncio.sleep(sleep_for)
            else:
                await asyncio.sleep(60)

            try:
                await self.acquire_token()
            except AuthenticationError as exc:
                logger.error("Token refresh failed: %s — retrying in 30s", exc)
                await asyncio.sleep(30)
