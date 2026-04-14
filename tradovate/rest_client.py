from __future__ import annotations

import logging
from typing import Any, Optional

import aiohttp

from tradovate.auth import TradovateAuth
from tradovate.exceptions import (
    AuthenticationError,
    ContractNotFoundError,
    OrderRejectedError,
    RateLimitError,
    TradovateError,
)
from tradovate.models import Account, Contract, Fill, OrderResponse, PlaceOrderRequest

logger = logging.getLogger(__name__)


class TradovateRESTClient:
    """
    Async wrapper for the Tradovate REST API.

    All methods automatically inject a valid Bearer token and handle
    common HTTP error codes.
    """

    def __init__(self, auth: TradovateAuth, base_url: str, session: aiohttp.ClientSession) -> None:
        self._auth = auth
        self._base_url = base_url
        self._session = session

    async def _request(
        self,
        method: str,
        path: str,
        params: Optional[dict] = None,
        json: Optional[dict] = None,
    ) -> Any:
        token = await self._auth.get_valid_token()
        headers = {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "Accept": "application/json",
        }
        url = f"{self._base_url}{path}"
        logger.debug("%s %s params=%s", method, path, params)

        try:
            async with self._session.request(
                method, url, headers=headers, params=params, json=json
            ) as resp:
                if resp.status == 401:
                    raise AuthenticationError("Token rejected — re-authenticate")
                if resp.status == 429:
                    raise RateLimitError("Rate limit exceeded")
                if resp.status >= 500:
                    text = await resp.text()
                    raise TradovateError(f"Server error {resp.status}: {text}")

                data = await resp.json()
                return data
        except (AuthenticationError, RateLimitError, TradovateError):
            raise
        except Exception as exc:
            raise TradovateError(f"Request failed: {exc}") from exc

    # ------------------------------------------------------------------ #
    # Account
    # ------------------------------------------------------------------ #

    async def get_accounts(self) -> list[Account]:
        """GET /account/list — returns all accounts for this user."""
        data = await self._request("GET", "/account/list")
        if not isinstance(data, list):
            raise TradovateError(f"Unexpected account list response: {data}")
        return [Account.model_validate(item) for item in data]

    # ------------------------------------------------------------------ #
    # Contracts
    # ------------------------------------------------------------------ #

    async def find_contract(self, name: str) -> Contract:
        """GET /contract/find?name={name} — find a contract by symbol."""
        data = await self._request("GET", "/contract/find", params={"name": name})
        if not data:
            raise ContractNotFoundError(f"No contract found for symbol: {name}")
        if isinstance(data, list):
            data = data[0]
        return Contract.model_validate(data)

    async def get_contract_by_id(self, contract_id: int) -> Contract:
        """GET /contract/item?id={id}"""
        data = await self._request("GET", "/contract/item", params={"id": contract_id})
        return Contract.model_validate(data)

    # ------------------------------------------------------------------ #
    # Orders
    # ------------------------------------------------------------------ #

    async def place_order(self, request: PlaceOrderRequest) -> OrderResponse:
        """POST /order/placeOrder."""
        payload = request.model_dump(exclude_none=True)
        data = await self._request("POST", "/order/placeOrder", json=payload)
        logger.debug("placeOrder response: %s", data)

        response = OrderResponse.model_validate(data)
        if response.errorText or response.failureReason:
            raise OrderRejectedError(
                response.errorText or response.failureReason or "Order rejected"
            )
        return response

    async def cancel_order(self, order_id: int) -> dict:
        """POST /order/cancelOrder."""
        return await self._request("POST", "/order/cancelOrder", json={"orderId": order_id})

    async def get_open_orders(self) -> list[dict]:
        """GET /order/list."""
        data = await self._request("GET", "/order/list")
        if not isinstance(data, list):
            return []
        return data

    # ------------------------------------------------------------------ #
    # Positions
    # ------------------------------------------------------------------ #

    async def get_positions(self) -> list[dict]:
        """GET /position/list."""
        data = await self._request("GET", "/position/list")
        if not isinstance(data, list):
            return []
        return data

    # ------------------------------------------------------------------ #
    # Market data snapshot (REST fallback — not real-time)
    # ------------------------------------------------------------------ #

    async def get_quote_snapshot(self, contract_id: int) -> dict:
        """GET /md/getQuote?contractId={id} — single REST quote snapshot."""
        return await self._request("GET", "/md/getQuote", params={"contractId": contract_id})
