from __future__ import annotations

import asyncio
import json
import logging
from typing import Any, Optional

import websockets
from websockets.exceptions import ConnectionClosed

from engine.event_bus import EventBus, EventType
from tradovate.auth import TradovateAuth
from tradovate.models import Fill, Quote

logger = logging.getLogger(__name__)

# Tradovate WS heartbeat interval in seconds
HEARTBEAT_INTERVAL = 2.5
# Reconnection delays (seconds): 1, 2, 4, 8, 16, 30, 30, ...
RECONNECT_DELAYS = [1, 2, 4, 8, 16, 30]


def _next_delay(attempt: int) -> float:
    return float(RECONNECT_DELAYS[min(attempt, len(RECONNECT_DELAYS) - 1)])


class _TradovateSocket:
    """
    Base WebSocket connection to a single Tradovate endpoint.

    Tradovate WS frame protocol:
    - Incoming discriminator chars: o=open, a=array data, h=heartbeat, c=close
    - On 'o': send auth frame  "authorize\\n0\\n\\n{token}"
    - On 'h': send heartbeat   "[]"
    - On 'a': JSON-parse the rest, dispatch to handlers
    - Outgoing request format: "{endpoint}\\n{id}\\n\\n{json_body}"
    """

    def __init__(self, url: str, name: str) -> None:
        self._url = url
        self._name = name
        self._ws: Optional[Any] = None
        self._request_id = 1
        self._handlers: list = []
        self._connected = False
        self._heartbeat_task: Optional[asyncio.Task] = None

    async def _get_token(self) -> str:
        raise NotImplementedError

    def _next_id(self) -> int:
        rid = self._request_id
        self._request_id += 1
        return rid

    async def _send_request(self, endpoint: str, body: Optional[dict] = None) -> int:
        rid = self._next_id()
        body_str = json.dumps(body) if body else ""
        frame = f"{endpoint}\n{rid}\n\n{body_str}"
        if self._ws:
            await self._ws.send(frame)
        return rid

    async def _heartbeat_loop(self) -> None:
        while self._connected:
            await asyncio.sleep(HEARTBEAT_INTERVAL)
            if self._ws and self._connected:
                try:
                    await self._ws.send("[]")
                except Exception:
                    break

    def _parse_frames(self, raw: str) -> list[dict]:
        """Parse a Tradovate WS message into a list of event dicts."""
        if not raw or raw == "[]":
            return []

        discriminator = raw[0]
        if discriminator in ("o", "h", "c"):
            return []

        if discriminator == "a":
            try:
                items = json.loads(raw[1:])
                return items if isinstance(items, list) else [items]
            except json.JSONDecodeError:
                logger.warning("[%s] Could not parse WS frame: %.120s", self._name, raw)
                return []
        return []

    async def connect_and_run(self, on_message) -> None:
        """Connect (with reconnect), authorize, and run receive loop."""
        attempt = 0
        while True:
            try:
                async with websockets.connect(self._url) as ws:
                    self._ws = ws
                    self._connected = True
                    attempt = 0
                    logger.info("[%s] WebSocket connected", self._name)

                    # Wait for 'o' (open) frame then authorize
                    raw = await ws.recv()
                    if raw.startswith("o"):
                        token = await self._get_token()
                        await ws.send(f"authorize\n0\n\n{token}")
                        logger.debug("[%s] Auth frame sent", self._name)

                    # Start heartbeat
                    self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())

                    async for raw_msg in ws:
                        frames = self._parse_frames(raw_msg)
                        for frame in frames:
                            await on_message(frame)

            except ConnectionClosed as exc:
                logger.warning("[%s] Connection closed: %s", self._name, exc)
            except Exception as exc:
                logger.error("[%s] Connection error: %s", self._name, exc)
            finally:
                self._connected = False
                if self._heartbeat_task:
                    self._heartbeat_task.cancel()
                self._ws = None

            delay = _next_delay(attempt)
            attempt += 1
            logger.info("[%s] Reconnecting in %.0fs (attempt %d)...", self._name, delay, attempt)
            await asyncio.sleep(delay)

    async def send_request(self, endpoint: str, body: Optional[dict] = None) -> int:
        return await self._send_request(endpoint, body)

    async def disconnect(self) -> None:
        self._connected = False
        if self._heartbeat_task:
            self._heartbeat_task.cancel()
        if self._ws:
            await self._ws.close()


class TradovateWebSocketClient:
    """
    Manages the two Tradovate WebSocket feeds:
    - Market data (md.tradovateapi.com) — quotes, DOM
    - Trading (demo/live.tradovateapi.com) — fills, order updates
    """

    def __init__(
        self,
        auth: TradovateAuth,
        md_url: str,
        trading_url: str,
        event_bus: EventBus,
    ) -> None:
        self._auth = auth
        self._event_bus = event_bus

        # Inner socket objects
        self._md_socket = _MdSocket(auth, md_url)
        self._trading_socket = _TradingSocket(auth, trading_url, event_bus)

        self._subscribed_quotes: set[int] = set()

    async def subscribe_quote(self, symbol: str, contract_id: int) -> None:
        """Subscribe to real-time quotes for a symbol."""
        self._md_socket.add_quote_subscription(symbol, contract_id, self._on_quote)
        logger.info("Subscribed to quotes: %s (contractId=%d)", symbol, contract_id)

    async def _on_quote(self, quote: Quote) -> None:
        await self._event_bus.publish(EventType.QUOTE_RECEIVED, quote)

    async def run_md(self) -> None:
        """Run the market data WebSocket loop (blocking, reconnects automatically)."""
        await self._md_socket.run()

    async def run_trading(self) -> None:
        """Run the trading WebSocket loop (blocking, reconnects automatically)."""
        await self._trading_socket.run()

    async def disconnect(self) -> None:
        await self._md_socket.disconnect()
        await self._trading_socket.disconnect()


class _MdSocket(_TradovateSocket):
    """Market data WebSocket — subscribes to quotes and DOM."""

    def __init__(self, auth: TradovateAuth, url: str) -> None:
        super().__init__(url, "MarketData")
        self._auth = auth
        self._quote_subs: list[tuple[str, int, Any]] = []  # (symbol, contractId, callback)

    async def _get_token(self) -> str:
        return await self._auth.get_valid_token("md")

    def add_quote_subscription(self, symbol: str, contract_id: int, callback) -> None:
        self._quote_subs.append((symbol, contract_id, callback))

    async def run(self) -> None:
        await self.connect_and_run(self._on_message)

    async def _on_connected(self) -> None:
        """Re-subscribe after connection/reconnection."""
        for symbol, contract_id, _ in self._quote_subs:
            await self._send_request(
                "md/subscribeQuote",
                {"symbol": symbol, "contractId": contract_id},
            )
            logger.debug("[MarketData] Subscribed quote: %s", symbol)

    async def connect_and_run(self, on_message) -> None:
        """Override to add re-subscription after auth."""
        attempt = 0
        while True:
            try:
                async with websockets.connect(self._url) as ws:
                    self._ws = ws
                    self._connected = True
                    attempt = 0
                    logger.info("[MarketData] WebSocket connected")

                    raw = await ws.recv()
                    if raw.startswith("o"):
                        token = await self._get_token()
                        await ws.send(f"authorize\n0\n\n{token}")

                    # Wait for auth ack
                    raw = await ws.recv()
                    frames = self._parse_frames(raw)
                    for frame in frames:
                        if frame.get("i") == 0 and frame.get("s") == 200:
                            logger.info("[MarketData] Authorized")

                    # Re-subscribe to quotes
                    await self._on_connected()

                    self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())

                    async for raw_msg in ws:
                        if raw_msg == "h":
                            continue
                        frames = self._parse_frames(raw_msg)
                        for frame in frames:
                            await on_message(frame)

            except ConnectionClosed as exc:
                logger.warning("[MarketData] Connection closed: %s", exc)
            except Exception as exc:
                logger.error("[MarketData] Error: %s", exc)
            finally:
                self._connected = False
                if self._heartbeat_task:
                    self._heartbeat_task.cancel()
                self._ws = None

            delay = _next_delay(attempt)
            attempt += 1
            logger.info("[MarketData] Reconnecting in %.0fs...", delay)
            await asyncio.sleep(delay)

    async def _on_message(self, frame: dict) -> None:
        if frame.get("e") != "md":
            return

        data = frame.get("d", {})
        quotes = data.get("quotes", [])
        for raw_quote in quotes:
            cid = raw_quote.get("contractId")
            for symbol, contract_id, callback in self._quote_subs:
                if cid == contract_id:
                    quote = _parse_quote(raw_quote, symbol)
                    await callback(quote)


class _TradingSocket(_TradovateSocket):
    """Trading WebSocket — receives fills and order updates."""

    def __init__(self, auth: TradovateAuth, url: str, event_bus: EventBus) -> None:
        super().__init__(url, "Trading")
        self._auth = auth
        self._event_bus = event_bus

    async def _get_token(self) -> str:
        return await self._auth.get_valid_token("access")

    async def run(self) -> None:
        await self.connect_and_run(self._on_message)

    async def connect_and_run(self, on_message) -> None:
        attempt = 0
        while True:
            try:
                async with websockets.connect(self._url) as ws:
                    self._ws = ws
                    self._connected = True
                    attempt = 0
                    logger.info("[Trading] WebSocket connected")

                    raw = await ws.recv()
                    if raw.startswith("o"):
                        token = await self._get_token()
                        await ws.send(f"authorize\n0\n\n{token}")

                    raw = await ws.recv()
                    frames = self._parse_frames(raw)
                    for frame in frames:
                        if frame.get("i") == 0 and frame.get("s") == 200:
                            logger.info("[Trading] Authorized")

                    await self._event_bus.publish(EventType.CONNECTION_RESTORED)

                    self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())

                    async for raw_msg in ws:
                        if raw_msg == "h":
                            continue
                        frames = self._parse_frames(raw_msg)
                        for frame in frames:
                            await on_message(frame)

            except ConnectionClosed as exc:
                logger.warning("[Trading] Connection closed: %s", exc)
            except Exception as exc:
                logger.error("[Trading] Error: %s", exc)
            finally:
                self._connected = False
                if self._heartbeat_task:
                    self._heartbeat_task.cancel()
                self._ws = None
                await self._event_bus.publish(EventType.CONNECTION_LOST)

            delay = _next_delay(attempt)
            attempt += 1
            logger.info("[Trading] Reconnecting in %.0fs...", delay)
            await asyncio.sleep(delay)

    async def _on_message(self, frame: dict) -> None:
        entity_type = frame.get("e", "")

        if entity_type in ("fill", "executionReport"):
            data = frame.get("d", frame)
            fill = _parse_fill(data)
            await self._event_bus.publish(EventType.ORDER_FILLED, fill)

        elif entity_type in ("order",):
            data = frame.get("d", frame)
            status = data.get("orderStatus", "")
            if status in ("Canceled", "Rejected"):
                await self._event_bus.publish(EventType.ORDER_CANCELLED, data)


# ------------------------------------------------------------------ #
# Parsers
# ------------------------------------------------------------------ #

def _parse_quote(raw: dict, symbol: str = "") -> Quote:
    """Parse a raw Tradovate quote dict into a Quote model."""
    entries = raw.get("entries", {})

    bid = entries.get("Bid", {})
    ask = entries.get("Offer", {})
    trade = entries.get("Trade", {})

    return Quote(
        contractId=raw.get("contractId", 0),
        symbol=symbol,
        timestamp=raw.get("timestamp"),
        bidPrice=bid.get("price") if bid else None,
        askPrice=ask.get("price") if ask else None,
        bidSize=bid.get("size") if bid else None,
        askSize=ask.get("size") if ask else None,
        lastPrice=trade.get("price") if trade else None,
        entries=entries,
    )


def _parse_fill(raw: dict) -> Fill:
    """Parse a raw fill event into a Fill model."""
    return Fill(
        orderId=raw.get("orderId", 0),
        contractId=raw.get("contractId"),
        symbol=raw.get("symbol", ""),
        action=raw.get("action", ""),
        qty=raw.get("qty", raw.get("cumQty", 0)),
        price=raw.get("price", raw.get("avgPx", 0.0)),
        timestamp=raw.get("timestamp"),
    )
