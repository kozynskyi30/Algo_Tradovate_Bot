from __future__ import annotations

import asyncio
import importlib
import logging
import os
from pathlib import Path
from typing import Optional

import aiohttp

from config.settings import Settings
from engine.event_bus import EventBus, EventType
from strategies.base_strategy import BaseStrategy
from tradovate.auth import TradovateAuth
from tradovate.exceptions import AuthenticationError, ContractNotFoundError
from tradovate.models import Account, Contract, Fill, Quote
from tradovate.order_manager import OrderManager
from tradovate.rest_client import TradovateRESTClient
from tradovate.websocket_client import TradovateWebSocketClient

logger = logging.getLogger(__name__)


class BotEngine:
    """
    Orchestrates all bot components.

    Lifecycle:
        run() -> authenticate -> load account -> resolve contract
              -> start websockets -> load strategy -> event loop
        stop() -> cancel tasks -> disconnect -> close session
    """

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._session: Optional[aiohttp.ClientSession] = None
        self._auth: Optional[TradovateAuth] = None
        self._rest: Optional[TradovateRESTClient] = None
        self._event_bus: Optional[EventBus] = None
        self._ws_client: Optional[TradovateWebSocketClient] = None
        self._order_manager: Optional[OrderManager] = None
        self._strategy: Optional[BaseStrategy] = None
        self._tasks: list[asyncio.Task] = []
        self._account: Optional[Account] = None
        self._contract: Optional[Contract] = None

    async def run(self) -> None:
        s = self._settings
        logger.info("=" * 60)
        logger.info("Tradovate Bot starting | env=%s symbol=%s", s.env, s.strategy.symbol)
        logger.info("=" * 60)

        # Ensure logs directory exists
        Path(s.bot.log_file).parent.mkdir(parents=True, exist_ok=True)

        # HTTP session
        self._session = aiohttp.ClientSession()

        # Auth
        self._auth = TradovateAuth(s)
        self._auth.set_session(self._session)
        try:
            await self._auth.acquire_token()
        except AuthenticationError as exc:
            logger.error("Authentication failed: %s", exc)
            await self._session.close()
            return

        # REST client
        self._rest = TradovateRESTClient(self._auth, s.rest_base_url, self._session)

        # Fetch account
        accounts = await self._rest.get_accounts()
        if not accounts:
            logger.error("No accounts found")
            await self._session.close()
            return
        self._account = next((a for a in accounts if a.active), accounts[0])
        logger.info("Using account: %s (id=%d)", self._account.name, self._account.id)

        # Resolve contract
        symbol = s.strategy.symbol
        try:
            self._contract = await self._rest.find_contract(symbol)
            logger.info(
                "Resolved contract: %s (id=%d)",
                self._contract.name, self._contract.id,
            )
        except ContractNotFoundError as exc:
            logger.error("Contract lookup failed: %s", exc)
            await self._session.close()
            return

        # Event bus
        self._event_bus = EventBus()

        # Order manager
        self._order_manager = OrderManager(
            self._rest, self._event_bus, s.risk, self._account
        )

        # WebSocket client
        self._ws_client = TradovateWebSocketClient(
            self._auth, s.ws_md_url, s.ws_trading_url, self._event_bus
        )
        await self._ws_client.subscribe_quote(self._contract.name, self._contract.id)

        # Load strategy
        self._strategy = self._load_strategy(s.strategy.name)
        self._wire_strategy_events()
        await self._strategy.on_start()

        logger.info("Strategy '%s' loaded | params=%s", s.strategy.name, s.strategy.params)

        # Start auth refresh loop
        refresh_task = asyncio.create_task(self._auth.refresh_loop(), name="auth_refresh")
        self._tasks.append(refresh_task)

        # Start WebSocket loops
        md_task = asyncio.create_task(self._ws_client.run_md(), name="ws_md")
        trading_task = asyncio.create_task(self._ws_client.run_trading(), name="ws_trading")
        self._tasks.extend([md_task, trading_task])

        logger.info("Bot running. Press Ctrl+C to stop.")

        try:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        except asyncio.CancelledError:
            pass
        finally:
            await self.stop()

    async def stop(self) -> None:
        logger.info("Shutting down...")

        if self._strategy:
            try:
                await self._strategy.on_stop()
            except Exception as exc:
                logger.error("Strategy on_stop error: %s", exc)

        for task in self._tasks:
            if not task.done():
                task.cancel()

        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)

        if self._ws_client:
            await self._ws_client.disconnect()

        if self._session and not self._session.closed:
            await self._session.close()

        logger.info("Bot stopped cleanly.")

    def _load_strategy(self, name: str) -> BaseStrategy:
        """
        Plugin loader: maps strategy class name to module.

        Search order:
        1. strategies.{snake_case(name)}
        2. strategies.examples.{snake_case(name)}
        """
        snake = _to_snake_case(name)
        candidates = [
            f"strategies.{snake}",
            f"strategies.examples.{snake}",
        ]
        for module_path in candidates:
            try:
                module = importlib.import_module(module_path)
                cls = getattr(module, name)
                instance = cls(self._settings.strategy, self._order_manager)
                logger.debug("Loaded strategy %s from %s", name, module_path)
                return instance
            except (ModuleNotFoundError, AttributeError):
                continue

        raise ImportError(
            f"Strategy '{name}' not found. "
            f"Tried: {candidates}. "
            f"Create strategies/{snake}.py with class {name}(BaseStrategy)."
        )

    def _wire_strategy_events(self) -> None:
        """Connect event bus to strategy callback methods."""
        bus = self._event_bus
        strategy = self._strategy

        bus.subscribe(EventType.QUOTE_RECEIVED, strategy.on_tick)
        bus.subscribe(EventType.BAR_RECEIVED, strategy.on_bar)
        bus.subscribe(EventType.ORDER_FILLED, strategy.on_order_fill)
        bus.subscribe(EventType.CONNECTION_LOST, lambda _: strategy.on_connection_lost())
        bus.subscribe(EventType.CONNECTION_RESTORED, lambda _: strategy.on_connection_restored())


def _to_snake_case(name: str) -> str:
    """Convert CamelCase to snake_case: SMAcrossover -> smacrossover (simple version)."""
    import re
    s = re.sub(r"(?<=[a-z])(?=[A-Z])", "_", name)
    return s.lower()
