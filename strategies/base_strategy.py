from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Any

from config.settings import StrategyConfig
from tradovate.models import Bar, Fill, Quote

if TYPE_CHECKING:
    from tradovate.order_manager import OrderManager

logger = logging.getLogger(__name__)


class BaseStrategy(ABC):
    """
    Abstract base class for all trading strategies.

    To create a new strategy:
    1. Create a Python file in strategies/ (or strategies/examples/)
    2. Define a class that inherits from BaseStrategy
    3. Implement all @abstractmethod methods
    4. Set strategy.name in config.yaml to your class name

    The bot engine auto-discovers and instantiates it — no engine changes needed.
    """

    def __init__(self, config: StrategyConfig, order_manager: OrderManager) -> None:
        self.config = config
        self.order_manager = order_manager

    # ------------------------------------------------------------------ #
    # Required interface
    # ------------------------------------------------------------------ #

    @abstractmethod
    async def on_tick(self, quote: Quote) -> None:
        """Called on every real-time quote update for the subscribed symbol."""

    @abstractmethod
    async def on_bar(self, bar: Bar) -> None:
        """Called when a completed OHLCV bar arrives."""

    @abstractmethod
    async def on_order_fill(self, fill: Fill) -> None:
        """Called when one of this strategy's orders is filled."""

    @abstractmethod
    def calculate_signals(self) -> dict[str, Any]:
        """
        Return current signal state for monitoring/logging.
        Example: {"signal": "BUY", "fast_ma": 19_450.5, "slow_ma": 19_440.2}
        """

    @abstractmethod
    def get_parameters(self) -> dict[str, Any]:
        """Return strategy parameter dict (for config export / logging)."""

    # ------------------------------------------------------------------ #
    # Optional lifecycle hooks
    # ------------------------------------------------------------------ #

    async def on_start(self) -> None:
        """Called once when the bot engine starts. Override for initialization."""

    async def on_stop(self) -> None:
        """Called once before the bot engine shuts down. Override for cleanup."""

    async def on_connection_lost(self) -> None:
        """Called when the WebSocket connection drops."""
        logger.warning("[%s] Connection lost", self.__class__.__name__)

    async def on_connection_restored(self) -> None:
        """Called when the WebSocket reconnects."""
        logger.info("[%s] Connection restored", self.__class__.__name__)

    # ------------------------------------------------------------------ #
    # Convenience properties
    # ------------------------------------------------------------------ #

    @property
    def symbol(self) -> str:
        return self.config.symbol

    @property
    def params(self) -> dict[str, Any]:
        return self.config.params

    @property
    def name(self) -> str:
        return self.__class__.__name__
