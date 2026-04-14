from __future__ import annotations

import logging
from collections import deque
from typing import Any, Literal, Optional

from config.settings import StrategyConfig
from strategies.base_strategy import BaseStrategy
from tradovate.models import Bar, Fill, Quote
from tradovate.order_manager import OrderManager

logger = logging.getLogger(__name__)


class SMAcrossover(BaseStrategy):
    """
    Simple Moving Average crossover strategy.

    Generates a BUY signal when the fast SMA crosses above the slow SMA,
    and a SELL signal when the fast SMA crosses below the slow SMA.

    Only fires an order on a *signal change* to avoid repeated submissions.

    Parameters (set in config.yaml strategy.params):
        fast_period (int): Period for the fast moving average (default 9)
        slow_period (int): Period for the slow moving average (default 21)
        order_qty (int): Contracts per order (default 1)
        order_type (str): "Market" or "Limit" (default "Market")
    """

    def __init__(self, config: StrategyConfig, order_manager: OrderManager) -> None:
        super().__init__(config, order_manager)
        self.fast_period: int = config.params.get("fast_period", 9)
        self.slow_period: int = config.params.get("slow_period", 21)
        self.order_qty: int = config.params.get("order_qty", 1)
        self.order_type: str = config.params.get("order_type", "Market")

        # Rolling price buffer — maxlen keeps memory bounded
        self._prices: deque[float] = deque(maxlen=self.slow_period)
        self._prev_signal: Optional[str] = None  # "BUY" | "SELL" | None
        self._tick_count: int = 0

    async def on_start(self) -> None:
        logger.info(
            "[SMAcrossover] Started on %s | fast=%d slow=%d qty=%d",
            self.symbol, self.fast_period, self.slow_period, self.order_qty,
        )

    async def on_tick(self, quote: Quote) -> None:
        """Append mid-price and evaluate crossover on every tick."""
        mid = quote.mid_price
        if mid is None:
            return
        self._prices.append(mid)
        self._tick_count += 1
        await self._evaluate_crossover()

    async def on_bar(self, bar: Bar) -> None:
        """Use bar close prices when bar data is available."""
        self._prices.append(bar.close)
        await self._evaluate_crossover()

    async def on_order_fill(self, fill: Fill) -> None:
        logger.info(
            "[SMAcrossover] Fill: %s %d %s @ %.4f",
            fill.action, fill.qty, fill.symbol, fill.price,
        )

    def calculate_signals(self) -> dict[str, Any]:
        prices = list(self._prices)
        if len(prices) < self.slow_period:
            return {
                "signal": None,
                "fast_ma": None,
                "slow_ma": None,
                "prices_buffered": len(prices),
                "prices_needed": self.slow_period,
            }
        fast_ma = sum(prices[-self.fast_period :]) / self.fast_period
        slow_ma = sum(prices) / self.slow_period
        return {
            "signal": self._prev_signal,
            "fast_ma": round(fast_ma, 4),
            "slow_ma": round(slow_ma, 4),
            "spread": round(fast_ma - slow_ma, 4),
        }

    def get_parameters(self) -> dict[str, Any]:
        return {
            "fast_period": self.fast_period,
            "slow_period": self.slow_period,
            "order_qty": self.order_qty,
            "order_type": self.order_type,
        }

    # ------------------------------------------------------------------ #
    # Internal
    # ------------------------------------------------------------------ #

    async def _evaluate_crossover(self) -> None:
        prices = list(self._prices)
        if len(prices) < self.slow_period:
            return

        fast_ma = sum(prices[-self.fast_period :]) / self.fast_period
        slow_ma = sum(prices) / self.slow_period

        signal: Literal["BUY", "SELL"] = "BUY" if fast_ma > slow_ma else "SELL"

        if signal == self._prev_signal:
            return  # No crossover — nothing to do

        logger.info(
            "[SMAcrossover] Crossover detected: %s | fast=%.4f slow=%.4f",
            signal, fast_ma, slow_ma,
        )

        try:
            action: Literal["Buy", "Sell"] = "Buy" if signal == "BUY" else "Sell"
            await self.order_manager.submit_market_order(self.symbol, action, self.order_qty)
            self._prev_signal = signal
        except Exception as exc:
            logger.error("[SMAcrossover] Order submission failed: %s", exc)
