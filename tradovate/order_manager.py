from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Literal, Optional

from config.settings import RiskConfig
from engine.event_bus import EventBus, EventType
from tradovate.exceptions import OrderRejectedError, RiskLimitError
from tradovate.models import Account, Fill, OrderResponse, PlaceOrderRequest

if TYPE_CHECKING:
    from tradovate.rest_client import TradovateRESTClient

logger = logging.getLogger(__name__)


class OrderManager:
    """
    Handles order submission, cancellation, and position tracking.

    Before every order, the risk gate checks:
    - Net position size would not exceed max_position_size
    - Open order count is below max_open_orders
    - Daily loss has not exceeded max_daily_loss
    """

    def __init__(
        self,
        rest_client: TradovateRESTClient,
        event_bus: EventBus,
        risk_config: RiskConfig,
        account: Account,
    ) -> None:
        self._rest = rest_client
        self._event_bus = event_bus
        self._risk = risk_config
        self._account = account

        # Tracks net position per symbol (+ = long, - = short)
        self._positions: dict[str, int] = {}
        # Tracks cumulative daily realized PnL
        self._daily_pnl: float = 0.0
        # Tracks open order IDs
        self._open_orders: set[int] = set()

        # Subscribe to fill and cancel events
        event_bus.subscribe(EventType.ORDER_FILLED, self._on_fill)
        event_bus.subscribe(EventType.ORDER_CANCELLED, self._on_order_cancelled)

    # ------------------------------------------------------------------ #
    # Public API
    # ------------------------------------------------------------------ #

    async def submit_market_order(
        self,
        symbol: str,
        action: Literal["Buy", "Sell"],
        qty: int,
    ) -> OrderResponse:
        """Place a market order after passing the risk gate."""
        self._check_risk(symbol, action, qty)

        request = PlaceOrderRequest(
            accountSpec=self._account.name,
            accountId=self._account.id,
            action=action,
            symbol=symbol,
            orderQty=qty,
            orderType="Market",
            isAutomated=True,
        )
        response = await self._rest.place_order(request)
        if response.orderId:
            self._open_orders.add(response.orderId)

        logger.info(
            "Market order submitted: %s %d %s -> orderId=%s status=%s",
            action, qty, symbol, response.orderId, response.orderStatus,
        )
        return response

    async def submit_limit_order(
        self,
        symbol: str,
        action: Literal["Buy", "Sell"],
        qty: int,
        price: float,
    ) -> OrderResponse:
        """Place a limit order after passing the risk gate."""
        self._check_risk(symbol, action, qty)

        request = PlaceOrderRequest(
            accountSpec=self._account.name,
            accountId=self._account.id,
            action=action,
            symbol=symbol,
            orderQty=qty,
            orderType="Limit",
            price=price,
            isAutomated=True,
        )
        response = await self._rest.place_order(request)
        if response.orderId:
            self._open_orders.add(response.orderId)

        logger.info(
            "Limit order submitted: %s %d %s @ %.4f -> orderId=%s",
            action, qty, symbol, price, response.orderId,
        )
        return response

    async def cancel_order(self, order_id: int) -> bool:
        """Cancel a specific order by ID."""
        try:
            await self._rest.cancel_order(order_id)
            self._open_orders.discard(order_id)
            logger.info("Cancelled order %d", order_id)
            return True
        except Exception as exc:
            logger.error("Failed to cancel order %d: %s", order_id, exc)
            return False

    async def cancel_all_orders(self) -> None:
        """Cancel all tracked open orders."""
        for order_id in list(self._open_orders):
            await self.cancel_order(order_id)

    async def flatten_position(self, symbol: str) -> Optional[OrderResponse]:
        """Submit an offsetting market order to flatten the position."""
        net = self._positions.get(symbol, 0)
        if net == 0:
            logger.info("No position to flatten for %s", symbol)
            return None
        action: Literal["Buy", "Sell"] = "Sell" if net > 0 else "Buy"
        qty = abs(net)
        logger.info("Flattening %s: %s %d contracts", symbol, action, qty)
        return await self.submit_market_order(symbol, action, qty)

    # ------------------------------------------------------------------ #
    # State
    # ------------------------------------------------------------------ #

    @property
    def net_position(self) -> dict[str, int]:
        return dict(self._positions)

    @property
    def daily_pnl(self) -> float:
        return self._daily_pnl

    @property
    def open_order_count(self) -> int:
        return len(self._open_orders)

    # ------------------------------------------------------------------ #
    # Risk gate
    # ------------------------------------------------------------------ #

    def _check_risk(self, symbol: str, action: str, qty: int) -> None:
        # Open order count
        if len(self._open_orders) >= self._risk.max_open_orders:
            raise RiskLimitError(
                f"Max open orders reached ({self._risk.max_open_orders})"
            )

        # Position size
        current = self._positions.get(symbol, 0)
        new_net = current + (qty if action == "Buy" else -qty)
        if abs(new_net) > self._risk.max_position_size:
            raise RiskLimitError(
                f"Order would exceed max position size "
                f"({abs(new_net)} > {self._risk.max_position_size})"
            )

        # Daily loss limit
        if self._daily_pnl <= -abs(self._risk.max_daily_loss):
            raise RiskLimitError(
                f"Daily loss limit reached (${self._daily_pnl:.2f})"
            )

    # ------------------------------------------------------------------ #
    # Event handlers
    # ------------------------------------------------------------------ #

    async def _on_fill(self, fill: Fill) -> None:
        self._open_orders.discard(fill.orderId)

        if fill.symbol:
            delta = fill.qty if fill.action == "Buy" else -fill.qty
            self._positions[fill.symbol] = self._positions.get(fill.symbol, 0) + delta
            logger.info(
                "Fill: orderId=%d %s %d %s @ %.4f | net_pos=%d",
                fill.orderId, fill.action, fill.qty, fill.symbol,
                fill.price, self._positions[fill.symbol],
            )

    async def _on_order_cancelled(self, data: dict) -> None:
        order_id = data.get("orderId")
        if order_id:
            self._open_orders.discard(order_id)
            logger.info("Order %d cancelled/rejected", order_id)
