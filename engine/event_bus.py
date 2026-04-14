from __future__ import annotations

import asyncio
import logging
from collections import defaultdict
from enum import Enum, auto
from typing import Any, Callable, Coroutine

logger = logging.getLogger(__name__)


class EventType(Enum):
    QUOTE_RECEIVED = auto()
    BAR_RECEIVED = auto()
    ORDER_FILLED = auto()
    ORDER_REJECTED = auto()
    ORDER_CANCELLED = auto()
    POSITION_UPDATED = auto()
    CONNECTION_LOST = auto()
    CONNECTION_RESTORED = auto()
    STRATEGY_SIGNAL = auto()


HandlerFunc = Callable[..., Coroutine[Any, Any, None]]


class EventBus:
    """
    Lightweight in-process async pub/sub.

    Components subscribe handlers to EventTypes. When an event is published,
    all registered handlers are called concurrently via asyncio.gather.
    """

    def __init__(self) -> None:
        self._handlers: dict[EventType, list[HandlerFunc]] = defaultdict(list)

    def subscribe(self, event_type: EventType, handler: HandlerFunc) -> None:
        self._handlers[event_type].append(handler)
        logger.debug("Subscribed %s to %s", handler.__qualname__, event_type.name)

    async def publish(self, event_type: EventType, payload: Any = None) -> None:
        handlers = self._handlers.get(event_type, [])
        if not handlers:
            return
        results = await asyncio.gather(
            *(h(payload) for h in handlers),
            return_exceptions=True,
        )
        for result in results:
            if isinstance(result, Exception):
                logger.error("Handler error on %s: %s", event_type.name, result, exc_info=result)
