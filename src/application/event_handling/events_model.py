from __future__ import annotations

from enum import StrEnum

class InternalEventType(StrEnum):
    STATUS_CHANGED = "status_changed"

class ExternalEventType(StrEnum):
    TICK = "tick"
    QUOTE = "quote"
    PORTFOLIO_UPDATE = "portfolio_update"
    ORDER_UPDATE = "order_update"
    SIGTERM = "sigterm"