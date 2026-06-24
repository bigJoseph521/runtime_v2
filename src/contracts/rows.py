from __future__ import annotations

from typing import Protocol

class _BarRow(Protocol):
    ts: int
    open: float
    high: float
    low: float
    close: float
    volume: float

class _TickRow(Protocol):
    """
    Internal runtime contract for tick data.

    Represents a single trade execution event.
    """

    ts: int
    price: float
    volume: float

class _QuoteRow(Protocol):
    """
    Internal runtime contract for quote data.

    Represents a snapshot of market bid/ask liquidity.
    """

    ts: int
    bid: float
    ask: float
    bid_size: float
    ask_size: float