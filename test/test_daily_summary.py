from __future__ import annotations

import os
import pandas as pd
from datetime import datetime


from alphovex_sdk.context.selector_context import list[str] | str, SymbolUniverse
from alphovex_sdk.models.market_data import DailyStockSummary


def daily_stock_summary(symbols: list[str] | str, date: str) -> dict[str, DailyStockSummary | None]:
    """
    Return Daily Stock Summary of OHLCV + VWAP 
    """

    DAILY_STOCK_SUMMARY = os.getenv("DAILY_STOCK_SUMMARY", "runtime_v11/data/daily_stock_summary")

    path = f"{DAILY_STOCK_SUMMARY}/{date}.parquet"

    try:
        df = pd.read_parquet(
            path,
            columns=[
                "symbol",
                "open",
                "high",
                "low",
                "close",
                "volume"
            ]
        )
    except FileNotFoundError:
        return None
    
    if df.empty:
        return None

    if symbols is SymbolUniverse.ALL:
        symbol_set = None
    else:
        symbol_set = set(symbols)
    
    if symbol_set is not None:
        df = df[df["symbol"].isin(symbol_set)]
    
    result: dict[str, DailyStockSummary | None] = {}

    for row in df.itertuples(index=False):
        result[row.symbol] = DailyStockSummary({
            "open": float(row.open),
            "high": float(row.high),
            "low": float(row.low),
            "close": float(row.close),
            "volume": float(row.volume)
        })

    del df
    
    if symbol_set is not None:
        for sym in symbol_set:
            result.setdefault(sym, None)

    return result

start = datetime.now()

summary = daily_stock_summary(symbols=["AAPL", "NVDA"], date="2026-06-15")

end = datetime.now()

print((end - start).microseconds)
print(summary)