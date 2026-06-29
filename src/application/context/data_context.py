from __future__ import annotations

import os
import numpy as np
from datetime import datetime, timedelta
from typing import Any
import pandas as pd
import math
import duckdb

from contracts.rows import (
    _BarRow,
    _TickRow,
    _QuoteRow,
)

from alphovex_sdk.context.data_context import DataContext
from alphovex_sdk.models.market_data import Bar, Tick, Quote
from alphovex_sdk.typedefs.aliases import Timeframe
from alphovex_sdk.context.selector_context import (
    FinancialFactor,
)

from alphovex_sdk.context.data_context import (
    MAX_BAR_LIMIT,
    MAX_TRADE_LIMIT,
)

from application.context.data_model import BarRingBuffer, TickRingBuffer
from infrastructure.config.config import RuntimeConfig
from infrastructure.storage.client import StorageClient

class RuntimeDataContext(DataContext):
    """
    Single Source of Truth all all runtime trading data

    Contains:
    - Market data(Numpy, high-frequency)
    - Snapshot data
    - Fundamental Data
    - Reference data
    - Selector Data

    Rule: Only strategy worker runtime can mutate this
    Strategy code is read-only    
    """

    def __init__(
        self, 
        storage_client: StorageClient    
    ):
        self._bar_buffer_size = MAX_BAR_LIMIT
        self._tick_buffer_size = MAX_TRADE_LIMIT

        self._bars : dict[tuple[str, str], BarRingBuffer] = {}
        self._ticks : dict[str, TickRingBuffer] = {}
        self._quotes: dict[str, _QuoteRow] = {}
        self._bar_completed: dict[tuple[str, Timeframe], bool] = {}

        self._storage_client = storage_client

    #--------------------
    # Internal Helpers
    #--------------------

    def _get_bar_buffer(self, symbol: str, tf:str) -> BarRingBuffer | None:
        key = (symbol, tf)
        if key not in self._bars:
            self._bars[key] = BarRingBuffer(self._bar_buffer_size)
        return self._bars[key]    

    def _get_tick_buffer(self, symbol:str) -> TickRingBuffer:
        return self._ticks.setdefault(
            symbol,
            TickRingBuffer(self._tick_buffer_size)
        )
    
    def _reverse_new(self, arr: np.ndarray) -> np.ndarray:
        """
        Convert oldest-newest into newest-oldest view.
        """
        return arr[::-1]
    
    def _to_float_or_none(
        self,
        value: Any,
    ) -> float | None:
        if value is None:
            return None

        try:
            x = float(value)
        except (TypeError, ValueError):
            return None

        if math.isnan(x) or math.isinf(x):
            return None

        return x

    #--------------------
    # Runtime Functions
    #--------------------

    def update_bars(self, symbol:str, tf: str, bar:_BarRow, completed: bool):
        buf = self._get_bar_buffer(symbol, tf)

        key = (symbol, tf)

        self._bar_completed[key] = completed

        if completed:
            buf.append(bar=bar)
        else:
            buf.update_current_bar(bar=bar)        

    def update_ticks(self, symbol: str, tick:_TickRow):
        buf = self._get_tick_buffer(symbol)

        buf.append(tick=tick)


    #--------------------------
    # SDK Functions
    #--------------------------
    
    def latest_bars(self, symbol, timeframe, *, start, count, limit = None):
        buf = self._get_bar_buffer(symbol=symbol, tf=timeframe)
        # TODO
        # if buf.size == 0:    
            # update bars
        

        ts = buf.view("ts")
        open_ = buf.view("open")
        high = buf.view("high")
        low = buf.view("low")
        close = buf.view("close")
        volume = buf.view("volume")

        end = min(start + count, buf.size)

        ts = ts[start:end]
        open_ = open_[start:end]
        high = high[start:end]
        low = low[start:end]
        close = close[start:end]
        volume = volume[start:end]
        
        return tuple(
            Bar(
                open = float(open_[i]),
                high = float(high[i]),
                low = float(low[i]),
                close = float(close[i]),
                volume = float(volume[i]),
                ts= ts[i].astype("datetime64[ms]").to_list()
            )
            for i in range(ts.shape[0])
        )

    def latest_trades(self, symbol, *, start, count, limit = None):
        buf = self._get_tick_buffer(symbol)

        #TODO
        # if buf.size == 0
        #   update buf

        ts = buf.view("ts")
        price = buf.view("price")
        volume = buf.view("volume")

        end = min(start + count, buf.size)

        ts = ts[start:end]
        price = price[start:end]
        volume = volume[start:end]

        return tuple(
            Tick(
                ts= ts[i].astype("datetime64[ms]").to_list(),
                price= float(price[i]),
                volume= float(volume[i]) 
            )
            for i in range(count)
        )

    def current_bar(self, symbol:str, tf:str) -> Bar:
        buf = self._get_bar_buffer(symbol,tf)

        if buf.size == 0:
            return None
        
        i = (buf.head - 1) % buf.capacity

        return Bar({
            "ts": int(buf.ts[i]),
            "open": float(buf.open[i]),
            "high":float(buf.high[i]),
            "low": float(buf.low[i]),
            "close": float(buf.close[i]),
            "volume": float(buf.volume[i])
        })

    def latest_trade(self, symbol: str) -> Tick:
        buf = self._get_tick_buffer(symbol=symbol)
        
        if buf.size == 0:
            return None
        
        i = (buf.head - 1) % buf.capacity

        return Tick({
            "ts": buf.ts[i],
            "price": buf.price[i],
            "volume": buf.volume[i]
        })       

    def last_completed_bar(self, symbol, timeframe) -> Bar | None:
        buf = self._get_bar_buffer(symbol=symbol, tf=timeframe)
        key = (symbol, timeframe)

        if buf.size == 0:
            return None

        # last written bar (may be forming)
        last_idx = (buf.head - 1) % buf.capacity

        # second last bar = safest "completed" assumption
        completed_idx = (buf.head - 2) % buf.capacity

        if self._bar_completed[key]:
            i = last_idx
        else:
            i = completed_idx

        return Bar({
            "ts": buf.ts[i],
            "open": buf.open[i],
            "high": buf.high[i],
            "low": buf.low[i],
            "close": buf.close[i],
            "volume": buf.volume[i],
        })

    def is_bar_completed(self, symbol, timeframe) -> bool:
        return self._bar_completed[(symbol, timeframe)]
    
    # TODO    
    def quote(self, symbol: str):
        return self._quotes[symbol]

    def update_quote(self, symbol:str, quote: Quote):
        self._quotes[symbol]=self.quote
    
    def best_bid(self, symbol: str) -> float:
        return self._quotes[symbol].bid

    def best_ask(self, symbol) -> float:
        return self._quotes[symbol].ask
    
    def spread(self, symbol) -> float:
        temp_quote = self._quotes[symbol]
        return temp_quote.bid - temp_quote.ask
    
    def daily_stock_summary(
        self,
        symbols: list[str] | str = "ALL"
    ) -> tuple[list[str], np.ndarray] | None:
        date = (datetime.today() - timedelta(days=1)).strftime("%Y-%m-%d")
        df = self._storage_client.get_daily_stock_summary(date=date)

        if df is None:
            return None
        else:
            if symbols != "ALL":
                symbol_set = set(symbols)
                df = df[df["symbol"].isin(symbol_set)]
            else:
                symbol_set = set(df["symbol"].unique())

            symbol_list = df["symbol"].tolist()

            ohlcv = df[["open", "high", "low", "close", "volume"]].to_numpy()

            return (symbol_list, ohlcv)

    def reference(self, fields, symbols):
        ## TODO
        ...

    def fundamentals(
        self,
        fields: list[FinancialFactor] | str = "ALL",
        symbols: list[str] | str = "ALL",
    ) -> tuple[list[str], list[FinancialFactor], np.ndarray] | None:

        df = self._storage_client.get_fundamentals()

        if df is None:
            print("None")
            return None
        
        if symbols != "ALL":
            symbol_set = set(symbols)
            df = df[df["symbol"].isin(symbol_set)]
        else:
            symbol_set = set(df["symbol"].unique())

        symbol_list = df["symbol"].to_list()

        if fields != "ALL":
            cols = [f.value for f in fields]
            array = df[cols].to_numpy()
            field_list = fields
        else:
            cols = [c for c in df.columns if c != "symbol"]
            field_list = [FinancialFactor(c) for c in cols]
            array = df[cols].to_numpy()

        return (symbol_list, field_list, array)

    def new_data_handler(
        self,
        event: dict
    ):
        if event["type"] == "tick":
            data = event["payload"]
            self.update_ticks(data.pop("symbol"), data)
        elif event["type"] == "quote":
            data = event["payload"]
            self._quotes[data.pop("symbol")] = data
    
    