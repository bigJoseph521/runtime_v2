from __future__ import annotations

import os
from pathlib import Path
import pandas as pd
import numpy as np
from typing import Any
import math
import duckdb
import json

from alphovex_sdk.context.selector_context import (
    SymbolUniverse,
    FinancialFactor
)

from alphovex_sdk.context.data_context import (
    FundamentalValue,
    FundamentalResult,
    NormalizedFields,
    NormalizedSymbols
)

from alphovex_sdk.models.market_data import (
    DailyStockSummary
)

from alphovex_sdk.indicators.base import BatchCalculationData

from application.utils import to_jsonl_text

class StorageClient:
    def __init__(
            self, 
            storage_path: str,
            market_data_path: str,
        ):
        self._storage_path = storage_path
        self._market_data_path = market_data_path
    
    def store_order(self, record: str):
        with open(self._storage_path + "/orders.jsonl", "a", encoding="utf-8") as f:
            f.write(record + "\n")
    
    def store_user_log(self, record: str):
        with open(self._storage_path + "/user_logs.jsonl", "a", encoding="utf-8") as f:
            f.write(record + "\n")
    
    def store_platform_log(self, record: str):
        with open(self._storage_path + "/platform_logs.jsonl", "a", encoding="utf-8") as f:
            f.write(record + "\n")

    def get_daily_stock_summary(self,symbols: list[str] | str, date: str) -> tuple[list[str], np.ndarray]:        
        path = Path(f"{self._market_data_path}/daily_stock_summary/{date}.parquet")

        try:
            df = pd.read_parquet(
                path,
                columns=["symbol", "open", "high", "low", "close", "volume"]
            )
        except FileNotFoundError:
            self.store_platform_log(to_jsonl_text(
                log_level="error",
                message= "Daily stock summary no exist",
                date=date
            ))
            return None

        if df.empty:
            self.store_platform_log(to_jsonl_text(
                log_level="warning",
                message= "Empty Daily stock summary",
                date=date
            ))
            return None

        # filter symbols
        if symbols is not "ALL":
            symbol_set = set(symbols)
            df = df[df["symbol"].isin(symbol_set)]
        else:
            symbol_set = set(df["symbol"].unique())

        # ensure stable ordering
        df = df.sort_values("symbol")

        symbol_list = df["symbol"].tolist()

        ohlcv = df[["open", "high", "low", "close", "volume"]].to_numpy()

        return symbol_list, ohlcv
    
    def get_fundamentals(
        self,
        fields: list[FinancialFactor],
        symbols: list[str] | str,
    ) -> FundamentalResult:
        normalized_fields = self._normalize_fields(fields)
        normalized_symbols = self._normalize_symbols(symbols)

        if normalized_symbols == SymbolUniverse.ALL:
            return self._query_all_symbols(
                fields=normalized_fields,
            )

        return self._query_selected_symbols(
            fields=normalized_fields,
            symbols=normalized_symbols,
        )

    def load_batch_calculation_data(
        self,
        date_list: list[str],
        symbols: list[str] | str = "ALL"
    ) -> BatchCalculationData | None:

        ohlcv_by_time = []

        # define symbol universe ONCE
        if symbols == "ALL":
            symbol_list = None
        else:
            symbol_list = list(symbols)

        for date in date_list:
            path = Path(f"{self._market_data_path}/daily_stock_summary/{date}.parquet")

            try:
                df = pd.read_parquet(
                    path,
                    columns=["symbol", "open", "high", "low", "close", "volume"]
                )
            except FileNotFoundError:
                self.store_platform_log(to_jsonl_text(
                    log_level="error",
                    message= "Daily stock summary no exist",
                    date=date
                ))
                return None

            if df.empty:
                return None

            # filter if needed
            if symbol_list is not None:
                self.store_platform_log(to_jsonl_text(
                    log_level="warning",
                    message= "Empty Daily stock summary",
                    date=date
                ))
                df = df[df["symbol"].isin(symbol_list)]

            # if ALL → define universe from first file only ONCE
            if symbol_list is None and len(ohlcv_by_time) == 0:
                symbol_list = df["symbol"].tolist()

            df = df.set_index("symbol").reindex(symbol_list)

            ohlcv_by_time.append(
                df[["open", "high", "low", "close", "volume"]].to_numpy()
            )

        data = np.stack(ohlcv_by_time, axis=0)

        return BatchCalculationData(
            open=data[:, :, 0],
            high=data[:, :, 1],
            low=data[:, :, 2],
            close=data[:, :, 3],
            volume=data[:, :, 4],
            symbols=tuple(symbol_list)
        )

    def store_user_record(self, key: str, value: Any):
        file_path = os.path.join(self._storage_path, "user_record.json")

        # Load existing data (or start fresh)
        data = {}
        if os.path.exists(file_path):
            try:
                with open(file_path, "r", encoding="utf-8") as f:
                    content = f.read().strip()
                    if content:
                        data = json.loads(content)
            except (json.JSONDecodeError, FileNotFoundError):
                data = {}

        # Update or add key
        data[key] = value

        # Write back to file
        with open(file_path, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)

    def get_user_record(self, key: str, default: Any) -> Any:
        file_path = os.path.join(self._storage_path, "user_record.json")

        try:
            with open(file_path, "r", encoding="utf-8") as f:
                content = f.read().strip()
                data = json.loads(content) if content else {}
        except (FileNotFoundError, json.JSONDecodeError):
            self.store_platform_log(to_jsonl_text(
                log_level="error",
                message= "User Record no exist"
            ))
            return None

        return data.get(key, default=default)

    def _normalize_fields(
        self,
        fields: list[FinancialFactor],
    ) -> NormalizedFields:
        if isinstance(fields, FinancialFactor):
            return (fields,)

        if not isinstance(fields, (list, tuple)):
            raise TypeError(
                "fields must be FinancialFactor or list/tuple of FinancialFactor"
            )

        if not fields:
            raise ValueError("fields must not be empty")

        result: list[FinancialFactor] = []
        seen: set[FinancialFactor] = set()

        for field in fields:
            if not isinstance(field, FinancialFactor):
                raise TypeError(
                    f"Invalid fundamental field: {field!r}"
                )

            if field in seen:
                continue

            result.append(field)
            seen.add(field)

        return tuple(result)

    def _normalize_symbols(
        self,
        symbols: list[str] | str,
    ) -> NormalizedSymbols:
        if symbols == "ALL":
            return symbols

        if not isinstance(symbols, list):
            raise TypeError(
                "symbols must be list/tuple of strings or SymbolUniverse.ALL"
            )

        if not symbols:
            raise ValueError("symbols must not be empty")

        result: list[str] = []
        seen: set[str] = set()

        for symbol in symbols:
            if not isinstance(symbol, str):
                raise TypeError(
                    f"Invalid symbol: {symbol!r}. Symbol must be str."
                )

            s = symbol.strip().upper()

            if not s:
                raise ValueError("symbol must not be empty")

            if s in seen:
                continue

            result.append(s)
            seen.add(s)

        return list(result)

    # =========================================================
    # Query selected symbols
    # =========================================================

    def _query_selected_symbols(
        self,
        *,
        fields: NormalizedFields,
        symbols: list[str]
    ) -> FundamentalResult:
        result: FundamentalResult = {
            symbol: {field: None for field in fields}
            for symbol in symbols
        }

        if not symbols:
            return result

        select_columns = self._build_select_columns(fields)
        placeholders = ", ".join(["?"] * len(symbols))

        query = f"""
            SELECT
                "symbol",
                {select_columns}
            FROM read_parquet(?)
            WHERE "symbol" IN ({placeholders})
        """

        params: list[Any] = [
            self._fundamental_parquet_path,
            *symbols,
        ]

        conn = duckdb.connect(database=":memory:")

        try:
            rows = conn.execute(query, params).fetchall()

            for row in rows:
                symbol = str(row[0]).upper()

                if symbol not in result:
                    continue

                for index, field in enumerate(fields, start=1):
                    result[symbol][field] = self._to_float_or_none(row[index])

            return result

        finally:
            conn.close()

    # =========================================================
    # Query all symbols
    # =========================================================

    def _query_all_symbols(
        self,
        *,
        fields: NormalizedFields,
    ) -> FundamentalResult:
        select_columns = self._build_select_columns(fields)

        query = f"""
            SELECT
                "symbol",
                {select_columns}
            FROM read_parquet(?)
        """

        conn = duckdb.connect(database=":memory:")

        try:
            rows = conn.execute(
                query,
                [self._fundamental_parquet_path],
            ).fetchall()

            result: FundamentalResult = {}

            for row in rows:
                symbol = str(row[0]).upper()
                result[symbol] = {}

                for index, field in enumerate(fields, start=1):
                    result[symbol][field] = self._to_float_or_none(row[index])

            return result

        finally:
            conn.close()

    # =========================================================
    # SQL helpers
    # =========================================================

    def _build_select_columns(
        self,
        fields: NormalizedFields,
    ) -> str:
        """
        Safe because fields are SDK enum values, not raw user strings.
        Quoted because names like "current" may conflict with SQL words.
        """

        return ", ".join(
            f'"{field.value}"'
            for field in fields
        )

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
        




    
    
