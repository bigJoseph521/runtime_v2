from __future__ import annotations

from typing import Any
from datetime import datetime, timedelta
import numpy as np

from alphovex_sdk.context.selector_context import (
    SelectorContext, 
    FinancialFactor
)
from alphovex_sdk.indicators.base import Indicator, BatchCalculationData


from application.context.data_context import RuntimeDataContext
from application.context.logging_context import RuntimeLoggingContext
from infrastructure.config.config import RuntimeConfig
from infrastructure.storage.client import StorageClient

class RuntimeSelectorContext(SelectorContext):

    def __init__(
        self, 
        logger: RuntimeLoggingContext,
        config: RuntimeConfig,
        storage_client: StorageClient
    ):
        self._logger = logger
        self._data_path = config.market_data_path
        self._storage_client = storage_client

    def get_financial_factors(
        self,
        fields: list[FinancialFactor] | str = "ALL", 
        symbols: list[str] | str = "ALL"
    ) -> tuple[list[str], list[FinancialFactor], np.ndarray] | None:

        df = self._storage_client.get_fundamentals()

        if df is None:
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

        return symbol_list, field_list, array
    
    def metrics(self, indicator: Indicator, symbols: list[str] | str = "ALL"):
        required_history = indicator.required_history()

        today = datetime.today()
        date_list = [
            (today - timedelta(days=i)).strftime("%Y-%m-%d")
            for i in range(required_history, 0, -1)
        ]

        batch_data = self._storage_client.load_batch_calculation_data(date_list=date_list, symbols=symbols)

        return indicator.calculate(batch_data)











    