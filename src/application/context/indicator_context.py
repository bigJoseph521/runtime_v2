from __future__ import annotations

from enum import StrEnum
from decimal import Decimal
from collections import deque
from dataclasses import dataclass
from typing import Optional, Callable
import uuid

from alphovex_sdk.indicators.base import Indicator
from alphovex_sdk.typedefs import Numeric, Timeframe, IndicatorValue
from alphovex_sdk.errors.validation import InvalidValueError
from alphovex_sdk.context.indicator_context import (
    MAX_INDICATOR_HISTORY_SIZE,
    MIN_INDICATOR_HISTORY_SIZE,
    DEFAULT_INDICATOR_HISTORY_SIZE,
    IndicatorUpdateMode,
    IndicatorContext
)
from alphovex_sdk.indicators.base import BarState

from application.context.data_context import RuntimeDataContext
from contracts.rows import _BarRow

@dataclass(frozen=True)
class IndicatorHandle:
    """
    Stable public handle for a registered indicator.

    Strategy developers use this handle to read indicator values,
    access previous indicator values, and unregister indicators.

    The key is an SDK-facing stable refernece. Its internal format is
    platform-defined and should not be parsed by strategy code.
    """

    key: str

@dataclass(frozen=True)
class _RegisteredIndicator:
    """
    Internal registered indicator record.

    This model is intentionally private.

    Strategy developers should not access this object directly. They 
    should only use the public IndicatorHandle returned by IndicatorContext.register().

    Attributes:
    -----------
    handle: IndicatorHandle
        Public stable handle for the register indicator
    
    indicator: Indicator
        Indicator instance, such as SMA, EMA, ATR or a custom indicator
    
    symbol: str
        Symbol attached to this registered indicator
    
    timeframe: Timeframe
        Timeframe used for this registered indicator
    
    update_mode: IndicatorUpateMode
        Defines when the platform should update this registerd indicator

    value_history: deque[IndicatorValue]
        Bound output value history.

        Latest value is stored at index 0.
        Previous value is stored at indix 1.
        Older values use higher index
    """

    handle: IndicatorHandle
    indicator: Indicator
    symbol: str
    timeframe: Timeframe
    update_mode: IndicatorUpdateMode
    value_history: deque[IndicatorValue]
    warmup_finished: bool


class RuntimeIndicatorContext(IndicatorContext):
    """
    Public indicator context used by strategy code.

    IndicatorContext manages registered indicators and provide safe public access to
    their calculated values

    Strategy developers use this context to:

    - register indicators
    - read the latest indicator value
    - read previous indicator values by shift
    - read multiple recent indicator values
    - unregister one indicator
    - unregister many indicator by filters
    
    Example
    -------
    ```python
    class MyStrategy(Strategy):
        def on_init(self) -> None:
            self.sma_handle = self.indicators.register(
                indicator=SMA(
                    window_size=20,
                    price_type = "close"
                ),
                symbol="AAPL",
                timeframe= "1m",
                update_mode=IndicatorUpdateMode.BAR,
                history_size=100
            )
        def on_tick(self, tick:Tick) -> None:
            sma_now = self.indicators.value(
                self.sma_handle,
                shift=0
            )

            sma_prev = self.indicators.value(
                self.sma_handle,
                shift=1
            )

            if sma_now is None or sma_prev is None:
                return
            
            # Strategy logic here
    ```
    """

    def __init__(self, registration_handler: Callable[[IndicatorHandle, bool], None]) -> None:
        """
        Initialize an empty IndicatorContext.
        """

        self._indicators: dict[IndicatorHandle, _RegisteredIndicator] = {}
        self._registration_handler = registration_handler
        
    def register(
        self,
        indicator: Indicator, 
        symbol: str, 
        timeframe: Timeframe,
        *,
        update_mode: IndicatorUpdateMode = IndicatorUpdateMode.BAR,
        history_size: int | None = None
    ) -> IndicatorHandle:
        """
        Register an indicator and return a stable public handle.

        This method binds an indicator instance to a symbol, timeframe, update
        mode, and bounded output history

        The indicator constructor should contain only indicator formula
        parameters.

        Example
        -------
        ```python
        SMA(window_size=20, price_type="close")
        ```

        Parameters
        ----------
        indicator : Indicator Indicator instance to register. 
            Examples include SMA, EMA, RSI, ATR, MACD, Bollinger Bands, or a custom indicator. 

        symbol : str 
            Symbol this indicator should be calculated for. 

        timeframe : Timeframe 
            Timeframe this indicator should use. 

        update_mode : IndicatorUpdateMode, default=IndicatorUpdateMode.BAR 
            Defines when the platform should update this registered indicator. 

            `IndicatorUpdateMode.BAR` means the indicator is updated from completed bars. 

            `IndicatorUpdateMode.TICK` means the indicator may be updated from tick/current-bar data
            depending on platform rules. 

            This value is registration-level behavior, not an indicator constructor parameter. 

        history_size : int | None, default=None 
            Number of calculated indicator output values to store. 

            If omitted, the default history size is used. 

            This history stores indicator outputs, not raw bar/tick data and not the indicator's 
            private calculation memory. 
        
        Returns
        -------
        IndicatorHandle Stable public handle for the registered indicator. 
        Strategy code should keep this handle and use it to read values or unregister the indicator. 
        Raises 
        ------
        InvalidValueError
            Raised when symbol or history_size is invalid.
        """
        
        handle = IndicatorHandle(str(uuid.uuid4()))

        record = _RegisteredIndicator(
            handle, 
            indicator, 
            symbol, 
            timeframe, 
            update_mode,
            deque(maxlen=history_size), 
            False
        )
        self._indicators[handle] = record
        self._registration_handler(handle, True)
    
    def values(
        self,
        handle: IndicatorHandle,
        *,
        start: int = 0,
        count: int = 0
    ) -> list[IndicatorValue]:
        """
        Return indicator values from start index to end index

        - start: zero-based index, 0 is the latest value.
            Increaing indicies move toward older values
        - count: count of indicator values. 

        Returns a list of IndicatorValue objects.
        Returns an empty list if the handle is not registered or no values exist.
        """
        if start < 0:
            raise InvalidValueError(
                message="start value must be non-negative",
                details={"start": start}
            )
        
        if count < 0:
            raise InvalidValueError(
                message="count value must be non-negative",
                details={"count": count}
            )
        
        registered = self._indicators.get(handle.key)
        
        if not registered:
            return []
        
        values_list = list(registered.value_history)
        
        #Clamp indices
        end = min(len(values_list), start + count)

        return values_list[start:end]

    def unregister(self, handle: IndicatorHandle) -> bool:
        """
        Unregister one indicator
        """
        self._registration_handler(handle, False)
        return self._indicators.pop(handle, None) is not None

    def unregister_all(
        self,
        *,
        symbol: Optional[str] = None,
        timeframe: Optional[Timeframe] = None,
        update_mode: Optional[IndicatorUpdateMode] = None
    ) -> int:
        """
        Unregister all indicators matching optional filter.
        Returns the number of indicators removed.
        """
        handles_to_remove = [
            handle for handle, reg in self._indicators.items()
            if (symbol is None or reg.symbol == symbol)
            and (timeframe is None or reg.timeframe == timeframe)
            and (update_mode is None or reg.update_mode == update_mode)
        ]
        for handle in handles_to_remove:
            self._registration_handler(handle, False)
            self._indicators.pop(handle, None)
        return len(handles_to_remove)
    
    def update_indicator(self, symbol: str, timeframe: str, completed: bool, bar: _BarRow):
        for i in self._indicators.values():
            if (i.symbol, i.timeframe) == (symbol, timeframe):
                if completed:
                    i.indicator.update(bar, BarState.COMPLETED)
                elif i.update_mode == IndicatorUpdateMode.TICK:
                    i.indicator.update(bar, BarState.CURRENT)
    

