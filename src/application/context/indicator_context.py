from __future__ import annotations

from typing import Any
from enum import StrEnum
from decimal import Decimal
from collections import deque
from dataclasses import dataclass
from typing import Optional, Callable
import uuid
import asyncio
import time
from datetime import datetime

from alphovex_sdk.models.market_data import Bar
from alphovex_sdk.indicators.base import Indicator
from alphovex_sdk.typedefs import Timeframe
from alphovex_sdk.context.indicator_context import (
    MAX_INDICATOR_HISTORY_SIZE,
    MIN_INDICATOR_HISTORY_SIZE,
    DEFAULT_INDICATOR_HISTORY_SIZE,
    IndicatorUpdateMode,
    IndicatorContext
)
from alphovex_sdk.indicators.base import BarState

from application.status_managing.manager import StatusManager
from application.status_managing.status_model import Status
from application.context.logging_context import RuntimeLoggingContext
from application.event_handling.internal_event_bus import InternalEventBus, InternalEventType
from contracts.rows import _BarRow

@dataclass(frozen=True)
class IndicatorHandle:
    key: str

@dataclass(frozen=True)
class _RegisteredIndicator:

    handle: IndicatorHandle
    indicator: Indicator
    symbol: str
    timeframe: Timeframe
    update_mode: IndicatorUpdateMode
    value_history: deque[float]
    warmup_finished: bool


class RuntimeIndicatorContext(IndicatorContext):

    def __init__(
            self, 
            internal_event_bus: InternalEventBus,
            status_manager: StatusManager,
            logger: RuntimeLoggingContext
        ) -> None:
        """
        Initialize an empty IndicatorContext.
        """

        self._indicators: dict[IndicatorHandle, _RegisteredIndicator] = {}
        self._internal_event_bus = internal_event_bus
        self._status_manager = status_manager
        self._logger = logger
        self._pending_warmup_windows: dict[
            tuple[str, Timeframe], int
        ] = {}

        self._warmup_request_tasks: dict[
            tuple[str, Timeframe], asyncio.Task[None]
        ] = {}
        
    def register(
        self,
        indicator: Indicator, 
        symbol: str, 
        timeframe: Timeframe,
        *,
        update_mode: IndicatorUpdateMode = IndicatorUpdateMode.BAR,
        history_size: int | None = None
    ) -> IndicatorHandle:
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
        target = (symbol, timeframe)

        self._pending_warmup_windows[target] = max(
            indicator.required_history,
            self._pending_warmup_windows.get(target, 0),
        )

        existing_task = self._warmup_request_tasks.get(target)

        if existing_task is None or existing_task.done():
            self._warmup_request_tasks[target] = asyncio.create_task(
                self._publish_coalesced_warmup_request(target)
            )

        return handle
    
    async def _publish_coalesced_warmup_request(
        self,
        target: tuple[str, Timeframe],
    ) -> None:
        # Allow all indicators registered during on_init() to be collected.
        await asyncio.sleep(0)

        symbol, timeframe = target
        window = self._pending_warmup_windows.pop(target, 0)

        try:
            await self._internal_event_bus.publish(
                event={
                    "type": InternalEventType.INDICATOR_REGISTERED,
                    "payload": {
                        "symbol": symbol,
                        "timeframe": timeframe,
                        "window": window,
                    },
                }
            )
        finally:
            self._warmup_request_tasks.pop(target, None)

            if target in self._pending_warmup_windows:
                self._warmup_request_tasks[target] = asyncio.create_task(
                    self._publish_coalesced_warmup_request(target)
                )

    def values(
        self,
        handle: IndicatorHandle,
        *,
        start: int = 0,
        count: int = 1
    ) -> list[Any]:
        if start < 0:
            self._logger.error(
                message="'start' must be non-negative integer",
                start=start
            )
            self._logger.platform_error(
                message="'start' must be non-negative integer",
                source = "user",
                start=start,
            )
            asyncio.create_task(
                self._status_manager.transform(new_status=Status.FAILED)
            )

            time.sleep(1.0)

            raise ValueError(
                "'start' must be non-negative integer"
            )
        
        if count < 1:
            self._logger.error(
                message="'count' must be positive integer",
                start=start
            )
            self._logger.platform_error(
                message="'count' must be positive integer",
                source = "user",
                start=start,
            )
            asyncio.create_task(
                self._status_manager.transform(new_status=Status.FAILED)
            )

            time.sleep(1.0)

            raise ValueError(
                "'count' must be non-negative integer"
            )
        
        registered = self._indicators.get(handle)
        
        if not registered:
            self._logger.error(
                message="Indicator not registered"       
            )
            self._logger.platform_error(
                message="Indicator not registered",
                source="user"
            )
            asyncio.create_task(
                self._status_manager.transform(new_status=Status.FAILED)
            )

            time.sleep(1.0)

            raise ValueError(
                "Indicator not registered"
            )
        
        values_list = list(registered.value_history)
        
        #Clamp indices
        end = min(len(values_list), start + count)

        return values_list[start:end]

    def unregister(self, handle: IndicatorHandle) -> bool:
        if not handle in self._indicators:
            self._logger.error(
                message="Indicator not registered"       
            )
            self._logger.platform_error(
                message="Indicator not registered",
                source="user"
            )
            asyncio.create_task(
                self._status_manager.transform(new_status=Status.FAILED)
            )

            time.sleep(1.0)

            raise ValueError(
                "Indicator not registered"
            )

        registered = self._indicators.pop(handle)

        symbol = registered.symbol
        timeframe = registered.timeframe

        target_is_still_used = any(
            item.symbol == symbol and item.timeframe == timeframe
            for item in self._indicators.values()
        )

        if not target_is_still_used:
            self._cancel_pending_warmup((symbol, timeframe))

            asyncio.create_task(
                self._internal_event_bus.publish(
                    event={
                        "type": InternalEventType.INDICATOR_UNREGISTERED,
                        "payload": {
                            "symbol": symbol,
                            "timeframe": timeframe,
                        },
                    }
                )
            )

    def unregister_all(self):
        """
        Unregister all indicators matching optional filter.
        Returns the number of indicators removed.
        """
        self._indicators = {}

        for target in list(self._warmup_request_tasks):
            self._cancel_pending_warmup(target)

        self._pending_warmup_windows.clear()

        asyncio.create_task(
            self._internal_event_bus.publish(
                event={
                    "type": InternalEventType.INDICATOR_ALL_UNREGISTERED,
                    "payload": {},
                }
            )
        )

    def update_indicator(
        self,
        symbol: str,
        timeframe: str,
        bar: _BarRow,
        completed: bool,
    ) -> None:
        matching_indicators = [
            registered
            for registered in self._indicators.values()
            if registered.symbol == symbol
            and registered.timeframe == timeframe
        ]

        if not matching_indicators:
            return

        runtime_bar = Bar(
            ts=bar.ts.astype(datetime),
            open=float(bar.open),
            high=float(bar.high),
            low=float(bar.low),
            close=float(bar.close),
            volume=float(bar.volume),
        )

        updated_count = 0

        for registered in matching_indicators:
            value: Any | None = None

            if completed:
                value = registered.indicator.update(
                    runtime_bar,
                    BarState.COMPLETED,
                )

                updated_count += 1

            elif (
                registered.update_mode
                == IndicatorUpdateMode.TICK
            ):
                value = registered.indicator.update(
                    runtime_bar,
                    BarState.CURRENT,
                )

                updated_count += 1

            if value is not None:
                registered.value_history.append(
                    value,
                )
            
            self._logger.platform_info(
                message="Indicator calculations finished",
                symbol=symbol,
                timeframe=timeframe,
                window= registered.indicator.required_history,
                value=value,
                indicator_count=updated_count,
            )