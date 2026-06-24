from __future__ import annotations

from datetime import datetime

from alphovex_sdk.context.time_context import TimeContext

from domain.model import RuntimeMode


class RuntimeTimeContext(TimeContext):

    def __init__(self, mode: RuntimeMode):
        self._mode = mode
        self._now = datetime(2020, 1, 1, 0, 0, 0)
    
    def now(self):
        if self._mode == RuntimeMode.BACKTEST:
            return self._now
        else:
            return datetime.now()
    
    def today(self):
        if self._mode == RuntimeMode.BACKTEST:
            return self._now.date()
        else:
            return datetime.today()
    
    def update(self, new_time: datetime):
        self._now = new_time

