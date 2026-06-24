from __future__ import annotations

from collections import defaultdict

from typing import Callable

from application.event_handling.events_model import InternalEventType

class InternalEventBus:
    def __init__(self):
        self._consumers : defaultdict[InternalEventType, list[Callable]] = defaultdict(list)
    
    def subscribe(self, event_type: InternalEventType, handler):
        self._consumers[event_type].append(handler)
    
    async def publish(self, event):
        event_type = event["type"]

        if event_type == InternalEventType.STATUS_CHANGED:
            for handler in self._consumers[event_type]:
                await handler(event["new_status"])
    

