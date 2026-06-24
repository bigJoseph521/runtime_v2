from __future__ import annotations

from collections import defaultdict

from typing import Callable

from application.event_handling.events_model import ExternalEventType

class ExternalEventBus:
    def __init__(self):
        self._consumers : defaultdict[ExternalEventType, list[Callable]] = defaultdict(list)
    
    def subscribe(self, event_type: ExternalEventType, handler):
        self._consumers[event_type].append(handler)
    
    def publish(self, event):
        event_type = event["type"]

        for handler in self._consumers[event_type]:
            handler(event)

