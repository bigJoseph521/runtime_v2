from __future__ import annotations


from alphovex_sdk.models.position import Position
from alphovex_sdk.context.position_context import PositionContext


class RuntimePositionContext(PositionContext):
    def __init__(self, positions: list[Position]):
        self._positions = list[Position]
    
    def get_all_positions(self):
        return self._positions

    def get_positions_for_symbol(self, symbol: str):
        return [
            p for p in self._positions if p.symbol == symbol
        ]