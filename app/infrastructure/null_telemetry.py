"""
Repositorio de telemetria no-op: nao persiste em lugar nenhum. Usado no modo
"so arquivo" (TELEMETRY_SINK=file), em que a gravacao vai para arquivos .jsonl
locais via JsonFileWriter, sem tocar no banco. Devolve ids de mentira para que a
regra de domain/hold.py valha tambem nesse modo (so o valor novo vai ao arquivo).
"""

import itertools

from app.domain.entities import TelemetryEvent


class NullTelemetryRepository:
    def __init__(self) -> None:
        self._ids = itertools.count(1)

    def insert(self, event: TelemetryEvent) -> int:
        return next(self._ids)

    def extend_hold(self, row_id: int, held_until, repeats: int) -> bool:
        return True

    def last_state(self, machine_id: str, category: str):
        return None
