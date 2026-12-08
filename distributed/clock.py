from __future__ import annotations

import threading
from typing import Iterable, List


class VectorClock:
    """Thread-safe vector clock.

    Policy used by this project:
    - local/send event: increment own component;
    - receive event: merge component-wise max and then increment own component.

    The policy is consistent and documented in RELATORIO.md, as requested by the
    assignment.
    """

    def __init__(self, size: int, own_index: int) -> None:
        self._values = [0] * size
        self._own_index = own_index
        self._lock = threading.RLock()

    def tick(self) -> List[int]:
        with self._lock:
            self._values[self._own_index] += 1
            return list(self._values)

    def receive(self, other: Iterable[int]) -> List[int]:
        other_values = list(other)
        with self._lock:
            if len(other_values) != len(self._values):
                raise ValueError("Relógio vetorial recebido possui tamanho incompatível")
            self._values = [max(a, b) for a, b in zip(self._values, other_values)]
            self._values[self._own_index] += 1
            return list(self._values)

    def snapshot(self) -> List[int]:
        with self._lock:
            return list(self._values)
