import asyncio
from dataclasses import dataclass, field
from datetime import datetime


@dataclass
class PassResult:
    started_at: datetime | None = None
    finished_at: datetime | None = None
    total_items: int = 0
    updated: int = 0
    failed: list[dict] = field(default_factory=list)
    mode: str = "idle"
    error: str | None = None


class AppState:
    def __init__(self) -> None:
        self.last = PassResult()
        self.lock = asyncio.Lock()

    async def set_last(self, result: PassResult) -> None:
        async with self.lock:
            self.last = result

    async def snapshot(self) -> PassResult:
        async with self.lock:
            return self.last


state = AppState()