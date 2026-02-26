"""FetchTask 及 TaskManager 实现。"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import datetime
from typing import Awaitable, Callable, Dict, List, Optional, Tuple

import pandas as pd

from utils.logger import setup_logger

__all__ = ["FetchTask", "FetchTaskStore", "TaskManager"]


logger = setup_logger(__name__)


def _normalize_timestamp(value: Optional[datetime | str | pd.Timestamp]) -> Optional[pd.Timestamp]:
    if value is None:
        return None
    if isinstance(value, pd.Timestamp):
        return value.tz_convert("UTC") if value.tzinfo else value.tz_localize("UTC")
    if isinstance(value, datetime):
        if value.tzinfo:
            return pd.Timestamp(value).tz_convert("UTC")
        return pd.Timestamp(value).tz_localize("UTC")
    return pd.Timestamp(value, tz="UTC")


@dataclass(frozen=True)
class FetchTask:
    table: str
    symbol: str
    start: pd.Timestamp
    end: Optional[pd.Timestamp]
    period: pd.Timedelta
    execute_time: pd.Timestamp
    metadata: Dict[str, object] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, "start", _normalize_timestamp(self.start) or pd.Timestamp.now(tz="UTC"))
        object.__setattr__(self, "end", _normalize_timestamp(self.end))
        object.__setattr__(self, "execute_time", _normalize_timestamp(self.execute_time) or pd.Timestamp.now(tz="UTC"))

    @property
    def key(self) -> str:
        return f"{self.table}:{self.symbol}"

    @property
    def identity(self) -> str:
        end = self.end.isoformat() if self.end is not None else "open"
        return f"{self.key}:{self.start.isoformat()}:{end}"


class FetchTaskStore:
    """内存任务池，支持幂等新增与按规则弹出。"""

    def __init__(self) -> None:
        self._tasks: List[FetchTask] = []
        self._task_map: Dict[str, FetchTask] = {}

    def add(self, task: FetchTask) -> None:
        if task.identity in self._task_map:
            return
        self._tasks.append(task)
        self._task_map[task.identity] = task

    def ensure_task(
        self,
        table: str,
        symbol: str,
        start: pd.Timestamp,
        end: Optional[pd.Timestamp],
        period: pd.Timedelta,
        execute_time: pd.Timestamp,
        metadata: Optional[Dict[str, object]] = None,
    ) -> FetchTask:
        task = FetchTask(
            table=table,
            symbol=symbol,
            start=start,
            end=end,
            period=period,
            execute_time=execute_time,
            metadata=metadata or {},
        )
        self.add(task)
        return task

    def pop_ready(self, now: pd.Timestamp, limit: int) -> Tuple[FetchTask, ...]:
        ready = [task for task in self._tasks if task.execute_time <= now]
        if not ready:
            return tuple()
        ready.sort(key=lambda task: (task.start, task.execute_time), reverse=True)
        picked: List[FetchTask] = []
        occupied_keys = set()
        for task in ready:
            if len(picked) >= limit:
                break
            if task.key in occupied_keys:
                continue
            picked.append(task)
            occupied_keys.add(task.key)
            self._task_map.pop(task.identity, None)
            self._tasks.remove(task)
        return tuple(picked)

    def __len__(self) -> int:  # pragma: no cover - 简单调试辅助
        return len(self._tasks)


class TaskManager:
    """并发执行 FetchTask 的调度器。"""

    def __init__(
        self,
        store: FetchTaskStore,
        concurrency: int,
        executor: Callable[[FetchTask], Awaitable[None]],
        poll_interval: float = 1.0,
    ) -> None:
        self.store = store
        self.concurrency = max(1, concurrency)
        self.executor = executor
        self.poll_interval = poll_interval
        self._running: Dict[asyncio.Task, FetchTask] = {}
        self._loop_task: Optional[asyncio.Task] = None
        self._shutdown = asyncio.Event()

    async def start(self) -> None:
        if self._loop_task:
            return
        self._shutdown.clear()
        self._loop_task = asyncio.create_task(self._run())

    async def stop(self) -> None:
        if not self._loop_task:
            return
        self._shutdown.set()
        await self._loop_task
        self._loop_task = None

    def notify_new_task(self) -> None:
        return

    async def _run(self) -> None:
        try:
            while not self._shutdown.is_set():
                self._drain_completed()
                now = pd.Timestamp.now(tz="UTC")
                available = self.concurrency - len(self._running)
                logger.debug(
                    "Task loop tick now=%s available=%s running=%s queued=%s",
                    now.isoformat(),
                    available,
                    len(self._running),
                    len(self.store),
                )
                if available > 0:
                    ready = self.store.pop_ready(now, available)
                    for task in ready:
                        self._spawn_task(task)
                    if ready:
                        logger.info(
                            "Dispatched %s fetch tasks (concurrency=%s)",
                            len(ready),
                            self.concurrency,
                        )
                await asyncio.sleep(self.poll_interval)
        finally:
            self._drain_completed()

    def _spawn_task(self, task: FetchTask) -> None:
        async def runner() -> None:
            await self.executor(task)

        handle = asyncio.create_task(runner())
        self._running[handle] = task

    def _drain_completed(self) -> None:
        if not self._running:
            return
        done = [task for task in list(self._running) if task.done()]
        for handle in done:
            self._running.pop(handle, None)
