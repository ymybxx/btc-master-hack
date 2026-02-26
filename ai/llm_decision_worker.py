"""Background worker that calls an LLM for trading decisions and stores results."""

from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from threading import Event, Thread
from typing import Any, Optional, Sequence

import requests

from ai.prompt_builder import EvidencePromptBuilder, FocusedPromptBuilder, PromptBuilder, PromptRequest
from config.config import CLICKHOUSE_CONFIG, DMX_API_TOKEN
from db.clickhouse_client import ClickHouseClient
from indicators.engine.service import IndicatorService
from utils.logger import setup_logger

logger = setup_logger(__name__)


@dataclass(frozen=True)
class LLMDecisionConfig:
    model: str = "DeepSeek-V3.2"
    strategy_type: str = "evidence_v1"
    history_hours: int = 48
    interval_minutes: int = 5
    base_url: str = "https://www.dmxapi.com/v1"
    timeout_seconds: int = 45
    temperature: float = 0.2


class LLMDecisionWorker:
    """Periodically builds a prompt, calls the LLM, and writes results to ClickHouse."""

    def __init__(
            self,
            service: IndicatorService,
            config: Optional[LLMDecisionConfig] = None,
            clickhouse: Optional[ClickHouseClient] = None,
    ) -> None:
        self._service = service
        self._config = config or _load_llm_config_from_env()
        self._clickhouse = clickhouse or ClickHouseClient()
        self._builder = _build_prompt_builder(service, self._config.strategy_type)
        self._stop_event = Event()
        self._thread = Thread(target=self._run_loop, name="llm-decision-worker", daemon=True)
        self._table = "llm_trade_decisions"

    def start(self) -> None:
        self._thread.start()
        logger.info(
            "LLM 决策线程已启动 model=%s strategy=%s",
            self._config.model,
            self._config.strategy_type,
        )

    def stop(self) -> None:
        self._stop_event.set()
        self._thread.join(timeout=10)
        logger.info("LLM 决策线程已停止")

    def _run_loop(self) -> None:
        self._ensure_table()
        while not self._stop_event.is_set():
            now = datetime.now(timezone.utc)
            next_tick = self._next_tick(now)
            sleep_seconds = max(0.0, (next_tick - now).total_seconds())
            if self._stop_event.wait(timeout=sleep_seconds):
                break
            self._execute_cycle(next_tick)

    def _next_tick(self, now: datetime) -> datetime:
        interval = self._config.interval_minutes
        minute_bucket = (now.minute // interval) * interval
        aligned = now.replace(second=0, microsecond=0, minute=minute_bucket)
        is_aligned = now.minute % interval == 0 and now.second == 0 and now.microsecond == 0
        if is_aligned:
            return aligned
        return aligned + timedelta(minutes=interval)

    def _execute_cycle(self, end_time: datetime) -> None:
        start_time = end_time - timedelta(hours=self._config.history_hours)
        request = PromptRequest(
            start=start_time,
            end=end_time,
            history_hours=self._config.history_hours,
        )
        try:
            prompt = self._builder.build_prompt(request)
        except Exception as exc:
            logger.exception("生成 LLM prompt 失败: %s", exc)
            return

        prompt = (
                f"Current time (UTC): {end_time.isoformat()}\n"
                f"Analysis window (UTC): {start_time.isoformat()} -> {end_time.isoformat()}\n\n"
                + prompt
        )

        response_payload, action, confidence = self._call_llm(prompt)
        if response_payload is None:
            return
        self._persist_result(
            start_time=start_time,
            end_time=end_time,
            prompt=prompt,
            model=self._config.model,
            strategy_type=self._config.strategy_type,
            raw_response=response_payload,
            action=action,
            confidence=confidence,
        )

    def _call_llm(self, prompt: str) -> tuple[Optional[str], Optional[str], Optional[float]]:
        if not DMX_API_TOKEN:
            logger.error("未配置 DMX_API_TOKEN，跳过 LLM 调用")
            return None, None, None
        url = f"{self._config.base_url}/chat/completions"
        headers = {
            "Authorization": f"Bearer {DMX_API_TOKEN}",
            "Content-Type": "application/json",
        }
        payload = {
            "model": self._config.model,
            "messages": [{"role": "user", "content": prompt}],
            "response_format": {"type": "json_object"},
            "temperature": self._config.temperature,
        }
        try:
            response = requests.post(url, headers=headers, json=payload, timeout=self._config.timeout_seconds)
            response.raise_for_status()
        except Exception as exc:
            logger.exception("调用 LLM 失败: %s", exc)
            return None, None, None

        try:
            data = response.json()
        except ValueError:
            logger.error("LLM 返回非 JSON 响应")
            return None, None, None

        content = _extract_content(data)
        normalized = _normalize_json_content(content)
        if normalized is None:
            logger.error("LLM 返回内容不是有效 JSON，跳过写入")
            return None, None, None
        raw_response, parsed_payload = normalized
        action, confidence = _parse_action_confidence_from_dict(parsed_payload)
        logger.info(
            "LLM 决策完成 action=%s confidence=%s",
            action,
            confidence,
        )
        return raw_response, action, confidence

    def _ensure_table(self) -> None:
        database = CLICKHOUSE_CONFIG.get("database")
        table = f"{database}.{self._table}" if database else self._table
        ddl = f"""
        CREATE TABLE IF NOT EXISTS {table} (
            start_time DateTime64(3, 'UTC'),
            end_time DateTime64(3, 'UTC'),
            prompt String,
            strategy_type String,
            model String,
            raw_response String,
            action Nullable(String),
            confidence Nullable(Float64),
            created_at DateTime64(3, 'UTC') DEFAULT now64(3, 'UTC')
        )
        ENGINE = MergeTree
        PARTITION BY toYYYYMM(end_time)
        ORDER BY (strategy_type, end_time)
        """
        try:
            self._clickhouse.execute_command(ddl)
        except Exception as exc:
            logger.exception("创建 ClickHouse 表失败: %s", exc)
            raise

    def _persist_result(
            self,
            start_time: datetime,
            end_time: datetime,
            prompt: str,
            strategy_type: str,
            model: str,
            raw_response: str,
            action: Optional[str],
            confidence: Optional[float],
    ) -> None:
        database = CLICKHOUSE_CONFIG.get("database")
        table = f"{database}.{self._table}" if database else self._table
        rows = [
            [
                start_time,
                end_time,
                prompt,
                strategy_type,
                model,
                raw_response,
                action,
                confidence,
            ]
        ]
        try:
            self._clickhouse.insert_data(
                table,
                rows,
                column_names=[
                    "start_time",
                    "end_time",
                    "prompt",
                    "strategy_type",
                    "model",
                    "raw_response",
                    "action",
                    "confidence",
                ],
            )
            logger.info("LLM 决策已写入 ClickHouse end_time=%s", end_time.isoformat())
        except Exception as exc:
            logger.exception("写入 ClickHouse 失败: %s", exc)


class LLMDecisionWorkerGroup:
    """Runs multiple LLM decision workers in parallel."""

    def __init__(self, workers: Sequence[LLMDecisionWorker]) -> None:
        self._workers = list(workers)

    @property
    def workers(self) -> Sequence[LLMDecisionWorker]:
        return tuple(self._workers)

    def start(self) -> None:
        for worker in self._workers:
            worker.start()

    def stop(self) -> None:
        for worker in self._workers:
            worker.stop()


def _extract_content(payload: dict[str, Any]) -> str:
    choices = payload.get("choices", [])
    if not choices:
        return ""
    message = choices[0].get("message") or {}
    content = message.get("content")
    return content if isinstance(content, str) else ""


def _parse_action_confidence_from_dict(payload: dict[str, Any]) -> tuple[Optional[str], Optional[float]]:
    action = payload.get("action")
    confidence = payload.get("confidence")
    action_value = str(action) if action is not None else None
    try:
        confidence_value = float(confidence) if confidence is not None else None
    except (TypeError, ValueError):
        confidence_value = None
    return action_value, confidence_value


def _normalize_json_content(content: str) -> Optional[tuple[str, dict[str, Any]]]:
    if not content:
        return None
    parsed = _parse_json_block(content)
    if not isinstance(parsed, dict):
        return None
    normalized = json.dumps(parsed, ensure_ascii=False, separators=(",", ":"))
    return normalized, parsed


def _parse_json_block(content: str) -> Optional[dict[str, Any]]:
    try:
        data = json.loads(content)
    except ValueError:
        data = None

    if isinstance(data, dict):
        return data

    match = re.search(r"\{.*\}", content, flags=re.DOTALL)
    if not match:
        return None
    snippet = match.group(0)
    try:
        parsed = json.loads(snippet)
    except ValueError:
        return None
    return parsed if isinstance(parsed, dict) else None


def _load_llm_config_from_env() -> LLMDecisionConfig:
    strategy_type = os.getenv("LLM_DECISION_STRATEGY")
    if strategy_type:
        return LLMDecisionConfig(strategy_type=strategy_type.strip().lower())
    return LLMDecisionConfig()


def _parse_strategy_list(value: Optional[str]) -> list[str]:
    if not value:
        return []
    raw_items = [item.strip().lower() for item in re.split(r"[,\s]+", value) if item.strip()]
    deduped = []
    seen = set()
    for item in raw_items:
        if item in seen:
            continue
        seen.add(item)
        deduped.append(item)
    return deduped


def build_llm_workers(
        service: IndicatorService,
        config: Optional[LLMDecisionConfig] = None,
) -> list[LLMDecisionWorker]:
    if config is not None:
        return [LLMDecisionWorker(service, config)]

    strategy_list = _parse_strategy_list(os.getenv("LLM_DECISION_STRATEGIES"))
    if strategy_list:
        workers: list[LLMDecisionWorker] = []
        for strategy in strategy_list:
            worker_config = LLMDecisionConfig(strategy_type=strategy)
            workers.append(LLMDecisionWorker(service, worker_config))
        return workers

    return [LLMDecisionWorker(service)]


def _build_prompt_builder(service: IndicatorService, strategy_type: str) -> PromptBuilder:
    normalized = (strategy_type or "default").strip().lower()
    logger.info("LLM prompt builder running in public-demo mode strategy=%s", normalized or "default")
    if normalized == EvidencePromptBuilder.STRATEGY_NAME:
        return EvidencePromptBuilder(service)
    if normalized == FocusedPromptBuilder.STRATEGY_NAME:
        return FocusedPromptBuilder(service)
    if normalized != "default":
        logger.warning("未知 LLM 策略 %s，回退 default", strategy_type)
    return PromptBuilder(service)
