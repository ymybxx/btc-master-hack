"""Public/demo prompt builders for hackathon submissions.

This module intentionally keeps only a sample strategy template. The production
signal-combination logic should live in a private module outside this repository.
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Mapping, Optional, Sequence

import pandas as pd

from indicators.domain import DataChannel, TimeFrame
from indicators.engine.service import IndicatorService
from utils.logger import setup_logger
from utils.time_utils import ensure_frame_utc, ensure_utc_timestamp

logger = setup_logger(__name__)

HistoryProvider = Callable[
    [str, DataChannel, int, Optional[TimeFrame], Optional[str], Optional[pd.Timestamp], Optional[pd.Timestamp]],
    pd.DataFrame,
]


@dataclass(frozen=True)
class RiskConstraints:
    """Risk/execution constraints included in the LLM prompt."""

    max_position_pct: float = 0.2
    max_leverage: float = 3.0
    allowed_actions: Sequence[str] = ("long", "short", "flat")
    time_in_force: str = "ioc"
    notes: str = "Avoid signals when liquidity is thin."


@dataclass(frozen=True)
class PromptRequest:
    """Prompt generation input for market context and time window."""

    symbol: Optional[str] = None
    base_asset: str = "BTC"
    quote_asset: str = "USDT"
    spot_symbol: Optional[str] = None
    futures_symbol: Optional[str] = None
    options_symbol: Optional[str] = None
    timeframes: Sequence[TimeFrame] = (
        TimeFrame.MINUTE_5,
        TimeFrame.MINUTE_15,
        TimeFrame.MINUTE_30,
        TimeFrame.HOUR_1,
    )
    history_hours: int = 72
    start: Optional[pd.Timestamp] = None
    end: Optional[pd.Timestamp] = None
    top_k_events: int = 20
    per_type_top_k_events: int = 3
    recent_bars: int = 5
    risk_constraints: RiskConstraints = field(default_factory=RiskConstraints)


@dataclass(frozen=True)
class IndicatorSpec:
    name: str
    channel: DataChannel
    label: str


class PromptBuilder:
    """Builds a sanitized demo prompt from indicator snapshots."""

    STRATEGY_NAME = "default"

    def __init__(
        self,
        service: IndicatorService,
        history_provider: Optional[HistoryProvider] = None,
    ) -> None:
        self._service = service
        self._history_provider = history_provider or self._service.get_history
        self._specs = self._default_specs()

    def build_prompt(self, request: PromptRequest) -> str:
        symbol_map = self._resolve_symbols(request)
        start_ts = ensure_utc_timestamp(request.start)
        end_ts = ensure_utc_timestamp(request.end)

        matrix: Dict[str, Dict[str, Mapping[str, object]]] = {}
        coverage: List[Mapping[str, object]] = []

        for timeframe in request.timeframes:
            tf_key = timeframe.label
            matrix[tf_key] = {}
            for spec in self._specs:
                symbol = symbol_map.get(spec.channel, "")
                frame = self._fetch_frame(
                    spec=spec,
                    request=request,
                    timeframe=timeframe,
                    symbol=symbol,
                    start_ts=start_ts,
                    end_ts=end_ts,
                )
                matrix[tf_key][spec.label] = self._frame_snapshot(frame, request.recent_bars)
                coverage.append(
                    self._coverage_item(
                        frame=frame,
                        spec=spec,
                        timeframe=timeframe,
                        symbol=symbol,
                    )
                )

        data_quality = self._summarize_coverage(coverage)
        prompt = self._render_prompt(
            request=request,
            symbol_map=symbol_map,
            indicator_matrix=matrix,
            data_quality=data_quality,
        )
        logger.info(
            "Generated PUBLIC DEMO prompt strategy=%s symbol=%s timeframes=%s",
            self.STRATEGY_NAME,
            request.symbol or request.base_asset,
            ",".join(tf.label for tf in request.timeframes),
        )
        return prompt

    def _default_specs(self) -> List[IndicatorSpec]:
        # Keep a small representative set for demo submissions.
        return [
            IndicatorSpec("trade_price", DataChannel.SPOT_TRADES, "spot_trade_price"),
            IndicatorSpec("trade_price", DataChannel.FUTURES_TRADES, "futures_trade_price"),
            IndicatorSpec("orderbook_layer_obi", DataChannel.FUTURES_ORDERBOOK, "futures_orderbook_obi"),
            IndicatorSpec("open_interest", DataChannel.FUTURES_OPEN_INTEREST, "open_interest"),
            IndicatorSpec("global_account_ratio", DataChannel.FUTURES_LONG_SHORT_RATIO, "global_account_ratio"),
            IndicatorSpec("option_premium_imbalance", DataChannel.OPTIONS_TRADES, "option_premium_imbalance"),
        ]

    def _fetch_frame(
        self,
        spec: IndicatorSpec,
        request: PromptRequest,
        timeframe: TimeFrame,
        symbol: str,
        start_ts: Optional[pd.Timestamp],
        end_ts: Optional[pd.Timestamp],
    ) -> pd.DataFrame:
        try:
            frame = self._history_provider(
                spec.name,
                spec.channel,
                request.history_hours,
                timeframe,
                symbol,
                start_ts,
                end_ts,
            )
        except Exception:
            logger.exception(
                "History fetch failed indicator=%s channel=%s timeframe=%s symbol=%s",
                spec.name,
                spec.channel.value,
                timeframe.label,
                symbol,
            )
            frame = pd.DataFrame()
        return ensure_frame_utc(frame)

    def _frame_snapshot(self, frame: pd.DataFrame, recent_bars: int) -> Mapping[str, object]:
        if frame.empty:
            return {
                "rows": 0,
                "start": None,
                "end": None,
                "fields": {},
            }

        numeric_cols = frame.select_dtypes(include=["number"]).columns.tolist()
        numeric_cols = numeric_cols[:8]

        fields: Dict[str, Mapping[str, object]] = {}
        for column in numeric_cols:
            series = frame[column]
            snap = self._series_snapshot(series, recent_bars)
            if snap:
                fields[column] = snap

        return {
            "rows": int(len(frame)),
            "start": _timestamp_iso(frame.index.min()),
            "end": _timestamp_iso(frame.index.max()),
            "fields": fields,
        }

    def _series_snapshot(self, series: pd.Series, recent_bars: int) -> Mapping[str, object]:
        if not isinstance(series, pd.Series):
            return {}
        values = series.dropna()
        if values.empty:
            return {}

        last = _safe_float(values.iloc[-1])
        prev = _safe_float(values.iloc[-2]) if len(values) >= 2 else None
        delta = None
        if last is not None and prev is not None:
            delta = last - prev

        mean = _safe_float(values.mean())
        std = _safe_float(values.std())
        min_v = _safe_float(values.min())
        max_v = _safe_float(values.max())
        z = None
        if last is not None and mean is not None and std not in (None, 0.0):
            z = (last - mean) / std

        return {
            "last": last,
            "delta": _safe_float(delta),
            "z": _safe_float(z),
            "mean": mean,
            "std": std,
            "min": min_v,
            "max": max_v,
            "recent": _tail_values(values, recent_bars),
            "timestamp": _timestamp_iso(values.index[-1]),
        }

    def _coverage_item(
        self,
        frame: pd.DataFrame,
        spec: IndicatorSpec,
        timeframe: TimeFrame,
        symbol: str,
    ) -> Mapping[str, object]:
        last_partial = None
        if not frame.empty:
            duration = pd.Timedelta(timeframe.pandas_freq)
            now_utc = pd.Timestamp.now(tz="UTC")
            last_ts = frame.index.max()
            last_partial = bool(now_utc < last_ts + duration)

        return {
            "indicator": spec.label,
            "timeframe": timeframe.label,
            "symbol": symbol,
            "rows": int(len(frame)),
            "start": _timestamp_iso(frame.index.min()) if not frame.empty else None,
            "end": _timestamp_iso(frame.index.max()) if not frame.empty else None,
            "last_bar_partial": last_partial,
        }

    def _render_prompt(
        self,
        request: PromptRequest,
        symbol_map: Mapping[DataChannel, str],
        indicator_matrix: Mapping[str, Mapping[str, Mapping[str, object]]],
        data_quality: Mapping[str, object],
    ) -> str:
        spot_symbol = symbol_map.get(DataChannel.SPOT_TRADES, "")
        futures_symbol = symbol_map.get(DataChannel.FUTURES_TRADES, "")
        options_symbol = symbol_map.get(DataChannel.OPTIONS_TRADES, "")
        constraints = request.risk_constraints

        quality_json = json.dumps(data_quality, ensure_ascii=True, separators=(",", ":"))
        matrix_json = json.dumps(indicator_matrix, ensure_ascii=True, separators=(",", ":"))

        return (
            "Role: You are a trading decision assistant.\n"
            "Submission mode: public_demo (core strategy intentionally removed).\n"
            f"Strategy: {self.STRATEGY_NAME}\n"
            f"Market: spot={spot_symbol} futures={futures_symbol} options={options_symbol}\n"
            "\n"
            "Decision rules (demo-safe):\n"
            f"{self._decision_rules_text()}\n"
            "\n"
            "Data quality summary:\n"
            f"{quality_json}\n"
            "\n"
            "Indicator snapshot matrix (timeframe -> indicator -> generic stats):\n"
            f"{matrix_json}\n"
            "\n"
            "Risk/Execution Constraints:\n"
            f"- max_position_pct: {constraints.max_position_pct}\n"
            f"- max_leverage: {constraints.max_leverage}\n"
            f"- allowed_actions: {', '.join(constraints.allowed_actions)}\n"
            f"- time_in_force: {constraints.time_in_force}\n"
            f"- notes: {constraints.notes}\n"
            "\n"
            "Output schema (JSON only):\n"
            "{\n"
            '  "action": "long|short|flat",\n'
            '  "confidence": 0.0,\n'
            '  "reason": "请用中文说明依据（引用矩阵中的字段）",\n'
            '  "invalidation": "请用中文说明何时失效",\n'
            '  "entry_type": "breakout|pullback|chase|none"\n'
            "}\n"
        )

    def _decision_rules_text(self) -> str:
        return (
            "- This repository only provides a demo strategy shell; proprietary scoring is omitted.\n"
            "- Use only provided matrix fields; do not invent prices or hidden thresholds.\n"
            "- If data quality is poor or signals are conflicting, prefer action=flat.\n"
            "- Keep confidence conservative and tied to observed consistency across timeframes."
        )

    @staticmethod
    def _summarize_coverage(coverage: Sequence[Mapping[str, object]]) -> Mapping[str, object]:
        missing = []
        partial = []
        for item in coverage:
            label = f"{item.get('indicator')}@{item.get('timeframe')}"
            if item.get("rows", 0) == 0:
                missing.append(label)
            elif item.get("last_bar_partial"):
                partial.append(label)
        return {
            "missing_count": len(missing),
            "partial_count": len(partial),
            "missing": missing[:20],
            "partial": partial[:20],
        }

    def _resolve_symbols(self, request: PromptRequest) -> Dict[DataChannel, str]:
        base_asset = request.base_asset
        quote_asset = request.quote_asset
        spot_symbol = request.spot_symbol
        futures_symbol = request.futures_symbol
        options_symbol = request.options_symbol

        if request.symbol:
            parsed = _parse_symbol_hint(request.symbol)
            base_asset = parsed.get("base_asset", base_asset)
            quote_asset = parsed.get("quote_asset", quote_asset)
            spot_symbol = spot_symbol or parsed.get("spot_symbol")
            futures_symbol = futures_symbol or parsed.get("futures_symbol")
            options_symbol = options_symbol or parsed.get("options_symbol")

        spot_symbol = spot_symbol or f"{base_asset}-{quote_asset}"
        futures_symbol = futures_symbol or f"{base_asset}-{quote_asset}-PERP"
        options_symbol = options_symbol or base_asset

        return {
            DataChannel.SPOT_TRADES: spot_symbol,
            DataChannel.SPOT_ORDERBOOK: spot_symbol,
            DataChannel.FUTURES_TRADES: futures_symbol,
            DataChannel.FUTURES_ORDERBOOK: futures_symbol,
            DataChannel.FUTURES_OPEN_INTEREST: futures_symbol,
            DataChannel.FUTURES_LONG_SHORT_RATIO: futures_symbol,
            DataChannel.OPTIONS_TRADES: options_symbol,
            DataChannel.OPTIONS_ORDERBOOK: options_symbol,
        }


class FocusedPromptBuilder(PromptBuilder):
    """Demo profile preserving original class/interface name."""

    STRATEGY_NAME = "focused_v1"

    def _decision_rules_text(self) -> str:
        return (
            super()._decision_rules_text()
            + "\n"
            + "- For direction bias, prioritize 30m/1h snapshots; for timing, prioritize 5m/15m."
        )


class EvidencePromptBuilder(PromptBuilder):
    """Demo profile preserving original class/interface name."""

    STRATEGY_NAME = "evidence_v1"

    def _decision_rules_text(self) -> str:
        return (
            super()._decision_rules_text()
            + "\n"
            + "- Treat each indicator independently first, then aggregate with conservative confidence."
        )


def _safe_float(value: object) -> Optional[float]:
    if value is None:
        return None
    if isinstance(value, (int, float)) and math.isfinite(value):
        return float(value)
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(number):
        return None
    return number


def _tail_values(series: pd.Series, recent_bars: int) -> List[float]:
    if recent_bars <= 0:
        return []
    values = series.tail(recent_bars).tolist()
    result: List[float] = []
    for value in values:
        casted = _safe_float(value)
        if casted is not None:
            result.append(casted)
    return result


def _timestamp_iso(value: object) -> Optional[str]:
    if value is None:
        return None
    ts = pd.Timestamp(value)
    if ts.tzinfo is None:
        ts = ts.tz_localize("UTC")
    else:
        ts = ts.tz_convert("UTC")
    return ts.isoformat()


def _parse_symbol_hint(value: str) -> Dict[str, str]:
    value = value.strip()
    if "-" not in value:
        return {
            "base_asset": value,
            "options_symbol": value,
        }

    parts = value.split("-")
    if len(parts) < 2:
        return {}

    base_asset = parts[0]
    quote_asset = parts[1]
    is_perp = len(parts) >= 3 and parts[2].upper().startswith("PERP")

    return {
        "base_asset": base_asset,
        "quote_asset": quote_asset,
        "spot_symbol": f"{base_asset}-{quote_asset}",
        "futures_symbol": value if is_perp else f"{base_asset}-{quote_asset}-PERP",
        "options_symbol": base_asset,
    }
