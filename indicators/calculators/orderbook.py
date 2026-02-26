"""订单簿指标集合。"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable, Optional

import pandas as pd

from .base import IndicatorCalculator
from ..domain import DataChannel, IndicatorResult, TimeFrame

__all__ = ["OrderBookSpreadDeviationIndicator", "OrderBookLayerOBIIndicator"]


@dataclass
class _DeviationRun:
    """记录价差偏移事件的信息。"""

    baseline_bid: float = 0.0
    baseline_ask: float = 0.0
    positive_total: float = 0.0
    negative_total: float = 0.0
    end_time: Optional[pd.Timestamp] = None

    def reset(self) -> None:
        self.baseline_bid = 0.0
        self.baseline_ask = 0.0
        self.positive_total = 0.0
        self.negative_total = 0.0
        self.end_time = None


class OrderBookSpreadDeviationIndicator(IndicatorCalculator):
    """统计价差偏移的次数与累计程度。"""

    spread_threshold: float = 0.011
    channel_spread_thresholds: dict[DataChannel, float] = {
        DataChannel.SPOT_ORDERBOOK: 0.011,
        DataChannel.FUTURES_ORDERBOOK: 0.11,
    }

    def __init__(self) -> None:
        super().__init__(
            name="orderbook_spread_deviation",
            channels=(
                DataChannel.SPOT_ORDERBOOK,
                DataChannel.FUTURES_ORDERBOOK
            ),
        )

    def default_timeframes(self, channel: DataChannel) -> Iterable[TimeFrame]:  # pragma: no cover - 常量返回
        return (TimeFrame.MINUTE_1, TimeFrame.MINUTE_5, TimeFrame.MINUTE_30, TimeFrame.HOUR_1)

    def resample_function(self, channel: DataChannel):
        def _resample(data: pd.DataFrame, timeframe: TimeFrame) -> pd.DataFrame:
            freq = timeframe.pandas_freq
            agg = {
                "positive_count": "sum",
                "negative_count": "sum",
                "positive_total": "sum",
                "negative_total": "sum",
            }
            resampled = data.resample(freq).agg(agg)
            return resampled.dropna(how="all")

        return _resample

    def calculate(self, frame: pd.DataFrame, channel: DataChannel) -> Optional[IndicatorResult]:
        if frame.empty:
            return None

        for column in ("best_bid", "best_ask"):
            if column not in frame:
                raise ValueError(f"orderbook_spread_deviation 指标缺少列: {column}")

        df = frame[["best_bid", "best_ask"]].copy()
        df.sort_index(inplace=True)
        threshold = self.get_spread_threshold(channel)
        deviations = self._detect_deviations(df, threshold)
        if deviations.empty:
            last_timestamp = df.index[-1]
            deviations = pd.DataFrame(
                [
                    {
                        "positive_count": 0,
                        "negative_count": 0,
                        "positive_total": 0.0,
                        "negative_total": 0.0,
                    }
                ],
                index=pd.DatetimeIndex([last_timestamp]),
            )
        return IndicatorResult(
            name=self.name,
            channel=channel,
            frame=deviations,
            resample=self.resample_function(channel),
        )

    # 内部 ---------------------------------------------------------------------
    def get_spread_threshold(self, channel: DataChannel) -> float:
        """返回通道对应的阈值，默认退回到全局阈值。"""
        return self.channel_spread_thresholds.get(channel, self.spread_threshold)

    def _detect_deviations(self, data: pd.DataFrame, threshold: float) -> pd.DataFrame:
        data = data.dropna(subset=["best_bid", "best_ask"])
        if data.empty:
            return pd.DataFrame(
                columns=["positive_count", "negative_count", "positive_total", "negative_total"]
            )

        run = _DeviationRun()
        events: list[tuple[pd.Timestamp, float, float]] = []
        previous_bid: Optional[float] = None
        previous_ask: Optional[float] = None
        previous_timestamp: Optional[pd.Timestamp] = None
        run_active = False

        for timestamp, row in data.iterrows():
            bid = float(row["best_bid"])
            ask = float(row["best_ask"])

            if previous_bid is None or previous_ask is None or previous_timestamp is None:
                previous_bid = bid
                previous_ask = ask
                previous_timestamp = timestamp
                continue

            gap = (timestamp - previous_timestamp).total_seconds()
            if gap > 2:
                if run_active and run.end_time is not None and (
                        run.positive_total > 0 or run.negative_total > 0
                ):
                    events.append((run.end_time, run.positive_total, run.negative_total))
                run.reset()
                run_active = False
                previous_bid = bid
                previous_ask = ask
                previous_timestamp = timestamp
                continue

            spread = ask - bid
            if spread > threshold:
                if not run_active:
                    run.baseline_bid = previous_bid
                    run.baseline_ask = previous_ask
                    run_active = True
                self._update_run(run, bid, ask, timestamp)
            else:
                if run_active and run.end_time is not None and (
                        run.positive_total > 0 or run.negative_total > 0
                ):
                    events.append((run.end_time, run.positive_total, run.negative_total))
                run.reset()
                run_active = False

            previous_bid = bid
            previous_ask = ask
            previous_timestamp = timestamp

        if run_active and run.end_time is not None and (
                run.positive_total > 0 or run.negative_total > 0
        ):
            events.append((run.end_time, run.positive_total, run.negative_total))

        if not events:
            return pd.DataFrame(
                columns=["positive_count", "negative_count", "positive_total", "negative_total"]
            )

        records = []
        timestamps = []
        for timestamp, positive_total, negative_total in events:
            timestamps.append(timestamp)
            records.append(
                {
                    "positive_count": 1 if positive_total > 0 else 0,
                    "negative_count": 1 if negative_total > 0 else 0,
                    "positive_total": positive_total,
                    "negative_total": negative_total,
                }
            )

        return pd.DataFrame(records, index=pd.DatetimeIndex(timestamps))

    def _update_run(
            self,
            run: _DeviationRun,
            bid: float,
            ask: float,
            timestamp: pd.Timestamp,
    ) -> None:
        ask_delta = ask - run.baseline_ask
        bid_delta = bid - run.baseline_bid
        net = ask_delta + bid_delta

        if net > 0:
            run.positive_total += ask - bid
        if net < 0:
            run.negative_total += ask - bid
        run.end_time = timestamp


class OrderBookLayerOBIIndicator(IndicatorCalculator):
    """按 bps 距离统计订单簿不平衡。"""

    def __init__(self, layers_bps: Iterable[int] = (1, 3, 10, 30)) -> None:
        super().__init__(
            name="orderbook_layer_obi",
            channels=(
                DataChannel.SPOT_ORDERBOOK,
                DataChannel.FUTURES_ORDERBOOK,
            ),
        )
        unique_layers = sorted({int(layer) for layer in layers_bps if int(layer) > 0})
        if not unique_layers:
            raise ValueError("layers_bps 至少包含一个正整数")
        self.layers_bps = tuple(unique_layers)

    def default_timeframes(self, channel: DataChannel) -> Iterable[TimeFrame]:  # pragma: no cover - 常量返回
        return (TimeFrame.MINUTE_1, TimeFrame.MINUTE_5, TimeFrame.HOUR_1)

    def resample_function(self, channel: DataChannel):
        def _resample(data: pd.DataFrame, timeframe: TimeFrame) -> pd.DataFrame:
            freq = timeframe.pandas_freq
            averaged = data.resample(freq).mean()
            return averaged.dropna(how="all")

        return _resample

    def calculate(self, frame: pd.DataFrame, channel: DataChannel) -> Optional[IndicatorResult]:
        if frame.empty:
            return None

        required = {"bids", "asks", "best_bid", "best_ask"}
        missing = required - set(frame.columns)
        if missing:
            raise ValueError(f"orderbook_layer_obi 缺少列: {sorted(missing)}")

        records = []
        timestamps = []
        for timestamp, row in frame.iterrows():
            bids = row.get("bids") or []
            asks = row.get("asks") or []
            best_bid = row.get("best_bid")
            best_ask = row.get("best_ask")
            if best_bid is None or best_ask is None:
                continue

            mid = (float(best_bid) + float(best_ask)) / 2.0
            snapshot = {"mid_price": mid}
            for layer in self.layers_bps:
                obi_value, bid_vol, ask_vol, total_vol = self._compute_layer_stats(mid, bids, asks, layer)
                snapshot[f"obi_bp_{layer}"] = obi_value
                snapshot[f"bid_vol_bp_{layer}"] = bid_vol
                snapshot[f"ask_vol_bp_{layer}"] = ask_vol
                snapshot[f"depth_vol_bp_{layer}"] = total_vol
            records.append(snapshot)
            timestamps.append(timestamp)

        if not records:
            return None

        result = pd.DataFrame(records, index=pd.DatetimeIndex(timestamps))
        return IndicatorResult(
            name=self.name,
            channel=channel,
            frame=result,
            resample=self.resample_function(channel),
        )

    @staticmethod
    def _compute_layer_stats(mid: float, bids, asks, layer_bps: int) -> tuple[float, float, float, float]:
        band = mid * (layer_bps / 10000.0)
        bid_lower = mid - band
        ask_upper = mid + band

        bid_vol = 0.0
        for level in bids:
            try:
                price, qty = float(level[0]), float(level[1])
            except (TypeError, ValueError, IndexError):
                continue
            if bid_lower <= price <= mid:
                bid_vol += max(qty, 0.0)

        ask_vol = 0.0
        for level in asks:
            try:
                price, qty = float(level[0]), float(level[1])
            except (TypeError, ValueError, IndexError):
                continue
            if mid <= price <= ask_upper:
                ask_vol += max(qty, 0.0)

        total = bid_vol + ask_vol
        if total <= 0:
            return (0.0, 0.0, 0.0, 0.0)
        obi = (bid_vol - ask_vol) / total
        return (obi, bid_vol, ask_vol, total)
