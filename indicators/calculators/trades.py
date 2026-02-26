"""基于交易明细的指标计算器集合。"""

from __future__ import annotations

import math
from datetime import date, datetime, timezone, timedelta
from typing import Iterable, Optional

import pandas as pd

from .base import IndicatorCalculator
from ..domain import DataChannel, IndicatorResult, TimeFrame

__all__ = ["TradePriceIndicator", "OptionPremiumImbalanceIndicator"]


class TradePriceIndicator(IndicatorCalculator):
    """生成价格、成交量等基础逐笔指标。"""

    def __init__(self) -> None:
        super().__init__(
            name="trade_price",
            channels=(
                DataChannel.SPOT_TRADES,
                DataChannel.FUTURES_TRADES,
            ),
        )

    def default_timeframes(self, channel: DataChannel) -> Iterable[TimeFrame]:  # pragma: no cover - 常量返回
        return (TimeFrame.MINUTE_1, TimeFrame.MINUTE_5, TimeFrame.MINUTE_30, TimeFrame.HOUR_1)

    def resample_function(self, channel: DataChannel):
        def _resample(data: pd.DataFrame, timeframe: TimeFrame) -> pd.DataFrame:
            freq = timeframe.pandas_freq
            price = data["price"].resample(freq)
            ohlc = price.agg(["first", "max", "min", "last"]).rename(
                columns={"first": "open", "max": "high", "min": "low", "last": "close"}
            )
            volume = data["quantity"].resample(freq).sum().rename("volume")
            notional = data["notional"].resample(freq).sum().rename("turnover")
            trade_count = data["price"].resample(freq).count().rename("trade_count")
            buy_volume = data["buy_volume"].resample(freq).sum().rename("buy_volume")
            sell_volume = data["sell_volume"].resample(freq).sum().rename("sell_volume")
            ofi = (
                (buy_volume - sell_volume)
                / (buy_volume + sell_volume).replace(0, pd.NA)
            ).rename("ofi")
            ofi = ofi.infer_objects(copy=False).fillna(0.0)
            combined = pd.concat(
                [ohlc, volume, notional, trade_count, buy_volume, sell_volume, ofi],
                axis=1,
            )
            # drop windows with no trades entirely to avoid NaN OHLC emissions
            combined = combined[combined["trade_count"] > 0]
            return combined.dropna(how="all")

        return _resample

    def calculate(self, frame: pd.DataFrame, channel: DataChannel) -> Optional[IndicatorResult]:
        if frame.empty:
            return None

        required = {"price", "quantity"}
        missing = required - set(frame.columns)
        if missing:
            raise ValueError(f"trade_price 指标缺少必要列: {sorted(missing)}")

        df = frame.copy()
        df["notional"] = df["price"] * df["quantity"]
        if "instrument_name" in df.columns and "symbol" not in df.columns:
            df["symbol"] = df["instrument_name"]
        df["side"] = df.get("side")
        normalized_side = df["side"].astype(str).str.lower()
        df["buy_volume"] = df["quantity"].where(normalized_side == "buy", 0.0)
        df["sell_volume"] = df["quantity"].where(normalized_side == "sell", 0.0)
        total_volume = df["buy_volume"] + df["sell_volume"]
        df["ofi"] = ((df["buy_volume"] - df["sell_volume"]) / total_volume.replace(0, pd.NA)).fillna(0.0)

        columns = ["price", "quantity", "notional", "side", "buy_volume", "sell_volume", "ofi"]
        if "trade_id" in df.columns:
            columns.append("trade_id")
        if "symbol" in df.columns:
            columns.append("symbol")

        return IndicatorResult(
            name=self.name,
            channel=channel,
            frame=df[columns],
            resample=self.resample_function(channel),
        )


class OptionPremiumImbalanceIndicator(IndicatorCalculator):
    """计算期权权利金买盘不平衡。"""

    def __init__(self) -> None:
        super().__init__(
            name="option_premium_imbalance",
            channels=(DataChannel.OPTIONS_TRADES,),
        )

    def default_timeframes(self, channel: DataChannel) -> Iterable[TimeFrame]:  # pragma: no cover - 常量返回
        return (TimeFrame.MINUTE_1, TimeFrame.MINUTE_5, TimeFrame.MINUTE_30, TimeFrame.HOUR_1)

    def resample_function(self, channel: DataChannel):
        def _resample(data: pd.DataFrame, timeframe: TimeFrame) -> pd.DataFrame:
            freq = timeframe.pandas_freq
            call = data["call_buy_premium"].resample(freq).sum()
            put = data["put_buy_premium"].resample(freq).sum()
            imbalance = (call - put) / (call + put + 1e-9)
            aggregated = pd.concat(
                [call.rename("call_buy_premium"), put.rename("put_buy_premium"), imbalance.rename("premium_imbalance")],
                axis=1,
            )
            return aggregated.dropna(how="all")

        return _resample

    def calculate(self, frame: pd.DataFrame, channel: DataChannel) -> Optional[IndicatorResult]:
        if frame.empty:
            return None

        required = {"price", "quantity", "symbol", "side"}
        missing = required - set(frame.columns)
        if missing:
            raise ValueError(f"option_premium_imbalance 缺少必要列: {sorted(missing)}")

        df = frame.copy()
        df["price"] = pd.to_numeric(df["price"], errors="coerce")
        df["quantity"] = pd.to_numeric(df["quantity"], errors="coerce")
        df["contracts"] = pd.to_numeric(df.get("contracts"), errors="coerce")
        df["iv"] = pd.to_numeric(df.get("iv"), errors="coerce")
        df["index_price"] = pd.to_numeric(df.get("index_price"), errors="coerce")
        df["strike"] = pd.to_numeric(df.get("strike"), errors="coerce")
        df["side"] = df["side"].str.lower()

        premiums = []
        timestamps = []
        for timestamp, row in df.iterrows():
            ts = pd.Timestamp(timestamp)
            if ts.tzinfo is None:
                ts = ts.tz_localize(timezone.utc)
            else:
                ts = ts.tz_convert(timezone.utc)
            premium = _compute_premium(row, ts)
            if premium is None:
                continue
            premiums.append(premium)
            timestamps.append(timestamp)

        if not premiums:
            return None

        premium_df = pd.DataFrame(premiums, index=pd.DatetimeIndex(timestamps))
        premium_df["premium_imbalance"] = (
                                                  premium_df["call_buy_premium"] - premium_df["put_buy_premium"]
                                          ) / (premium_df["call_buy_premium"] + premium_df["put_buy_premium"] + 1e-9)

        return IndicatorResult(
            name=self.name,
            channel=channel,
            frame=premium_df,
            resample=self.resample_function(channel),
        )


def _compute_premium(row: pd.Series, timestamp: pd.Timestamp) -> Optional[dict]:
    side = row.get("side")
    if side != "buy":
        return None

    option_type = _resolve_option_type(row)
    strike = _resolve_strike(row)
    expiry = _resolve_expiry(row, timestamp)
    if option_type is None or strike is None or expiry is None:
        return None

    iv = row.get("iv")
    if iv is None or not math.isfinite(iv):
        return None
    sigma = iv / 100.0

    underlying = row.get("index_price")
    if underlying is None or not math.isfinite(underlying):
        underlying = row.get("price")
    if underlying is None or not math.isfinite(underlying):
        return None

    tau = (expiry - timestamp).total_seconds() / (365 * 24 * 3600)
    if tau <= 0:
        return None

    delta = _bs_delta(option_type, underlying, strike, sigma, tau)
    contracts = row.get("contracts")
    if contracts is None or not math.isfinite(contracts):
        contracts = row.get("quantity")
    if contracts is None or not math.isfinite(contracts):
        return None

    buy_premium = abs(delta) * abs(row["price"]) * abs(contracts) * underlying
    is_call = option_type == "call"
    return {
        "call_buy_premium": buy_premium if is_call else 0.0,
        "put_buy_premium": buy_premium if not is_call else 0.0,
    }


def _resolve_option_type(row: pd.Series) -> Optional[str]:
    option_type = row.get("option_type")
    if isinstance(option_type, str):
        option_type = option_type.lower()
        if option_type.startswith("c"):
            return "call"
        if option_type.startswith("p"):
            return "put"
    return None


def _resolve_strike(row: pd.Series) -> Optional[float]:
    strike = row.get("strike")
    if strike is not None and math.isfinite(strike):
        return float(strike)
    return None


def _resolve_expiry(row: pd.Series, default_timestamp: pd.Timestamp) -> Optional[datetime]:
    expiry = row.get("expire_date")
    if isinstance(expiry, pd.Timestamp):
        ts = expiry.tz_localize(timezone.utc) if expiry.tzinfo is None else expiry.tz_convert(timezone.utc)
        return ts + timedelta(days=1)
    if isinstance(expiry, datetime):
        dt = expiry if expiry.tzinfo else expiry.replace(tzinfo=timezone.utc)
        return dt + timedelta(days=1)
    if isinstance(expiry, date):
        return datetime(expiry.year, expiry.month, expiry.day, tzinfo=timezone.utc) + timedelta(days=1)
    if isinstance(expiry, str):
        try:
            parsed = pd.to_datetime(expiry, utc=True)
            if isinstance(parsed, pd.Timestamp):
                return parsed.to_pydatetime() + timedelta(days=1)
        except Exception:
            pass
    return None


def _bs_delta(option_type: str, spot: float, strike: float, sigma: float, tau_years: float) -> float:
    if sigma <= 0 or tau_years <= 0:
        return 0.0
    d1 = (math.log(spot / strike) + 0.5 * sigma ** 2 * tau_years) / (sigma * math.sqrt(tau_years))
    n = 0.5 * (1.0 + math.erf(d1 / math.sqrt(2.0)))
    if option_type == "call":
        return n
    return n - 1.0
