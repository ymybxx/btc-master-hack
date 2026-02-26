#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""Simple prompt launcher that prints a trading prompt."""

from __future__ import annotations

import argparse
import sys

from ai import PromptBuilder, PromptRequest
from indicators.domain import TimeFrame
from indicators.engine.service import IndicatorService
from utils.logger import setup_logger
from utils.time_utils import ensure_utc_timestamp

logger = setup_logger(__name__)


def _parse_timeframes(value: str) -> list[TimeFrame]:
    items = [item.strip() for item in value.split(",") if item.strip()]
    if not items:
        return []
    lookup = {tf.label: tf for tf in TimeFrame}
    unknown = [item for item in items if item not in lookup]
    if unknown:
        raise ValueError(f"Unsupported timeframe labels: {', '.join(unknown)}")
    return [lookup[item] for item in items]


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate and print trading prompt.")
    parser.add_argument(
        "--symbol",
        default=None,
        help="Symbol hint (BTC, BTC-USDT, or BTC-USDT-PERP).",
    )
    parser.add_argument("--base-asset", default="BTC", help="Base asset, e.g., BTC.")
    parser.add_argument("--quote-asset", default="USDT", help="Quote asset, e.g., USDT.")
    parser.add_argument("--spot-symbol", default=None, help="Override spot symbol, e.g., BTC-USDT.")
    parser.add_argument("--futures-symbol", default=None, help="Override futures symbol, e.g., BTC-USDT-PERP.")
    parser.add_argument("--options-symbol", default=None, help="Override options symbol, e.g., BTC.")
    parser.add_argument("--hours", type=int, default=72, help="History hours to fetch.")
    parser.add_argument("--start", default=None, help="Start time (ISO8601).")
    parser.add_argument("--end", default=None, help="End time (ISO8601).")
    parser.add_argument(
        "--timeframes",
        default="5m,15m,1h",
        help="Comma-separated timeframe labels (e.g., 5m,15m,1h).",
    )
    parser.add_argument("--top-k", type=int, default=20, help="Top-K events by strength.")
    parser.add_argument("--per-type-top-k", type=int, default=3, help="Top-K events per event type.")
    parser.add_argument("--recent-bars", type=int, default=5, help="Recent bars to include per series.")
    args = parser.parse_args()

    timeframes = _parse_timeframes(args.timeframes)
    request = PromptRequest(
        symbol=args.symbol,
        base_asset=args.base_asset,
        quote_asset=args.quote_asset,
        spot_symbol=args.spot_symbol,
        futures_symbol=args.futures_symbol,
        options_symbol=args.options_symbol,
        history_hours=args.hours,
        start=ensure_utc_timestamp(args.start),
        end=ensure_utc_timestamp(args.end),
        timeframes=tuple(timeframes) if timeframes else PromptRequest().timeframes,
        top_k_events=args.top_k,
        per_type_top_k_events=args.per_type_top_k,
        recent_bars=args.recent_bars,
    )
    service = IndicatorService()
    builder = PromptBuilder(service)
    prompt = builder.build_prompt(request)
    print(prompt)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        logger.error("Prompt launcher failed: %s", exc)
        sys.exit(1)
