#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""Fetch current BTCUSDT position and set 1% TP/SL via Binance Futures Algo Orders."""

import os

from config.config import PROXY_CONFIG, TRADE_CONFIG
from service.binance_futures_client import BinanceFuturesClient


def setup_proxy_env() -> None:
    if not PROXY_CONFIG.get("enabled"):
        return

    proxy_host = PROXY_CONFIG.get("host")
    proxy_url = PROXY_CONFIG.get("url")
    if not proxy_host and not proxy_url:
        return

    http_proxy = proxy_url or f"http://{proxy_host}"
    https_proxy = proxy_url or f"http://{proxy_host}"
    if proxy_url:
        all_proxy = proxy_url.replace("http://", "socks5://") if proxy_url.startswith("http://") else proxy_url
    else:
        all_proxy = f"socks5://{proxy_host}"

    os.environ["http_proxy"] = http_proxy
    os.environ["https_proxy"] = https_proxy
    os.environ["all_proxy"] = all_proxy


def main() -> None:
    setup_proxy_env()

    symbol = os.getenv("BINANCE_SYMBOL", "BTCUSDT")
    api_key = TRADE_CONFIG.get("binance_api_key")
    api_secret = TRADE_CONFIG.get("binance_api_secret")
    base_url = TRADE_CONFIG.get("binance_base_url", "https://fapi.binance.com")

    if not api_key or not api_secret:
        raise SystemExit("Missing TRADE_CONFIG binance_api_key / binance_api_secret")

    client = BinanceFuturesClient(api_key=api_key, api_secret=api_secret, base_url=base_url)

    pos = client.get_position(symbol)
    if not pos or float(pos.get("positionAmt", 0)) == 0:
        print(f"No position for {symbol}")
        return

    position_amt = float(pos["positionAmt"])
    direction = "long" if position_amt > 0 else "short"

    entry_price = float(pos.get("entryPrice", 0) or 0)
    if entry_price <= 0:
        entry_price = client.get_ticker_price(symbol)

    _qty_prec, price_prec = client.get_symbol_precision(symbol)

    pct = 0.01
    if direction == "long":
        close_side = "SELL"
        sl_price = round(entry_price * (1 - pct), price_prec)
        tp_price = round(entry_price * (1 + pct), price_prec)
    else:
        close_side = "BUY"
        sl_price = round(entry_price * (1 + pct), price_prec)
        tp_price = round(entry_price * (1 - pct), price_prec)

    client.cancel_all_algo_orders(symbol)
    client.cancel_all_orders(symbol)

    sl_resp = client.place_stop_loss_algo_close(symbol=symbol, side=close_side, trigger_price=sl_price)
    tp_resp = client.place_take_profit_algo_close(symbol=symbol, side=close_side, trigger_price=tp_price)

    print(f"Position: {direction} amt={position_amt} entry={entry_price}")
    print(f"SL: {sl_price} ({pct*100:.1f}%)")
    print(f"TP: {tp_price} ({pct*100:.1f}%)")
    print("SL resp:", sl_resp)
    print("TP resp:", tp_resp)


if __name__ == "__main__":
    main()
