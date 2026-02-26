#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""Fetch current Lighter position and set 1% TP/SL via SL/TP orders."""

import math
import os
import time

from config.config import PROXY_CONFIG, TRADE_CONFIG
from service.lighter_client import LighterClient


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


def _floor_to_decimals(value: float, decimals: int) -> float:
    scale = 10 ** decimals
    return math.floor(value * scale) / scale


def close_position(client: LighterClient, symbol: str, wait_seconds: int = 10) -> None:
    pos = client.get_position(symbol)
    if not pos or float(pos.get("positionAmt", 0)) == 0:
        print("No position to close")
        return

    position_amt = float(pos["positionAmt"])
    close_side = "SELL" if position_amt > 0 else "BUY"
    quantity = pos.get("positionAbsStr") or abs(position_amt)

    client.cancel_all_orders()
    resp = client.place_market_order(
        symbol=symbol,
        side=close_side,
        quantity=quantity,
        reduce_only=True,
    )
    print("Close resp:", resp.get("response"))

    for _ in range(max(1, int(wait_seconds))):
        time.sleep(1)
        pos = client.get_position(symbol)
        if not pos or float(pos.get("positionAmt", 0)) == 0:
            print("Position closed")
            return

    raise SystemExit(f"Close order sent but position still exists: {pos}")


def wait_for_position(client: LighterClient, symbol: str, wait_seconds: int = 20) -> dict | None:
    for _ in range(max(1, int(wait_seconds))):
        pos = client.get_position(symbol)
        if pos and float(pos.get("positionAmt", 0) or 0) != 0:
            return pos
        time.sleep(1)
    return None


def main() -> None:
    setup_proxy_env()

    symbol = os.getenv("LIGHTER_SYMBOL", "BTC")
    action = os.getenv("LIGHTER_ACTION", "long").lower()  # long/short
    base_url = TRADE_CONFIG.get("lighter_base_url", "https://mainnet.zklighter.elliot.ai")
    account_index = TRADE_CONFIG.get("lighter_account_index")
    api_key_index = int(TRADE_CONFIG.get("lighter_api_key_index", 3))
    api_private_key = TRADE_CONFIG.get("lighter_privily")
    max_slippage = float(TRADE_CONFIG.get("lighter_max_slippage", 0.005))
    position_value = float(TRADE_CONFIG.get("lighter_position_value", 1000.0))
    leverage = int(TRADE_CONFIG.get("lighter_lever", 2))
    trade_mode = int(TRADE_CONFIG.get("trade_mode") or 1)

    pct_default = str(TRADE_CONFIG.get("stop_loss_pct", 0.01))
    pct = float(os.getenv("TP_SL_PCT", pct_default))

    if account_index is None:
        raise SystemExit("Missing TRADE_CONFIG lighter_account_index")
    if not api_private_key:
        raise SystemExit("Missing TRADE_CONFIG lighter_privily (LIGHTER_API_PRIVATE_KEY)")

    client = LighterClient(
        base_url=base_url,
        account_index=int(account_index),
        api_key_index=api_key_index,
        api_private_key=api_private_key,
        max_slippage=max_slippage,
    )

    try:
        market = client.get_market_info(symbol)

        pos = client.get_position(symbol)
        if not pos or float(pos.get("positionAmt", 0)) == 0:
            side = "BUY" if action in ("long", "buy") else "SELL"
            entry_hint = client.get_ticker_price(symbol)
            if entry_hint <= 0:
                raise SystemExit(f"Failed to get ticker price for {symbol}")

            used_position_value = position_value
            available = None
            if trade_mode == 2:
                available = client.get_available_balance("USDC")
                used_position_value = available * leverage

            raw_qty = used_position_value / entry_hint
            quantity = _floor_to_decimals(raw_qty, market.size_decimals)
            if quantity <= 0:
                raise SystemExit(f"Quantity rounded to 0 (raw={raw_qty}, decimals={market.size_decimals})")

            print(f"trade_mode={trade_mode}")
            if available is not None:
                print(f"available_usdc={available}")
            print(f"position_value={used_position_value}")
            print(f"open_price_hint={entry_hint}")
            print(f"open_quantity={quantity}")

            try:
                client.set_leverage(symbol, leverage)
            except Exception as e:
                print(f"WARNING: set_leverage failed: {e}")

            pos = None
            for attempt in range(2):
                if attempt > 0:
                    print("Open attempt failed, retrying once...")
                try:
                    client.cancel_all_orders()
                except Exception as e:
                    print(f"WARNING: cancel_all_orders failed: {e}")

                try:
                    open_resp = client.place_market_order(
                        symbol=symbol,
                        side=side,
                        quantity=quantity,
                        reduce_only=False,
                    )
                except Exception as e:
                    if attempt == 0:
                        print(f"Open error: {e}")
                        continue
                    raise

                open_response = open_resp.get("response") or {}
                print(f"Open resp (attempt {attempt + 1}):", open_response)

                predicted_ms = open_response.get("predicted_execution_time_ms")
                if predicted_ms:
                    now_ms = int(time.time() * 1000)
                    delay = (int(predicted_ms) - now_ms) / 1000
                    if delay > 0:
                        time.sleep(delay + 0.5)

                pos = wait_for_position(client, symbol)
                if pos:
                    break

            if not pos:
                raise SystemExit(f"Opened order but position still empty for {symbol} (after retry)")

        position_amt = float(pos["positionAmt"])
        direction = "long" if position_amt > 0 else "short"
        entry_price = float(pos.get("entryPrice", 0) or 0)
        if entry_price <= 0:
            entry_price = client.get_ticker_price(symbol)

        if direction == "long":
            close_side = "SELL"
            sl_price = round(entry_price * (1 - pct), market.price_decimals)
            tp_price = round(entry_price * (1 + pct), market.price_decimals)
        else:
            close_side = "BUY"
            sl_price = round(entry_price * (1 + pct), market.price_decimals)
            tp_price = round(entry_price * (1 - pct), market.price_decimals)

        quantity = pos.get("positionAbsStr") or abs(position_amt)

        client.cancel_all_orders()
        sl_resp = client.place_stop_loss_order(
            symbol=symbol,
            side=close_side,
            quantity=quantity,
            trigger_price=sl_price,
            reduce_only=True,
        )
        tp_resp = client.place_take_profit_order(
            symbol=symbol,
            side=close_side,
            quantity=quantity,
            trigger_price=tp_price,
            reduce_only=True,
        )

        print(f"Market: {symbol} (market_id={market.market_id})")
        print(f"Position: {direction} amt={position_amt} entry={entry_price}")
        print(f"SL: {sl_price} ({pct * 100:.2f}%)")
        print(f"TP: {tp_price} ({pct * 100:.2f}%)")
        print("SL resp:", sl_resp.get("response"))
        print("TP resp:", tp_resp.get("response"))

        close_position(client, symbol)
    finally:
        client.close()


if __name__ == "__main__":
    main()
