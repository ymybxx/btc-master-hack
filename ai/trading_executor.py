from __future__ import annotations

import time
import math
from dataclasses import dataclass
from datetime import datetime, timezone
from threading import Event, Thread
from typing import Optional, List

from config.config import TRADE_CONFIG
from db.clickhouse_client import ClickHouseClient
from indicators.engine.service import IndicatorService
from service.binance_futures_client import BinanceFuturesClient
from service.lighter_client import LighterClient
from utils.logger import setup_logger
from utils.telegram_sender import TelegramSender

logger = setup_logger(__name__)


@dataclass
class TradingConfig:
    model: str = "DeepSeek-V3.2"
    strategy_type: str = "evidence_v1"
    symbol: str = "BTC-USDT-PERP"
    binance_symbol: str = "BTCUSDT"
    lighter_symbol: str = "BTC"
    check_interval: int = 60


class TradingExecutor:
    """
    Executes trading logic based on LLM decisions.
    Supports both simulation and real trading via Binance Futures.
    """

    def __init__(
            self,
            service: IndicatorService,
            config: TradingConfig,
            clickhouse: Optional[ClickHouseClient] = None,
    ) -> None:
        self._service = service
        self._config = config
        self._clickhouse = clickhouse or ClickHouseClient()
        self._stop_event = Event()
        self._thread = Thread(target=self._run_loop, name="trading-executor", daemon=True)

        # Load from TRADE_CONFIG
        self._is_simulation = TRADE_CONFIG.get("is_simulation", True)
        self._trade_mode = int(TRADE_CONFIG.get("trade_mode") or 1)
        self._stop_loss_pct = TRADE_CONFIG.get("stop_loss_pct", 0.01)

        self._exchange = "simulation" if self._is_simulation else (
            "lighter" if TRADE_CONFIG.get("lighter_enable") else "binance"
        )
        if self._exchange == "lighter":
            self._position_value = TRADE_CONFIG.get("lighter_position_value", 1000.0)
            self._leverage = TRADE_CONFIG.get("lighter_lever", 2)
        else:
            self._position_value = TRADE_CONFIG.get("binance_position_value", 1000.0)
            self._leverage = TRADE_CONFIG.get("binance_lever", 2)

        if not self._is_simulation and self._trade_mode == 2 and self._exchange != "lighter":
            logger.warning("trade_mode=2 (all-in) currently not supported on Binance, will use mode=1 sizing.")

        # Telegram
        self._telegram = None
        tg_token = TRADE_CONFIG.get("tg_bot_token")
        tg_chat_id = TRADE_CONFIG.get("tg_chat_id")
        if tg_token and tg_chat_id:
            self._telegram = TelegramSender(
                token=tg_token,
                chat_id=tg_chat_id,
                message_thread_id=TRADE_CONFIG.get("tg_thread_id")
            )

        # Exchange clients (only init if not simulation)
        self._binance: Optional[BinanceFuturesClient] = None
        self._lighter: Optional[LighterClient] = None
        if not self._is_simulation:
            if self._exchange == "lighter":
                base_url = TRADE_CONFIG.get("lighter_base_url")
                account_index = TRADE_CONFIG.get("lighter_account_index")
                api_key_index = TRADE_CONFIG.get("lighter_api_key_index", 3)
                api_private_key = TRADE_CONFIG.get("lighter_privily")
                max_slippage = TRADE_CONFIG.get("lighter_max_slippage", 0.005)

                if base_url and account_index is not None and api_private_key:
                    try:
                        self._lighter = LighterClient(
                            base_url=base_url,
                            account_index=int(account_index),
                            api_key_index=int(api_key_index),
                            api_private_key=api_private_key,
                            max_slippage=float(max_slippage),
                        )
                        self._init_lighter()
                    except Exception as e:
                        logger.error(f"Failed to initialize Lighter: {e}. Falling back to simulation.")
                        self._is_simulation = True
                        self._exchange = "simulation"
                else:
                    logger.error("Lighter config not configured. Falling back to simulation.")
                    self._is_simulation = True
                    self._exchange = "simulation"
            else:
                api_key = TRADE_CONFIG.get("binance_api_key")
                api_secret = TRADE_CONFIG.get("binance_api_secret")
                base_url = TRADE_CONFIG.get("binance_base_url", "https://fapi.binance.com")
                if api_key and api_secret:
                    self._binance = BinanceFuturesClient(api_key, api_secret, base_url)
                    self._init_binance()
                else:
                    logger.error("Binance API keys not configured. Falling back to simulation.")
                    self._is_simulation = True
                    self._exchange = "simulation"

        # State (for simulation mode)
        self._sim_position: Optional[str] = None
        self._sim_entry_price: float = 0.0
        self._last_signal_end_time: Optional[datetime] = None
        self._processed_signal_time: Optional[datetime] = None
        self._last_position_direction: Optional[str] = None

        # Precision cache
        self._qty_precision = 3
        self._price_precision = 2

    def _init_binance(self) -> None:
        """Initialize Binance settings."""
        if not self._binance:
            return
        try:
            self._binance.set_leverage(self._config.binance_symbol, self._leverage)
            logger.info(f"Binance leverage set to {self._leverage}x for {self._config.binance_symbol}")

            qty_prec, price_prec = self._binance.get_symbol_precision(self._config.binance_symbol)
            self._qty_precision = qty_prec
            self._price_precision = price_prec
            logger.info(f"Precision: qty={qty_prec}, price={price_prec}")
        except Exception as e:
            logger.error(f"Failed to initialize Binance: {e}")

    def _init_lighter(self) -> None:
        if not self._lighter:
            return
        try:
            self._lighter.set_leverage(self._config.lighter_symbol, self._leverage)
            market = self._lighter.get_market_info(self._config.lighter_symbol)
            self._qty_precision = market.size_decimals
            self._price_precision = market.price_decimals
            logger.info(
                f"Lighter initialized: leverage={self._leverage}x, qty={self._qty_precision}, price={self._price_precision}"
            )
        except Exception as e:
            logger.error(f"Failed to initialize Lighter: {e}")

    def start(self) -> None:
        self._init_last_position_from_history()
        self._check_and_close_inconsistent_position()
        self._thread.start()
        mode = "SIMULATION" if self._is_simulation else self._exchange.upper()
        logger.info(
            f"TradingExecutor started [{mode}] trade_mode={self._trade_mode} for {self._config.symbol} (LastDir: {self._last_position_direction})")

    def stop(self) -> None:
        self._stop_event.set()
        self._thread.join(timeout=10)
        if self._lighter:
            self._lighter.close()
        logger.info("TradingExecutor stopped")

    def _check_and_close_inconsistent_position(self) -> None:
        """
        Check current position on startup.
        If it exists and is inconsistent with _last_position_direction from history, close it.
        """
        if self._is_simulation:
            return

        try:
            current_direction: Optional[str] = None
            if self._binance:
                pos = self._binance.get_position(self._config.binance_symbol)
                if not pos or pos["positionAmt"] == 0:
                    logger.info("No existing position on exchange.")
                    return
                current_direction = "long" if pos["positionAmt"] > 0 else "short"
                logger.info(f"Found existing position: {current_direction}, amt={pos['positionAmt']}")
            elif self._lighter:
                pos = self._lighter.get_position(self._config.lighter_symbol)
                if not pos or pos["positionAmt"] == 0:
                    logger.info("No existing position on exchange.")
                    return
                current_direction = "long" if pos["positionAmt"] > 0 else "short"
                logger.info(f"Found existing position: {current_direction}, amt={pos['positionAmt']}")
            else:
                return

            # If no history direction calculated, keep the position
            if self._last_position_direction is None:
                logger.info("No history direction calculated, keeping existing position.")
                return

            # If direction matches history, keep it
            if current_direction == self._last_position_direction:
                logger.info(f"Position direction matches history ({current_direction}), keeping position.")
                return

            # Direction mismatch - close the position
            logger.warning(
                f"Position direction ({current_direction}) inconsistent with history ({self._last_position_direction}). Closing position...")

            if self._binance:
                price = self._binance.get_ticker_price(self._config.binance_symbol)
            else:
                price = self._lighter.get_ticker_price(self._config.lighter_symbol)
            close_msg = self._close_position(current_direction, price, "Startup Cleanup (Direction Mismatch)")

            msg = f"⚠️ **Startup Position Cleanup**\n"
            msg += f"Detected position ({current_direction.upper()}) inconsistent with signal history ({self._last_position_direction.upper()})\n"
            msg += close_msg

            if self._telegram:
                self._telegram.send_message(msg)

            logger.info("Inconsistent position closed on startup.")

        except Exception as e:
            logger.error(f"Failed to check/close inconsistent position: {e}")

    def _init_last_position_from_history(self) -> None:
        """Scan 24h history to find the last valid signal direction."""
        query = f"""
            SELECT end_time, action 
            FROM llm_trade_decisions 
            WHERE model = '{self._config.model}' 
              AND strategy_type = '{self._config.strategy_type}'
              AND end_time >= now() - INTERVAL 6 HOUR
            ORDER BY end_time ASC
        """
        try:
            result = self._clickhouse.execute_query(query)
            rows = result.result_rows or []
        except Exception as e:
            logger.warning(f"Failed to fetch history for initialization: {e}")
            return

        if len(rows) < 3:
            logger.info("Not enough signals in history to determine last position direction.")
            return

        signals = []
        for row in rows:
            dt, act = row
            if isinstance(dt, str):
                dt = datetime.fromisoformat(dt.replace(" ", "T")).replace(tzinfo=timezone.utc)
            elif isinstance(dt, datetime):
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                else:
                    dt = dt.astimezone(timezone.utc)
            signals.append({"end_time": dt, "action": act})

        last_valid_action = None
        for i in range(len(signals) - 2):
            t0, t1, t2 = signals[i]["end_time"], signals[i + 1]["end_time"], signals[i + 2]["end_time"]
            if abs((t1 - t0).total_seconds() - 300) > 60 or abs((t2 - t1).total_seconds() - 300) > 60:
                continue
            actions = [
                (signals[i]["action"] or "").lower(),
                (signals[i + 1]["action"] or "").lower(),
                (signals[i + 2]["action"] or "").lower()
            ]
            long_count = actions.count("long")
            short_count = actions.count("short")
            if long_count >= 2 and short_count == 0:
                last_valid_action = "long"
            elif short_count >= 2 and long_count == 0:
                last_valid_action = "short"

        if last_valid_action:
            self._last_position_direction = last_valid_action
            logger.info(f"Initialized last position direction from history: {last_valid_action}")

    def _run_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                self._check_and_trade()
            except Exception as e:
                logger.exception(f"Error in trading loop: {e}")
            if self._stop_event.wait(timeout=self._config.check_interval):
                break

    def _check_and_trade(self) -> None:
        current_price = self._get_current_price()

        # Check TP/SL only in simulation mode (real mode uses exchange stop orders)
        if self._is_simulation and self._sim_position and current_price > 0:
            self._check_tp_sl_simulation(current_price)

        signals = self._fetch_recent_signals()
        action, signal_time = self._analyze_signals(signals)

        if not action or not signal_time:
            return
        if self._processed_signal_time == signal_time:
            return

        self._execute_signal(action, signal_time, current_price)

    def _get_current_price(self) -> float:
        table = "futures_trades" if "PERP" in self._config.symbol else "spot_trades"
        query = f"""
            SELECT price FROM {table} 
            WHERE symbol = '{self._config.symbol}' 
            ORDER BY trade_id DESC LIMIT 1
        """
        try:
            result = self._clickhouse.execute_query(query)
            if result.result_rows:
                return float(result.result_rows[0][0])
        except Exception as e:
            logger.warning(f"Failed to fetch price from DB: {e}")
        return 0.0

    def _fetch_recent_signals(self) -> List[dict]:
        query = f"""
            SELECT end_time, action 
            FROM llm_trade_decisions 
            WHERE model = '{self._config.model}' 
              AND strategy_type = '{self._config.strategy_type}'
            ORDER BY end_time DESC LIMIT 5
        """
        try:
            result = self._clickhouse.execute_query(query)
            signals = []
            for row in result.result_rows:
                dt, act = row
                if isinstance(dt, str):
                    dt = datetime.fromisoformat(dt.replace(" ", "T")).replace(tzinfo=timezone.utc)
                elif isinstance(dt, datetime):
                    if dt.tzinfo is None:
                        dt = dt.replace(tzinfo=timezone.utc)
                    else:
                        dt = dt.astimezone(timezone.utc)
                signals.append({"end_time": dt, "action": act})
            return signals
        except Exception as e:
            logger.error(f"Failed to fetch signals: {e}")
            return []

    def _analyze_signals(self, signals: List[dict]) -> tuple[Optional[str], Optional[datetime]]:
        if len(signals) < 3:
            return None, None

        now = datetime.now(timezone.utc)
        signals = sorted(signals, key=lambda x: x["end_time"], reverse=True)
        candidates = signals[:3]
        latest = candidates[0]

        if (now - latest["end_time"]).total_seconds() > 360:
            return None, None

        t0, t1, t2 = candidates[0]["end_time"], candidates[1]["end_time"], candidates[2]["end_time"]
        if abs((t0 - t1).total_seconds() - 300) > 60 or abs((t1 - t2).total_seconds() - 300) > 60:
            return None, None

        actions = [c["action"].lower() if c["action"] else "neutral" for c in candidates]
        long_count = actions.count("long")
        short_count = actions.count("short")

        if long_count >= 2 and short_count == 0:
            return "long", t0
        elif short_count >= 2 and long_count == 0:
            return "short", t0
        return None, None

    def _execute_signal(self, action: str, signal_time: datetime, price: float) -> None:
        if price <= 0:
            logger.warning("Current price invalid, cannot execute trade.")
            return

        # Check swing trading rule
        if self._last_position_direction and self._last_position_direction == action:
            logger.info(f"Skipping {action}: same as last position direction (swing trading rule)")
            self._processed_signal_time = signal_time
            return

        # Get current position
        current_position = self._get_current_position()
        msg = ""

        # Close opposite position first
        if current_position and current_position != action:
            pnl_info = self._close_position(current_position, price, "Reversal")
            msg += pnl_info + "\n"

        # Open new position
        if not self._has_position():
            success, open_msg = self._open_position(action, price)
            if success:
                self._last_position_direction = action
                self._processed_signal_time = signal_time
                msg += open_msg
                msg += f"Time: {signal_time.strftime('%H:%M UTC')}\n"

                if self._telegram:
                    self._telegram.send_message(msg)
                logger.info(f"Trade executed: {action} at {price}")
        else:
            self._processed_signal_time = signal_time

    def _get_current_position(self) -> Optional[str]:
        """Get current position direction."""
        if self._is_simulation:
            return self._sim_position

        if self._binance:
            try:
                pos = self._binance.get_position(self._config.binance_symbol)
                if pos and pos["positionAmt"] != 0:
                    return "long" if pos["positionAmt"] > 0 else "short"
            except Exception as e:
                logger.error(f"Failed to get position: {e}")

        if self._lighter:
            try:
                pos = self._lighter.get_position(self._config.lighter_symbol)
                if pos and pos["positionAmt"] != 0:
                    return "long" if pos["positionAmt"] > 0 else "short"
            except Exception as e:
                logger.error(f"Failed to get position: {e}")
        return None

    def _has_position(self) -> bool:
        return self._get_current_position() is not None

    def _wait_for_lighter_position(self, wait_seconds: int = 20) -> Optional[dict]:
        if not self._lighter:
            return None
        for _ in range(max(1, int(wait_seconds))):
            try:
                pos = self._lighter.get_position(self._config.lighter_symbol)
            except Exception as e:
                logger.warning(f"Failed to get Lighter position: {e}")
                time.sleep(1)
                continue
            if pos and float(pos.get("positionAmt", 0) or 0) != 0:
                return pos
            time.sleep(1)
        return None

    def _open_position(self, action: str, price: float) -> tuple[bool, str]:
        """Open a new position."""
        # position_value 是总仓位价值，实际保证金 = position_value / leverage
        position_value = self._position_value
        if not self._is_simulation and self._trade_mode == 2:
            if self._lighter:
                try:
                    available = self._lighter.get_available_balance("USDC")
                except Exception as e:
                    return False, f"❌ Failed to fetch Lighter available balance: {e}\n"
                if available <= 0:
                    return False, "❌ Lighter available balance is 0, cannot open position\n"
                position_value = available * self._leverage
            elif self._binance:
                logger.warning("Binance trade_mode=2 not supported yet, using configured position value.")

        margin_used = position_value / self._leverage
        side = "BUY" if action == "long" else "SELL"
        symbol_display = (
            self._config.binance_symbol
            if self._binance
            else self._config.lighter_symbol
            if self._lighter
            else self._config.symbol
        )
        currency = "USDC" if self._lighter and not self._is_simulation else "USDT"
        msg = f"🚀 **Open {action.upper()}**\n"
        msg += f"Symbol: {symbol_display}\n"

        if self._is_simulation:
            quantity = round(position_value / price, self._qty_precision)
            self._sim_position = action
            self._sim_entry_price = price
            msg += f"Price: {price:.2f}\n"
            msg += f"Position: {position_value} {currency} / Margin: {margin_used:.1f} {currency} ({self._leverage}x)\n"
            msg += f"[SIMULATION]\n"
            return True, msg

        if self._lighter:
            current_price = price
            try:
                current_price = float(self._lighter.get_ticker_price(self._config.lighter_symbol) or current_price)
            except Exception:
                pass
            if current_price <= 0:
                return False, "❌ Invalid Lighter price, cannot open position\n"

            if self._trade_mode == 2:
                scale = 10 ** self._qty_precision
                quantity = math.floor((position_value / current_price) * scale) / scale
            else:
                quantity = round(position_value / current_price, self._qty_precision)

            if quantity <= 0:
                return False, "❌ Quantity rounded to 0, cannot open position\n"

            pos = None
            open_response = None
            last_error: Optional[Exception] = None
            for attempt in range(2):
                if attempt > 0:
                    logger.warning("Lighter open attempt failed (no position), retrying once...")

                try:
                    self._lighter.cancel_all_orders()
                except Exception as e:
                    logger.warning(f"Failed to cancel Lighter orders: {e}")

                try:
                    open_resp = self._lighter.place_market_order(
                        symbol=self._config.lighter_symbol,
                        side=side,
                        quantity=quantity,
                        reduce_only=False,
                    )
                    open_response = open_resp.get("response") or {}
                    code = int(open_response.get("code") or 0)
                    if code and code != 200:
                        raise RuntimeError(open_response.get("message") or str(open_response))
                except Exception as e:
                    last_error = e
                    if attempt == 0:
                        continue
                    logger.error(f"Failed to open position on Lighter: {e}")
                    return False, f"❌ Failed to open {action}: {e}\n"

                predicted_ms = None
                if open_response:
                    predicted_ms = open_response.get("predicted_execution_time_ms")
                if predicted_ms:
                    try:
                        now_ms = int(time.time() * 1000)
                        delay = (int(predicted_ms) - now_ms) / 1000
                        if delay > 0:
                            time.sleep(delay + 0.5)
                    except Exception:
                        pass

                pos = self._wait_for_lighter_position()
                if pos:
                    break

            if not pos:
                if last_error:
                    logger.warning(f"Lighter open still empty after retry, last_error={last_error}")
                elif open_response:
                    logger.warning(f"Lighter open still empty after retry, last_response={open_response}")
                return False, "❌ Opened order but position still empty on Lighter (after retry)\n"

            avg_price = float(pos.get("entryPrice", 0) or 0)
            if avg_price <= 0:
                avg_price = current_price
            close_qty: float | str = pos.get("positionAbsStr") or abs(float(pos.get("positionAmt", 0) or 0))

            close_side = "SELL" if action == "long" else "BUY"
            if action == "long":
                sl_price = round(avg_price * (1 - self._stop_loss_pct), self._price_precision)
                tp_price = round(avg_price * (1 + self._stop_loss_pct), self._price_precision)
            else:
                sl_price = round(avg_price * (1 + self._stop_loss_pct), self._price_precision)
                tp_price = round(avg_price * (1 - self._stop_loss_pct), self._price_precision)

            try:
                self._lighter.place_stop_loss_order(
                    symbol=self._config.lighter_symbol,
                    side=close_side,
                    quantity=close_qty,
                    trigger_price=sl_price,
                    reduce_only=True,
                )
            except Exception as e:
                logger.warning(f"Failed to place Lighter stop-loss order: {e}")
            try:
                self._lighter.place_take_profit_order(
                    symbol=self._config.lighter_symbol,
                    side=close_side,
                    quantity=close_qty,
                    trigger_price=tp_price,
                    reduce_only=True,
                )
            except Exception as e:
                logger.warning(f"Failed to place Lighter take-profit order: {e}")

            msg += f"Price: {avg_price:.{self._price_precision}f}\n"
            msg += f"Position: {position_value} {currency} / Margin: {margin_used:.1f} {currency} ({self._leverage}x)\n"
            msg += f"Stop Loss: {sl_price:.{self._price_precision}f} (-{self._stop_loss_pct * 100:.1f}%)\n"
            msg += f"Take Profit: {tp_price:.{self._price_precision}f} (+{self._stop_loss_pct * 100:.1f}%)\n"
            return True, msg

        if not self._binance:
            return False, ""

        try:
            quantity = round(position_value / price, self._qty_precision)
            # Cancel existing orders (regular + algo)
            self._binance.cancel_all_algo_orders(self._config.binance_symbol)
            self._binance.cancel_all_orders(self._config.binance_symbol)

            # Place market order
            order = self._binance.place_market_order(
                self._config.binance_symbol, side, quantity
            )

            avg_price = float(order.get("avgPrice") or 0)
            if avg_price <= 0:
                try:
                    pos = self._binance.get_position(self._config.binance_symbol)
                    if pos and pos.get("entryPrice", 0) > 0:
                        avg_price = float(pos["entryPrice"])
                except Exception as e:
                    logger.warning(f"Failed to fetch entryPrice from position: {e}")
            if avg_price <= 0:
                avg_price = price

            # Place TP/SL via Algo Order API (closePosition=true)
            close_side = "SELL" if action == "long" else "BUY"
            if action == "long":
                sl_price = round(avg_price * (1 - self._stop_loss_pct), self._price_precision)
                tp_price = round(avg_price * (1 + self._stop_loss_pct), self._price_precision)
            else:
                sl_price = round(avg_price * (1 + self._stop_loss_pct), self._price_precision)
                tp_price = round(avg_price * (1 - self._stop_loss_pct), self._price_precision)

            try:
                self._binance.place_stop_loss_algo_close(
                    self._config.binance_symbol, close_side, sl_price
                )
            except Exception as e:
                logger.warning(f"Failed to place stop-loss algo order: {e}")
            try:
                self._binance.place_take_profit_algo_close(
                    self._config.binance_symbol, close_side, tp_price
                )
            except Exception as e:
                logger.warning(f"Failed to place take-profit algo order: {e}")

            msg += f"Price: {avg_price:.2f}\n"
            msg += f"Position: {position_value} {currency} / Margin: {margin_used:.1f} {currency} ({self._leverage}x)\n"
            msg += f"Stop Loss: {sl_price:.2f} (-{self._stop_loss_pct * 100:.1f}%)\n"
            msg += f"Take Profit: {tp_price:.2f} (+{self._stop_loss_pct * 100:.1f}%)\n"
            return True, msg
        except Exception as e:
            logger.error(f"Failed to open position: {e}")
            return False, f"❌ Failed to open {action}: {e}\n"

    def _close_position(self, position: str, price: float, reason: str) -> str:
        """Close current position."""
        msg = f"🔄 **{reason}**\n"

        if self._is_simulation:
            pnl = self._calculate_pnl_simulation(price)
            msg += f"Closed {position.upper()} at {price:.2f}\n"
            msg += f"Entry: {self._sim_entry_price:.2f}\n"
            msg += f"PnL: {pnl:.2f}%\n"
            msg += f"[SIMULATION]\n"
            self._sim_position = None
            self._sim_entry_price = 0.0
            return msg

        if self._lighter:
            try:
                pos = self._lighter.get_position(self._config.lighter_symbol)
                if not pos:
                    return msg

                position_amt = float(pos.get("positionAmt", 0) or 0)
                entry_price = float(pos.get("entryPrice", 0) or 0)
                unrealized_pnl = float(pos.get("unrealizedProfit", 0) or 0)
                quantity = pos.get("positionAbsStr") or abs(position_amt)
                side = "SELL" if position_amt > 0 else "BUY"

                try:
                    self._lighter.cancel_all_orders()
                except Exception as e:
                    logger.warning(f"Failed to cancel Lighter orders: {e}")

                self._lighter.place_market_order(
                    symbol=self._config.lighter_symbol,
                    side=side,
                    quantity=quantity,
                    reduce_only=True,
                )

                close_price = price
                pnl_pct = 0.0
                if entry_price > 0:
                    pnl_pct = ((close_price - entry_price) / entry_price * 100) if position == "long" else (
                            (entry_price - close_price) / entry_price * 100
                    )
                msg += f"Closed {position.upper()} at {close_price:.{self._price_precision}f}\n"
                msg += f"Entry: {entry_price:.{self._price_precision}f}\n"
                msg += f"PnL: {pnl_pct:.2f}% (${unrealized_pnl:.2f})\n"
                return msg
            except Exception as e:
                logger.error(f"Failed to close Lighter position: {e}")
                return f"❌ Failed to close: {e}\n"

        if not self._binance:
            return msg

        try:
            pos = self._binance.get_position(self._config.binance_symbol)
            if not pos:
                return msg

            quantity = abs(pos["positionAmt"])
            entry_price = pos["entryPrice"]
            unrealized_pnl = pos["unrealizedProfit"]
            side = "SELL" if pos["positionAmt"] > 0 else "BUY"

            self._binance.cancel_all_algo_orders(self._config.binance_symbol)
            self._binance.cancel_all_orders(self._config.binance_symbol)
            order = self._binance.place_market_order(
                self._config.binance_symbol, side, quantity, reduce_only=True
            )
            close_price = float(order.get("avgPrice", price))

            pnl_pct = ((close_price - entry_price) / entry_price * 100) if position == "long" else (
                    (entry_price - close_price) / entry_price * 100)
            msg += f"Closed {position.upper()} at {close_price:.2f}\n"
            msg += f"Entry: {entry_price:.2f}\n"
            msg += f"PnL: {pnl_pct:.2f}% (${unrealized_pnl:.2f})\n"
            return msg
        except Exception as e:
            logger.error(f"Failed to close position: {e}")
            return f"❌ Failed to close: {e}\n"

    def _check_tp_sl_simulation(self, price: float) -> None:
        """Check TP/SL for simulation mode only."""
        if not self._sim_position or self._sim_entry_price <= 0:
            return

        pnl_pct = self._calculate_pnl_simulation(price)
        threshold = self._stop_loss_pct * 100

        if pnl_pct >= threshold:
            reason = "Take Profit"
        elif pnl_pct <= -threshold:
            reason = "Stop Loss"
        else:
            return

        msg = f"💰 **{reason} Triggered**\n"
        msg += f"Closed {self._sim_position.upper()} at {price:.2f}\n"
        msg += f"Entry: {self._sim_entry_price:.2f}\n"
        msg += f"PnL: {pnl_pct:.2f}%\n"
        msg += f"[SIMULATION]\n"

        self._sim_position = None
        self._sim_entry_price = 0.0

        if self._telegram:
            self._telegram.send_message(msg)
        logger.info(f"{reason} executed: {pnl_pct:.2f}%")

    def _calculate_pnl_simulation(self, current_price: float) -> float:
        if not self._sim_position or self._sim_entry_price == 0:
            return 0.0
        diff = current_price - self._sim_entry_price
        if self._sim_position == "short":
            diff = -diff
        return (diff / self._sim_entry_price) * 100
