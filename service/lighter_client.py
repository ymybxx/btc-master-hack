"""Lighter perpetual futures client based on lighter-sdk (elliottech/lighter-python)."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from decimal import Decimal, ROUND_DOWN, ROUND_HALF_UP
from threading import Lock, Thread
from typing import Any, Optional

import lighter

from utils.logger import setup_logger

logger = setup_logger(__name__)


@dataclass(frozen=True)
class LighterMarketInfo:
    symbol: str
    market_id: int
    market_type: str
    size_decimals: int
    price_decimals: int


class LighterClient:
    """Sync wrapper around lighter-sdk's async SignerClient."""

    def __init__(
            self,
            base_url: str,
            account_index: int,
            api_key_index: int,
            api_private_key: str,
            timeout: int = 20,
            max_slippage: float = 0.005,
    ) -> None:
        self._base_url = base_url
        self._account_index = int(account_index)
        self._api_key_index = int(api_key_index)
        self._api_private_key = api_private_key
        self._timeout = timeout
        self._max_slippage = max_slippage

        self._client_order_lock = Lock()
        self._client_order_last_ms = 0
        self._client_order_counter = 0

        self._loop = asyncio.new_event_loop()
        self._thread = Thread(target=self._run_loop, name="lighter-client", daemon=True)
        self._thread.start()

        self._signer: Optional[lighter.SignerClient] = None
        self._account_api: Optional[lighter.AccountApi] = None
        self._order_api: Optional[lighter.OrderApi] = None
        self._market_cache: dict[tuple[str, str], LighterMarketInfo] = {}

        self._call(self._init_async())

    def _run_loop(self) -> None:
        asyncio.set_event_loop(self._loop)
        self._loop.run_forever()

    def _call(self, coro: Any) -> Any:
        future = asyncio.run_coroutine_threadsafe(coro, self._loop)
        return future.result(timeout=self._timeout)

    async def _init_async(self) -> None:
        self._signer = lighter.SignerClient(
            url=self._base_url,
            account_index=self._account_index,
            api_private_keys={self._api_key_index: self._api_private_key},
        )
        self._account_api = lighter.AccountApi(self._signer.api_client)
        self._order_api = self._signer.order_api

    def close(self) -> None:
        if self._signer is not None:
            try:
                self._call(self._signer.close())
            except Exception as e:
                logger.warning(f"Failed to close Lighter SignerClient: {e}")

        if self._loop.is_running():
            self._loop.call_soon_threadsafe(self._loop.stop)
        self._thread.join(timeout=2)
        try:
            self._loop.close()
        except Exception:
            pass

    @staticmethod
    def _to_int_price(value: float | str, decimals: int) -> int:
        scale = Decimal(10) ** decimals
        return int((Decimal(str(value)) * scale).quantize(Decimal("1"), rounding=ROUND_HALF_UP))

    @staticmethod
    def _to_int_size(value: float | str, decimals: int) -> int:
        scale = Decimal(10) ** decimals
        return int((Decimal(str(value)) * scale).quantize(Decimal("1"), rounding=ROUND_DOWN))

    def _next_client_order_index(self) -> int:
        """Generate a client_order_index within uint48 range (< 2^48)."""
        max_val = (1 << 48) - 1
        ms = int(time.time() * 1000)

        with self._client_order_lock:
            if ms == self._client_order_last_ms:
                self._client_order_counter = (self._client_order_counter + 1) & 0x7F
            else:
                self._client_order_last_ms = ms
                self._client_order_counter = 0
            idx = (ms << 7) | self._client_order_counter

        if idx > max_val:
            idx = idx % max_val
        return idx

    def get_market_info(self, symbol: str, market_type: str = "perp") -> LighterMarketInfo:
        cache_key = (symbol, market_type)
        if cache_key in self._market_cache:
            return self._market_cache[cache_key]

        if self._order_api is None:
            raise RuntimeError("Lighter client not initialized")

        order_books = self._call(self._order_api.order_books())
        for market in order_books.order_books:
            if market.symbol == symbol and market.market_type == market_type:
                info = LighterMarketInfo(
                    symbol=market.symbol,
                    market_id=int(market.market_id),
                    market_type=market.market_type,
                    size_decimals=int(market.supported_size_decimals),
                    price_decimals=int(market.supported_price_decimals),
                )
                self._market_cache[cache_key] = info
                return info

        raise ValueError(f"Market not found: {symbol} ({market_type})")

    def get_ticker_price(self, symbol: str) -> float:
        """Mid price (best bid/ask)."""
        if self._order_api is None:
            raise RuntimeError("Lighter client not initialized")

        market = self.get_market_info(symbol)
        ob = self._call(self._order_api.order_book_orders(market.market_id, 1))

        best_bid = float(ob.bids[0].price) if ob.bids else 0.0
        best_ask = float(ob.asks[0].price) if ob.asks else 0.0
        if best_bid > 0 and best_ask > 0:
            return (best_bid + best_ask) / 2
        return best_bid or best_ask

    def get_position(self, symbol: str) -> Optional[dict[str, Any]]:
        if self._account_api is None:
            raise RuntimeError("Lighter client not initialized")

        market = self.get_market_info(symbol)
        accounts = self._call(self._account_api.account(by="index", value=str(self._account_index)))
        if not accounts.accounts:
            return None

        account = accounts.accounts[0]
        for pos in account.positions:
            if int(pos.market_id) != market.market_id:
                continue
            position_abs_str = pos.position
            position_abs = float(position_abs_str or 0)
            sign = int(pos.sign or 0)
            position_amt = position_abs * (1 if sign >= 0 else -1)
            if position_amt == 0:
                return None

            return {
                "symbol": symbol,
                "positionAmt": position_amt,
                "positionAbsStr": position_abs_str,
                "entryPrice": float(pos.avg_entry_price or 0),
                "unrealizedProfit": float(pos.unrealized_pnl or 0),
                "realizedProfit": float(pos.realized_pnl or 0),
                "liquidationPrice": float(pos.liquidation_price or 0),
            }

        return None

    def get_available_balance(self, asset_symbol: str = "USDC") -> float:
        if self._account_api is None:
            raise RuntimeError("Lighter client not initialized")

        accounts = self._call(self._account_api.account(by="index", value=str(self._account_index)))
        if not accounts.accounts:
            return 0.0

        account = accounts.accounts[0]

        if getattr(account, "available_balance", None):
            try:
                return float(account.available_balance)
            except Exception:
                pass

        for asset in account.assets or []:
            if str(asset.symbol).upper() != asset_symbol.upper():
                continue
            try:
                return float(asset.balance) - float(asset.locked_balance)
            except Exception:
                return 0.0

        return 0.0

    def set_leverage(self, symbol: str, leverage: int, margin_mode: int = lighter.SignerClient.CROSS_MARGIN_MODE) -> \
    dict[str, Any]:
        if self._signer is None:
            raise RuntimeError("Lighter client not initialized")

        market = self.get_market_info(symbol)
        tx_info, resp, err = self._call(
            self._signer.update_leverage(
                market_index=market.market_id,
                margin_mode=margin_mode,
                leverage=int(leverage),
            )
        )
        if err:
            raise RuntimeError(err)
        return {"tx_info": tx_info, "response": resp.to_dict()}

    def cancel_all_orders(
            self,
            time_in_force: int = lighter.SignerClient.ORDER_TIME_IN_FORCE_IMMEDIATE_OR_CANCEL,
            timestamp_ms: Optional[int] = None,
    ) -> dict[str, Any]:
        if self._signer is None:
            raise RuntimeError("Lighter client not initialized")

        if timestamp_ms is None:
            # Lighter requires CancelAllTime to be nil for ImmediateCancelAll.
            timestamp_ms = 0 if time_in_force == lighter.SignerClient.ORDER_TIME_IN_FORCE_IMMEDIATE_OR_CANCEL else int(
                time.time() * 1000
            )

        tx_info, resp, err = self._call(
            self._signer.cancel_all_orders(
                time_in_force=time_in_force,
                timestamp_ms=int(timestamp_ms),
            )
        )
        if err:
            raise RuntimeError(err)
        return {"tx_info": tx_info, "response": resp.to_dict()}

    def place_market_order(
            self,
            symbol: str,
            side: str,
            quantity: float | str,
            reduce_only: bool = False,
    ) -> dict[str, Any]:
        if self._signer is None:
            raise RuntimeError("Lighter client not initialized")

        market = self.get_market_info(symbol)
        base_amount = self._to_int_size(quantity, market.size_decimals)
        is_ask = side.upper() == "SELL"

        created_tx, resp, err = self._call(
            self._signer.create_market_order_limited_slippage(
                market_index=market.market_id,
                client_order_index=self._next_client_order_index(),
                base_amount=base_amount,
                max_slippage=self._max_slippage,
                is_ask=is_ask,
                reduce_only=reduce_only,
            )
        )
        if err:
            raise RuntimeError(err)
        return {"tx": getattr(created_tx, "to_dict", lambda: created_tx)(), "response": resp.to_dict()}

    def place_stop_loss_order(
            self,
            symbol: str,
            side: str,
            quantity: float | str,
            trigger_price: float | str,
            reduce_only: bool = True,
    ) -> dict[str, Any]:
        if self._signer is None:
            raise RuntimeError("Lighter client not initialized")

        market = self.get_market_info(symbol)
        base_amount = self._to_int_size(quantity, market.size_decimals)
        trigger_price_int = self._to_int_price(trigger_price, market.price_decimals)
        is_ask = side.upper() == "SELL"
        trigger_price_f = float(trigger_price)
        exec_price = trigger_price_f * (1 - self._max_slippage if is_ask else 1 + self._max_slippage)
        exec_price_int = self._to_int_price(exec_price, market.price_decimals)

        created_tx, resp, err = self._call(
            self._signer.create_sl_order(
                market_index=market.market_id,
                client_order_index=self._next_client_order_index(),
                base_amount=base_amount,
                trigger_price=trigger_price_int,
                price=exec_price_int,
                is_ask=is_ask,
                reduce_only=reduce_only,
            )
        )
        if err:
            raise RuntimeError(err)
        return {"tx": getattr(created_tx, "to_dict", lambda: created_tx)(), "response": resp.to_dict()}

    def place_take_profit_order(
            self,
            symbol: str,
            side: str,
            quantity: float | str,
            trigger_price: float | str,
            reduce_only: bool = True,
    ) -> dict[str, Any]:
        if self._signer is None:
            raise RuntimeError("Lighter client not initialized")

        market = self.get_market_info(symbol)
        base_amount = self._to_int_size(quantity, market.size_decimals)
        trigger_price_int = self._to_int_price(trigger_price, market.price_decimals)
        is_ask = side.upper() == "SELL"
        trigger_price_f = float(trigger_price)
        exec_price = trigger_price_f * (1 - self._max_slippage if is_ask else 1 + self._max_slippage)
        exec_price_int = self._to_int_price(exec_price, market.price_decimals)

        created_tx, resp, err = self._call(
            self._signer.create_tp_order(
                market_index=market.market_id,
                client_order_index=self._next_client_order_index(),
                base_amount=base_amount,
                trigger_price=trigger_price_int,
                price=exec_price_int,
                is_ask=is_ask,
                reduce_only=reduce_only,
            )
        )
        if err:
            raise RuntimeError(err)
        return {"tx": getattr(created_tx, "to_dict", lambda: created_tx)(), "response": resp.to_dict()}
