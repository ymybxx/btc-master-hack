"""Binance USDT-M Futures API Client."""

import hashlib
import hmac
import time
from typing import Optional, Dict, Any
from urllib.parse import urlencode

import requests

from utils.logger import setup_logger

logger = setup_logger(__name__)


class BinanceFuturesClient:
    """Simple Binance Futures API client for trading."""

    def __init__(
            self,
            api_key: str,
            api_secret: str,
            base_url: str = "https://fapi.binance.com",
            timeout: int = 10,
    ):
        self.api_key = api_key
        self.api_secret = api_secret
        self.base_url = base_url
        self.timeout = timeout
        self.session = requests.Session()
        self.session.headers.update({"X-MBX-APIKEY": api_key})

    def _sign(self, params: Dict[str, Any]) -> str:
        query_string = urlencode(params)
        signature = hmac.new(
            self.api_secret.encode("utf-8"),
            query_string.encode("utf-8"),
            hashlib.sha256
        ).hexdigest()
        return signature

    def _request(
            self,
            method: str,
            endpoint: str,
            params: Optional[Dict[str, Any]] = None,
            signed: bool = False,
    ) -> Dict[str, Any]:
        url = f"{self.base_url}{endpoint}"
        params = params or {}

        if signed:
            params["timestamp"] = int(time.time() * 1000)
            params["signature"] = self._sign(params)

        try:
            if method == "GET":
                response = self.session.get(url, params=params, timeout=self.timeout)
            elif method == "POST":
                response = self.session.post(url, params=params, timeout=self.timeout)
            elif method == "DELETE":
                response = self.session.delete(url, params=params, timeout=self.timeout)
            else:
                raise ValueError(f"Unsupported method: {method}")

            response.raise_for_status()
            return response.json()
        except requests.exceptions.HTTPError as e:
            error_msg = ""
            try:
                error_msg = response.json()
            except Exception:
                error_msg = response.text
            logger.error(f"Binance API error: {e}, response: {error_msg}")
            raise
        except Exception as e:
            logger.error(f"Binance request failed: {e}")
            raise

    # ========== Account ==========
    def get_account(self) -> Dict[str, Any]:
        """Get account information."""
        return self._request("GET", "/fapi/v2/account", signed=True)

    def get_balance(self, asset: str = "USDT") -> float:
        """Get available balance for an asset."""
        account = self.get_account()
        for balance in account.get("assets", []):
            if balance["asset"] == asset:
                return float(balance["availableBalance"])
        return 0.0

    def get_positions(self, symbol: Optional[str] = None) -> list:
        """Get current positions."""
        account = self.get_account()
        positions = []
        for pos in account.get("positions", []):
            amt = float(pos.get("positionAmt", 0))
            if amt != 0:
                if symbol is None or pos["symbol"] == symbol:
                    positions.append({
                        "symbol": pos["symbol"],
                        "positionAmt": amt,
                        "entryPrice": float(pos.get("entryPrice", 0)),
                        "unrealizedProfit": float(pos.get("unrealizedProfit", 0)),
                        "leverage": int(pos.get("leverage", 1)),
                        "positionSide": pos.get("positionSide", "BOTH"),
                    })
        return positions

    def get_position(self, symbol: str) -> Optional[Dict[str, Any]]:
        """Get position for a specific symbol."""
        positions = self.get_positions(symbol)
        return positions[0] if positions else None

    # ========== Trading ==========
    def set_leverage(self, symbol: str, leverage: int) -> Dict[str, Any]:
        """Set leverage for a symbol."""
        params = {"symbol": symbol, "leverage": leverage}
        return self._request("POST", "/fapi/v1/leverage", params=params, signed=True)

    def place_market_order(
            self,
            symbol: str,
            side: str,  # BUY or SELL
            quantity: float,
            reduce_only: bool = False,
    ) -> Dict[str, Any]:
        """Place a market order."""
        params = {
            "symbol": symbol,
            "side": side,
            "type": "MARKET",
            "quantity": quantity,
        }
        if reduce_only:
            params["reduceOnly"] = "true"
        return self._request("POST", "/fapi/v1/order", params=params, signed=True)

    def place_stop_loss_order(
            self,
            symbol: str,
            side: str,  # BUY (for short SL) or SELL (for long SL)
            quantity: float,
            stop_price: float,
    ) -> Dict[str, Any]:
        """Deprecated: STOP_MARKET migrated to Algo Order API; use place_stop_loss_algo_close instead."""
        params = {
            "algoType": "CONDITIONAL",
            "symbol": symbol,
            "side": side,
            "type": "STOP_MARKET",
            "triggerPrice": stop_price,
            "quantity": quantity,
            "reduceOnly": "true",
        }
        return self._request("POST", "/fapi/v1/algoOrder", params=params, signed=True)

    # ========== Algo Orders ==========
    def place_stop_loss_algo_close(
            self,
            symbol: str,
            side: str,
            trigger_price: float,
            working_type: str = "CONTRACT_PRICE",
    ) -> Dict[str, Any]:
        """Place STOP_MARKET close-all order via Algo Order API."""
        params = {
            "algoType": "CONDITIONAL",
            "symbol": symbol,
            "side": side,
            "type": "STOP_MARKET",
            "triggerPrice": trigger_price,
            "workingType": working_type,
            "closePosition": "true",
        }
        return self._request("POST", "/fapi/v1/algoOrder", params=params, signed=True)

    def place_take_profit_algo_close(
            self,
            symbol: str,
            side: str,
            trigger_price: float,
            working_type: str = "CONTRACT_PRICE",
    ) -> Dict[str, Any]:
        """Place TAKE_PROFIT_MARKET close-all order via Algo Order API."""
        params = {
            "algoType": "CONDITIONAL",
            "symbol": symbol,
            "side": side,
            "type": "TAKE_PROFIT_MARKET",
            "triggerPrice": trigger_price,
            "workingType": working_type,
            "closePosition": "true",
        }
        return self._request("POST", "/fapi/v1/algoOrder", params=params, signed=True)

    def get_open_algo_orders(
            self,
            symbol: Optional[str] = None,
            algo_type: str = "CONDITIONAL",
    ) -> list[dict]:
        """Get open algo orders."""
        params: Dict[str, Any] = {"algoType": algo_type}
        if symbol:
            params["symbol"] = symbol
        result = self._request("GET", "/fapi/v1/openAlgoOrders", params=params, signed=True)
        if isinstance(result, list):
            return result
        return []

    def cancel_algo_order(self, algo_id: int) -> Dict[str, Any]:
        """Cancel a single algo order."""
        params = {"algoId": algo_id}
        return self._request("DELETE", "/fapi/v1/algoOrder", params=params, signed=True)

    def cancel_all_algo_orders(self, symbol: str) -> None:
        """Cancel all open algo orders for a symbol."""
        try:
            orders = self.get_open_algo_orders(symbol=symbol)
        except Exception as e:
            logger.warning(f"Failed to fetch open algo orders: {e}")
            return
        for order in orders:
            algo_id = order.get("algoId")
            if not algo_id:
                continue
            try:
                self.cancel_algo_order(int(algo_id))
            except Exception as e:
                logger.warning(f"Failed to cancel algo order {algo_id}: {e}")

    def cancel_all_orders(self, symbol: str) -> Dict[str, Any]:
        """Cancel all open orders for a symbol."""
        params = {"symbol": symbol}
        return self._request("DELETE", "/fapi/v1/allOpenOrders", params=params, signed=True)

    def get_open_orders(self, symbol: Optional[str] = None) -> list:
        """Get all open orders."""
        params = {}
        if symbol:
            params["symbol"] = symbol
        return self._request("GET", "/fapi/v1/openOrders", params=params, signed=True)

    # ========== Market Data ==========
    def get_ticker_price(self, symbol: str) -> float:
        """Get current price for a symbol."""
        result = self._request("GET", "/fapi/v1/ticker/price", params={"symbol": symbol})
        return float(result.get("price", 0))

    def get_exchange_info(self, symbol: Optional[str] = None) -> Dict[str, Any]:
        """Get exchange information."""
        params = {}
        if symbol:
            params["symbol"] = symbol
        return self._request("GET", "/fapi/v1/exchangeInfo", params=params)

    def get_symbol_precision(self, symbol: str) -> tuple[int, int]:
        """Get quantity and price precision for a symbol."""
        info = self.get_exchange_info(symbol)
        for sym in info.get("symbols", []):
            if sym["symbol"] == symbol:
                quantity_precision = sym.get("quantityPrecision", 3)
                price_precision = sym.get("pricePrecision", 2)
                return quantity_precision, price_precision
        return 3, 2
