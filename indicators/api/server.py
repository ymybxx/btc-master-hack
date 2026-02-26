"""面向前端的指标实时推送服务。"""

from __future__ import annotations

import asyncio
import contextlib
from datetime import datetime
from typing import Any, Dict, Optional, Sequence

from aiohttp import WSMsgType, web
import pandas as pd

from config.config import CLICKHOUSE_CONFIG
from db.clickhouse_client import get_clickhouse_client
from ..domain import DataChannel, TimeFrame
from ..engine import IndicatorService
from ..engine.dispatcher import Subscription
from ai import PromptBuilder, PromptRequest, RiskConstraints
from utils.time_utils import ensure_utc_timestamp

__all__ = ["IndicatorAPIServer", "create_app"]


def _cors_headers(request: web.Request) -> Dict[str, str]:
    origin = request.headers.get("Origin") or "*"
    allow_headers = request.headers.get("Access-Control-Request-Headers") or "Content-Type, Authorization"
    return {
        "Access-Control-Allow-Origin": origin,
        "Access-Control-Allow-Methods": "GET, OPTIONS",
        "Access-Control-Allow-Headers": allow_headers,
        "Access-Control-Max-Age": "600",
    }


@web.middleware
async def _cors_middleware(request: web.Request, handler: Any) -> web.StreamResponse:
    if request.method == "OPTIONS":
        response: web.StreamResponse = web.Response(status=204)
    else:
        response = await handler(request)
    response.headers.update(_cors_headers(request))
    return response


def _parse_channel(value: str) -> DataChannel:
    if not value:
        raise web.HTTPBadRequest(text="channel 参数不能为空")
    try:
        return DataChannel(value)
    except ValueError as exc:  # pragma: no cover - 参数校验
        raise web.HTTPBadRequest(text=f"未知的数据通道: {value}") from exc


def _parse_timeframe(value: Optional[str]) -> Optional[TimeFrame]:
    if not value:
        return None
    normalized = value.lower()
    for timeframe in TimeFrame:
        if timeframe.label.lower() == normalized or timeframe.value.lower() == normalized:
            return timeframe
    raise web.HTTPBadRequest(text=f"不支持的时间周期: {value}")


def _parse_timeframes(value: Any) -> Sequence[TimeFrame]:
    if value in (None, ""):
        return []
    if isinstance(value, str):
        items = [item.strip() for item in value.split(",") if item.strip()]
    elif isinstance(value, list):
        items = [str(item).strip() for item in value if str(item).strip()]
    else:
        raise web.HTTPBadRequest(text=f"不支持的 timeframes 类型: {type(value)}")
    timeframes = []
    for item in items:
        tf = _parse_timeframe(item)
        if tf:
            timeframes.append(tf)
    return timeframes


def _parse_hours(value: Any) -> int:
    if value in (None, ""):
        return 1
    try:
        hours = int(value)
    except (ValueError, TypeError) as exc:
        raise web.HTTPBadRequest(text=f"无效的历史时长: {value}") from exc
    return max(hours, 1)


def _parse_timestamp(value: Optional[str], *, field: str) -> Optional[pd.Timestamp]:
    if not value:
        return None
    try:
        return pd.Timestamp(value)
    except Exception as exc:
        raise web.HTTPBadRequest(text=f"无法解析 {field}: {value}") from exc


def _frame_to_payload(
    indicator: str,
    channel: DataChannel,
    frame: pd.DataFrame,
    timeframe: Optional[TimeFrame] = None,
    message_type: str = "history",
    symbol: Optional[str] = None,
) -> Dict[str, Any]:
    data = frame.reset_index()
    index_name = data.columns[0]
    if isinstance(frame.index, pd.DatetimeIndex):
        timestamps = pd.to_datetime(data[index_name], utc=True, errors="coerce")
        data[index_name] = timestamps.dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    records = data.to_dict(orient="records")
    cursor_value = records[-1][index_name] if records else None
    return {
        "type": message_type,
        "indicator": indicator,
        "channel": channel.value,
        "symbol": symbol,
        "timeframe": timeframe.label if timeframe else None,
        "records": records,
        "cursor": cursor_value,
        "cursor_field": index_name,
    }




class IndicatorAPIServer:
    """提供 REST + WebSocket 的指标数据接口。"""

    def __init__(self, service: IndicatorService) -> None:
        self.service = service
        self._clickhouse = get_clickhouse_client()
        self.app = web.Application(middlewares=[_cors_middleware])
        self.app.add_routes(
            [
                web.get("/api/indicators", self._list_indicators),
                web.get("/api/indicators/{indicator}/history", self._get_history),
                web.get("/api/indicators/{indicator}/snapshot", self._get_snapshot),
                web.get("/ws/indicators", self._websocket_handler),
                web.post("/api/indicators/snapshot", self._trigger_snapshot),
                web.post("/api/ai/prompt", self._get_prompt),
                web.get("/api/ai/decisions", self._get_llm_decisions),
            ]
        )
        self._runner: Optional[web.AppRunner] = None
        self._site: Optional[web.TCPSite] = None

    async def start(self, host: str = "0.0.0.0", port: int = 8082) -> None:
        self._runner = web.AppRunner(self.app)
        await self._runner.setup()
        self._site = web.TCPSite(self._runner, host=host, port=port)
        await self._site.start()

    async def stop(self) -> None:
        if self._site:
            await self._site.stop()
            self._site = None
        if self._runner:
            await self._runner.cleanup()
            self._runner = None

    async def _list_indicators(self, _: web.Request) -> web.Response:
        summary = {}
        for name, channels in self.service.list_indicators().items():
            summary[name] = {
                channel.value: [tf.label for tf in timeframes]
                for channel, timeframes in channels.items()
            }
        return web.json_response(summary)

    async def _get_history(self, request: web.Request) -> web.Response:
        indicator = request.match_info["indicator"]
        channel = _parse_channel(request.query.get("channel", ""))
        timeframe = _parse_timeframe(request.query.get("timeframe"))
        hours = _parse_hours(request.query.get("hours"))
        symbol = request.query.get("symbol")
        start = _parse_timestamp(request.query.get("start"), field="start")
        end = _parse_timestamp(request.query.get("end"), field="end")
        if timeframe:
            self.service.engine.ensure_timeframes(indicator, channel, timeframe)
        frame = await asyncio.to_thread(
            self.service.get_history,
            indicator,
            channel,
            hours,
            timeframe,
            symbol=symbol,
            start=start,
            end=end,
        )
        payload = _frame_to_payload(indicator, channel, frame, timeframe, symbol=symbol)
        return web.json_response(payload)

    async def _trigger_snapshot(self, request: web.Request) -> web.Response:
        payload: Dict[str, Any] = {}
        if request.can_read_body:
            with contextlib.suppress(Exception):
                payload = await request.json()
        before_value = payload.get("before")
        before_ts = _parse_timestamp(before_value, field="before") if before_value else None
        result = await self.service.trigger_snapshot(before_ts)
        return web.json_response(result)

    async def _get_snapshot(self, request: web.Request) -> web.Response:
        indicator = request.match_info["indicator"]
        channel = _parse_channel(request.query.get("channel", ""))
        symbol = request.query.get("symbol")
        timeframe = _parse_timeframe(request.query.get("timeframe"))
        if timeframe is None:
            raise web.HTTPBadRequest(text="timeframe 参数不能为空")
        start = _parse_timestamp(request.query.get("start"), field="start")
        end = _parse_timestamp(request.query.get("end"), field="end")
        frame = self.service.get_snapshot(indicator, channel, timeframe, symbol, start, end)
        payload = _frame_to_payload(
            indicator,
            channel,
            frame,
            timeframe,
            message_type="snapshot",
            symbol=symbol,
        )
        return web.json_response(payload)

    async def _get_prompt(self, request: web.Request) -> web.Response:
        payload: Dict[str, Any] = {}
        if request.can_read_body:
            with contextlib.suppress(Exception):
                payload = await request.json()
        query = request.query
        symbol = payload.get("symbol") or query.get("symbol")
        base_asset = payload.get("base_asset") or query.get("base_asset") or "BTC"
        quote_asset = payload.get("quote_asset") or query.get("quote_asset") or "USDT"
        spot_symbol = payload.get("spot_symbol") or query.get("spot_symbol")
        futures_symbol = payload.get("futures_symbol") or query.get("futures_symbol")
        options_symbol = payload.get("options_symbol") or query.get("options_symbol")
        timeframes_value = payload.get("timeframes") or query.get("timeframes")
        timeframes = _parse_timeframes(timeframes_value)
        history_hours = _parse_hours(payload.get("hours") or query.get("hours"))
        start = _parse_timestamp(payload.get("start") or query.get("start"), field="start")
        end = _parse_timestamp(payload.get("end") or query.get("end"), field="end")
        top_k_events = payload.get("top_k_events") or query.get("top_k_events") or 20
        per_type_top_k_events = payload.get("per_type_top_k_events") or query.get("per_type_top_k_events") or 3
        recent_bars = payload.get("recent_bars") or query.get("recent_bars") or 5
        try:
            top_k_events = int(top_k_events)
        except (TypeError, ValueError) as exc:
            raise web.HTTPBadRequest(text=f"无效的 top_k_events: {top_k_events}") from exc
        try:
            per_type_top_k_events = int(per_type_top_k_events)
        except (TypeError, ValueError) as exc:
            raise web.HTTPBadRequest(text=f"无效的 per_type_top_k_events: {per_type_top_k_events}") from exc
        try:
            recent_bars = int(recent_bars)
        except (TypeError, ValueError) as exc:
            raise web.HTTPBadRequest(text=f"无效的 recent_bars: {recent_bars}") from exc

        constraints_payload = payload.get("risk_constraints") or {}
        allowed_actions = constraints_payload.get("allowed_actions", ("long", "short", "flat"))
        if isinstance(allowed_actions, str):
            allowed_actions = [item.strip() for item in allowed_actions.split(",") if item.strip()]
        constraints = RiskConstraints(
            max_position_pct=float(constraints_payload.get("max_position_pct", 0.2)),
            max_leverage=float(constraints_payload.get("max_leverage", 3.0)),
            allowed_actions=allowed_actions,
            time_in_force=str(constraints_payload.get("time_in_force", "ioc")),
            notes=str(constraints_payload.get("notes", "Avoid signals when liquidity is thin.")),
        )

        request_obj = PromptRequest(
            symbol=symbol,
            base_asset=base_asset,
            quote_asset=quote_asset,
            spot_symbol=spot_symbol,
            futures_symbol=futures_symbol,
            options_symbol=options_symbol,
            timeframes=tuple(timeframes) if timeframes else PromptRequest().timeframes,
            history_hours=history_hours,
            start=start,
            end=end,
            top_k_events=top_k_events,
            per_type_top_k_events=per_type_top_k_events,
            recent_bars=recent_bars,
            risk_constraints=constraints,
        )
        builder = PromptBuilder(self.service)
        prompt = await asyncio.to_thread(builder.build_prompt, request_obj)
        return web.json_response({"prompt": prompt})

    async def _get_llm_decisions(self, request: web.Request) -> web.Response:
        strategy_type = request.query.get("strategy_type")
        if not strategy_type:
            raise web.HTTPBadRequest(text="strategy_type 参数不能为空")
        start = _parse_timestamp(request.query.get("start"), field="start")
        end = _parse_timestamp(request.query.get("end"), field="end")
        hours = _parse_hours(request.query.get("hours"))
        end_ts = ensure_utc_timestamp(end) or pd.Timestamp.now(tz="UTC")
        start_ts = ensure_utc_timestamp(start) or end_ts - pd.Timedelta(hours=hours)
        if end_ts <= start_ts:
            raise web.HTTPBadRequest(text="end 必须大于 start")
        database = CLICKHOUSE_CONFIG.get("database")
        table = f"{database}.llm_trade_decisions" if database else "llm_trade_decisions"
        query = (
            "SELECT start_time, end_time, strategy_type, model, raw_response, "
            "action, confidence "
            f"FROM {table} "
            "WHERE strategy_type = %(strategy_type)s "
            "AND end_time >= %(start_time)s "
            "AND end_time <= %(end_time)s "
            "ORDER BY end_time"
        )
        result = self._clickhouse.execute_query(
            query,
            parameters={
                "strategy_type": strategy_type,
                "start_time": start_ts.to_pydatetime(),
                "end_time": end_ts.to_pydatetime(),
            },
        )
        rows = getattr(result, "result_rows", None) or []
        columns = getattr(result, "column_names", None) or [
            "start_time",
            "end_time",
            "strategy_type",
            "model",
            "raw_response",
            "action",
            "confidence",
        ]
        records: list[dict[str, Any]] = []
        for row in rows:
            record = {}
            for col, value in zip(columns, row):
                if isinstance(value, (pd.Timestamp, datetime)):
                    ts = pd.Timestamp(value)
                    if ts.tzinfo is None:
                        ts = ts.tz_localize("UTC")
                    else:
                        ts = ts.tz_convert("UTC")
                    record[col] = ts.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
                else:
                    record[col] = value
            records.append(record)
        cursor = records[-1].get("end_time") if records else None
        return web.json_response(
            {
                "type": "history",
                "strategy_type": strategy_type,
                "cursor_field": "end_time",
                "cursor": cursor,
                "records": records,
            }
        )

    async def _websocket_handler(self, request: web.Request) -> web.WebSocketResponse:
        ws = web.WebSocketResponse(heartbeat=30.0)
        await ws.prepare(request)

        active_tasks: Dict[tuple[str, DataChannel, Optional[str], Optional[TimeFrame]], asyncio.Task[Any]] = {}
        subscriptions: Dict[
            tuple[str, DataChannel, Optional[str], Optional[TimeFrame]],
            Subscription,
        ] = {}

        async def _pump(
            key: tuple[str, DataChannel, Optional[str], Optional[TimeFrame]], queue: "asyncio.Queue[dict]"
        ) -> None:
            try:
                while True:
                    payload = await queue.get()
                    await ws.send_json({"type": "update", **payload})
            except asyncio.CancelledError:  # pragma: no cover - 连接关闭
                pass

        try:
            async for msg in ws:
                if msg.type is WSMsgType.TEXT:
                    try:
                        request_json = msg.json()
                    except ValueError as exc:
                        await ws.send_json({"type": "error", "message": str(exc)})
                        continue

                    action = request_json.get("action")
                    if action == "subscribe":
                        indicator = request_json.get("indicator")
                        channel_value = request_json.get("channel")
                        symbol = request_json.get("symbol")
                        hours = _parse_hours(request_json.get("history_hours"))
                        timeframe = _parse_timeframe(request_json.get("timeframe"))
                        if not indicator or not channel_value:
                            await ws.send_json(
                                {"type": "error", "message": "indicator/channel 参数不能为空"}
                            )
                            continue
                        channel = _parse_channel(channel_value)
                        key = (indicator, channel, symbol, timeframe)
                        if key in active_tasks:
                            await ws.send_json(
                                {
                                    "type": "error",
                                    "message": "重复订阅同一指标，请先取消订阅",
                                }
                            )
                            continue
                        if timeframe:
                            self.service.engine.ensure_timeframes(indicator, channel, timeframe)
                        frame = await asyncio.to_thread(
                            self.service.get_history,
                            indicator,
                            channel,
                            hours,
                            timeframe,
                            symbol=symbol,
                        )
                        cursor = frame.index[-1] if not frame.empty else None
                        await ws.send_json(
                            _frame_to_payload(
                                indicator,
                                channel,
                                frame,
                                timeframe,
                                message_type="history",
                                symbol=symbol,
                            )
                        )
                        subscription = await self.service.subscribe(
                            indicator,
                            channel,
                            timeframe,
                            cursor=cursor,
                            symbol=symbol,
                        )
                        task = asyncio.create_task(_pump(key, subscription.queue))
                        active_tasks[key] = task
                        subscriptions[key] = subscription
                        await ws.send_json(
                            {
                                "type": "subscribed",
                                "indicator": indicator,
                                "channel": channel.value,
                                "timeframe": timeframe.label if timeframe else None,
                                "symbol": symbol,
                            }
                        )
                    elif action == "unsubscribe":
                        indicator = request_json.get("indicator")
                        channel_value = request_json.get("channel")
                        symbol = request_json.get("symbol")
                        timeframe = _parse_timeframe(request_json.get("timeframe"))
                        if not indicator or not channel_value:
                            await ws.send_json(
                                {"type": "error", "message": "indicator/channel 参数不能为空"}
                            )
                            continue
                        channel = _parse_channel(channel_value)
                        key = (indicator, channel, symbol, timeframe)
                        await self._cancel_subscription(key, active_tasks, subscriptions)
                        await ws.send_json(
                            {
                                "type": "unsubscribed",
                                "indicator": indicator,
                                "channel": channel.value,
                                "timeframe": timeframe.label if timeframe else None,
                            }
                        )
                    else:
                        await ws.send_json(
                            {"type": "error", "message": f"未知操作: {action}"}
                        )
                elif msg.type in {WSMsgType.CLOSE, WSMsgType.ERROR}:
                    break
        finally:
            await asyncio.gather(
                *(
                    self._cancel_subscription(key, active_tasks, subscriptions)
                    for key in list(active_tasks)
                ),
                return_exceptions=True,
            )
        return ws

    async def _cancel_subscription(
        self,
        key: tuple[str, DataChannel, Optional[TimeFrame]],
        active_tasks: Dict[tuple[str, DataChannel, Optional[TimeFrame]], asyncio.Task[Any]],
        subscriptions: Dict[
            tuple[str, DataChannel, Optional[TimeFrame]],
            Subscription,
        ],
    ) -> None:
        task = active_tasks.pop(key, None)
        subscription = subscriptions.pop(key, None)
        if task:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        if subscription:
            subscription.cancel()


def create_app(service: IndicatorService) -> web.Application:
    """便捷工厂函数，兼容已有部署逻辑。"""

    server = IndicatorAPIServer(service)
    return server.app
