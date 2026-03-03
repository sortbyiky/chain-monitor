"""
Chain Monitor - 独立全链路监控服务
接收 litellm2api 和 Antigravity-Manager 转发的链路事件，存储并通过 WebSocket 实时推送到 Web UI
"""
import asyncio
import logging
import os
import time
from contextlib import asynccontextmanager
from typing import Optional

from fastapi import Depends, FastAPI, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, HTMLResponse
from fastapi.staticfiles import StaticFiles

from .database import (
    cleanup_old_events,
    close_db,
    get_stats,
    get_trace_detail,
    get_traces,
    init_db,
    insert_event,
    insert_events_batch,
)
from .models import (
    StatsResponse,
    TraceDetail,
    TraceEvent,
    TraceEventBatch,
    TraceListResponse,
)
from .ws_manager import manager

logger = logging.getLogger("chain_monitor")

# ==================== 配置 ====================

API_KEY = os.environ.get("CHAIN_MONITOR_API_KEY", "")
IS_DEV = os.environ.get("CHAIN_MONITOR_DEV", "").lower() in ("true", "1")
AUTO_CLEANUP_DAYS = int(os.environ.get("CHAIN_MONITOR_CLEANUP_DAYS", "7"))
MAX_BATCH_SIZE = int(os.environ.get("CHAIN_MONITOR_MAX_BATCH", "500"))
MAX_WS_CONNECTIONS = int(os.environ.get("CHAIN_MONITOR_MAX_WS", "20"))

STATIC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "static")


# ==================== 定时清理任务 ====================

async def _auto_cleanup_loop():
    """每 6 小时自动清理过期数据"""
    while True:
        await asyncio.sleep(6 * 3600)
        try:
            deleted = await cleanup_old_events(AUTO_CLEANUP_DAYS)
            if deleted > 0:
                logger.info(f"Auto cleanup: deleted {deleted} events older than {AUTO_CLEANUP_DAYS} days")
        except Exception as e:
            logger.warning(f"Auto cleanup failed: {e}")


# ==================== 生命周期 ====================

@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_db()
    cleanup_task = asyncio.create_task(_auto_cleanup_loop())
    yield
    cleanup_task.cancel()
    await close_db()


# ==================== App 创建 ====================

app = FastAPI(
    title="Chain Monitor",
    description="AI 代理全链路监控系统 - Cursor → litellm2api → Antigravity-Manager → LLM",
    version="1.0.0",
    lifespan=lifespan,
    docs_url="/docs" if IS_DEV else None,
    redoc_url="/redoc" if IS_DEV else None,
    openapi_url="/openapi.json" if IS_DEV else None,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=os.environ.get("CHAIN_MONITOR_CORS_ORIGINS", "*").split(","),
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# ==================== 认证 ====================

async def verify_api_key(request: Request):
    """写入接口的 API Key 校验（未配置 API_KEY 时跳过）"""
    if not API_KEY:
        return
    key = request.headers.get("X-API-Key") or request.query_params.get("api_key")
    if key != API_KEY:
        raise HTTPException(status_code=401, detail="Invalid or missing API key")


# ==================== 写入接口（需要认证） ====================

@app.post("/api/events", summary="接收单条链路事件", dependencies=[Depends(verify_api_key)])
async def receive_event(event: TraceEvent):
    event_dict = event.model_dump()
    await insert_event(event_dict)
    await manager.broadcast({"type": "new_event", "event": event_dict})
    return {"status": "ok", "trace_id": event.trace_id}


@app.post("/api/events/batch", summary="批量接收链路事件", dependencies=[Depends(verify_api_key)])
async def receive_events_batch(batch: TraceEventBatch):
    if len(batch.events) > MAX_BATCH_SIZE:
        raise HTTPException(
            status_code=400,
            detail=f"Batch too large: {len(batch.events)} events, max {MAX_BATCH_SIZE}",
        )
    events = [e.model_dump() for e in batch.events]
    count = await insert_events_batch(events)
    for event_dict in events:
        await manager.broadcast({"type": "new_event", "event": event_dict})
    return {"status": "ok", "count": count}


@app.post("/api/cleanup", summary="清理旧数据", dependencies=[Depends(verify_api_key)])
async def cleanup(days: int = Query(7, ge=1)):
    deleted = await cleanup_old_events(days)
    return {"status": "ok", "deleted": deleted}


# ==================== 查询接口（无需认证） ====================

@app.get("/api/traces", summary="分页查询链路追踪列表", response_model=TraceListResponse)
async def list_traces(
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=200),
    search: Optional[str] = Query(None, description="模糊搜索 trace_id 或 model"),
    model: Optional[str] = Query(None),
    trace_id: Optional[str] = Query(None),
    has_error: Optional[bool] = Query(None),
    start_time: Optional[float] = Query(None),
    end_time: Optional[float] = Query(None),
):
    total, traces = await get_traces(
        page=page, page_size=page_size, search=search, model=model,
        trace_id=trace_id, has_error=has_error,
        start_time=start_time, end_time=end_time,
    )
    return TraceListResponse(total=total, page=page, page_size=page_size, traces=traces)


@app.get("/api/traces/{trace_id}", summary="获取单条链路详情", response_model=TraceDetail)
async def get_trace(trace_id: str):
    detail = await get_trace_detail(trace_id)
    if not detail:
        raise HTTPException(status_code=404, detail="Trace not found")
    return detail


@app.get("/api/stats", summary="获取统计信息", response_model=StatsResponse)
async def stats():
    return await get_stats()


@app.get("/api/ws/info", summary="WebSocket 连接信息")
async def ws_info():
    return {"active_connections": manager.active_count, "max_connections": MAX_WS_CONNECTIONS}


# ==================== WebSocket ====================

@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    if manager.active_count >= MAX_WS_CONNECTIONS:
        await ws.close(code=1013, reason="Max connections reached")
        return
    await manager.connect(ws)
    try:
        while True:
            data = await ws.receive_text()
            if data == "ping":
                await ws.send_text('{"type":"pong"}')
    except WebSocketDisconnect:
        await manager.disconnect(ws)
    except Exception:
        await manager.disconnect(ws)


# ==================== 前端页面 ====================

@app.get("/", response_class=HTMLResponse)
async def index():
    index_path = os.path.join(STATIC_DIR, "index.html")
    if os.path.exists(index_path):
        return FileResponse(index_path)
    return HTMLResponse("<h1>Chain Monitor</h1><p>前端文件未找到，请检查 static/index.html</p>")


if os.path.exists(STATIC_DIR):
    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")
