"""
SQLite 异步数据库管理 - 使用连接池，避免每次请求创建/关闭连接
"""
import json
import os
import time
from typing import Any, Dict, List, Optional, Tuple

import aiosqlite

DB_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data")
DB_PATH = os.path.join(DB_DIR, "chain_monitor.db")

MAX_BODY_SIZE = 100_000

_db: Optional[aiosqlite.Connection] = None


async def get_db() -> aiosqlite.Connection:
    global _db
    if _db is None:
        os.makedirs(DB_DIR, exist_ok=True)
        _db = await aiosqlite.connect(DB_PATH)
        _db.row_factory = aiosqlite.Row
        await _db.execute("PRAGMA journal_mode=WAL")
        await _db.execute("PRAGMA synchronous=NORMAL")
        await _db.execute("PRAGMA busy_timeout=5000")
    return _db


async def close_db():
    global _db
    if _db is not None:
        await _db.close()
        _db = None


async def init_db():
    db = await get_db()
    await db.executescript("""
        CREATE TABLE IF NOT EXISTS trace_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            trace_id TEXT NOT NULL,
            source TEXT NOT NULL,
            phase TEXT NOT NULL,
            timestamp REAL NOT NULL,
            model TEXT,
            method TEXT,
            url TEXT,
            status_code INTEGER,
            duration_ms REAL,
            request_body TEXT,
            response_body TEXT,
            headers TEXT,
            input_tokens INTEGER,
            output_tokens INTEGER,
            error TEXT,
            extra TEXT,
            created_at REAL DEFAULT (strftime('%s', 'now'))
        );

        CREATE INDEX IF NOT EXISTS idx_trace_events_trace_id ON trace_events(trace_id);
        CREATE INDEX IF NOT EXISTS idx_trace_events_timestamp ON trace_events(timestamp DESC);
        CREATE INDEX IF NOT EXISTS idx_trace_events_source ON trace_events(source);
        CREATE INDEX IF NOT EXISTS idx_trace_events_phase ON trace_events(phase);
        CREATE INDEX IF NOT EXISTS idx_trace_events_model ON trace_events(model);
    """)
    await db.commit()


def _truncate(value: Optional[str], max_len: int = MAX_BODY_SIZE) -> Optional[str]:
    if value and len(value) > max_len:
        return value[:max_len] + f"...[truncated, total {len(value)} chars]"
    return value


def _prepare_event_row(event: Dict[str, Any]) -> tuple:
    event["request_body"] = _truncate(event.get("request_body"))
    event["response_body"] = _truncate(event.get("response_body"))
    headers_json = json.dumps(event.get("headers")) if event.get("headers") else None
    extra_json = json.dumps(event.get("extra"), ensure_ascii=False, default=str) if event.get("extra") else None
    return (
        event["trace_id"], event["source"], event["phase"], event["timestamp"],
        event.get("model"), event.get("method"), event.get("url"),
        event.get("status_code"), event.get("duration_ms"),
        event.get("request_body"), event.get("response_body"),
        headers_json, event.get("input_tokens"), event.get("output_tokens"),
        event.get("error"), extra_json,
    )


_INSERT_SQL = """INSERT INTO trace_events
    (trace_id, source, phase, timestamp, model, method, url, status_code,
     duration_ms, request_body, response_body, headers, input_tokens,
     output_tokens, error, extra)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"""


async def insert_event(event: Dict[str, Any]) -> int:
    db = await get_db()
    cursor = await db.execute(_INSERT_SQL, _prepare_event_row(event))
    await db.commit()
    return cursor.lastrowid or 0


async def insert_events_batch(events: List[Dict[str, Any]]) -> int:
    db = await get_db()
    rows = [_prepare_event_row(e) for e in events]
    await db.executemany(_INSERT_SQL, rows)
    await db.commit()
    return len(rows)


def _row_to_dict(row: aiosqlite.Row) -> Dict[str, Any]:
    d = dict(row)
    for key in ("headers", "extra"):
        if d.get(key):
            try:
                d[key] = json.loads(d[key])
            except (json.JSONDecodeError, TypeError):
                pass
    return d


async def get_traces(
    page: int = 1,
    page_size: int = 50,
    search: Optional[str] = None,
    model: Optional[str] = None,
    trace_id: Optional[str] = None,
    has_error: Optional[bool] = None,
    start_time: Optional[float] = None,
    end_time: Optional[float] = None,
) -> Tuple[int, List[Dict[str, Any]]]:
    """分页获取链路追踪列表，按 trace_id 分组"""
    db = await get_db()

    where_clauses = []
    params: list = []

    if search:
        where_clauses.append("(trace_id LIKE ? OR model LIKE ?)")
        params.extend([f"%{search}%", f"%{search}%"])
    if trace_id:
        where_clauses.append("trace_id LIKE ?")
        params.append(f"%{trace_id}%")
    if model:
        where_clauses.append("model LIKE ?")
        params.append(f"%{model}%")
    if start_time:
        where_clauses.append("timestamp >= ?")
        params.append(start_time)
    if end_time:
        where_clauses.append("timestamp <= ?")
        params.append(end_time)

    where_sql = f"WHERE {' AND '.join(where_clauses)}" if where_clauses else ""

    # HAVING 子句：过滤含错误的链路
    having_sql = ""
    if has_error is True:
        having_sql = "HAVING MAX(CASE WHEN phase = 'error' THEN 1 ELSE 0 END) = 1 OR MAX(CASE WHEN error IS NOT NULL THEN 1 ELSE 0 END) = 1"
    elif has_error is False:
        having_sql = "HAVING MAX(CASE WHEN phase = 'error' THEN 1 ELSE 0 END) = 0 AND MAX(CASE WHEN error IS NOT NULL THEN 1 ELSE 0 END) = 0"

    # count 查询需要套子查询来正确处理 HAVING
    count_sql = f"""
        SELECT COUNT(*) as cnt FROM (
            SELECT trace_id
            FROM trace_events {where_sql}
            GROUP BY trace_id
            {having_sql}
        )
    """
    cursor = await db.execute(count_sql, params)
    row = await cursor.fetchone()
    total = row["cnt"] if row else 0

    query_sql = f"""
        SELECT
            trace_id,
            MIN(timestamp) as start_time,
            MAX(timestamp) as end_time,
            ROUND((MAX(timestamp) - MIN(timestamp)) * 1000, 2) as total_duration_ms,
            COUNT(*) as event_count,
            MAX(CASE WHEN model IS NOT NULL THEN model ELSE NULL END) as model,
            MAX(CASE WHEN phase = 'error' THEN 1 ELSE 0 END) as has_error,
            MAX(CASE WHEN error IS NOT NULL THEN 1 ELSE 0 END) as has_error_msg
        FROM trace_events {where_sql}
        GROUP BY trace_id
        {having_sql}
        ORDER BY start_time DESC
        LIMIT ? OFFSET ?
    """
    # 用副本拼接分页参数，避免污染原 params
    query_params = params + [page_size, (page - 1) * page_size]
    cursor = await db.execute(query_sql, query_params)
    rows = await cursor.fetchall()

    traces = []
    for r in rows:
        d = dict(r)
        d["has_error"] = bool(d.get("has_error") or d.get("has_error_msg"))
        d["status"] = "error" if d["has_error"] else "success"
        traces.append(d)

    return total, traces


async def get_trace_detail(trace_id: str) -> Optional[Dict[str, Any]]:
    """获取单条链路的完整事件列表"""
    db = await get_db()
    cursor = await db.execute(
        "SELECT * FROM trace_events WHERE trace_id = ? ORDER BY timestamp ASC",
        (trace_id,),
    )
    rows = await cursor.fetchall()
    if not rows:
        return None

    events = [_row_to_dict(r) for r in rows]
    first = events[0]
    last = events[-1]

    model = None
    input_tokens = None
    output_tokens = None
    has_error = False
    for e in events:
        if e.get("model"):
            model = e["model"]
        if e.get("input_tokens"):
            input_tokens = e["input_tokens"]
        if e.get("output_tokens"):
            output_tokens = e["output_tokens"]
        if e.get("error") or e.get("phase") == "error":
            has_error = True

    return {
        "trace_id": trace_id,
        "model": model,
        "total_duration_ms": round((last["timestamp"] - first["timestamp"]) * 1000, 2),
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
        "status": "error" if has_error else "success",
        "start_time": first["timestamp"],
        "end_time": last["timestamp"],
        "events": events,
    }


async def get_stats() -> Dict[str, Any]:
    """获取统计信息"""
    db = await get_db()
    now = time.time()
    one_hour_ago = now - 3600

    # 合并成更少的查询
    cursor = await db.execute("""
        SELECT
            COUNT(DISTINCT trace_id) as total_traces,
            COUNT(*) as total_events
        FROM trace_events
    """)
    row = await cursor.fetchone()
    total_traces = row["total_traces"] if row else 0
    total_events = row["total_events"] if row else 0

    cursor = await db.execute(
        "SELECT COUNT(DISTINCT trace_id) as cnt FROM trace_events WHERE error IS NOT NULL OR phase = 'error'"
    )
    row = await cursor.fetchone()
    error_count = row["cnt"] if row else 0

    cursor = await db.execute("""
        SELECT AVG(dur) as avg_dur FROM (
            SELECT (MAX(timestamp) - MIN(timestamp)) * 1000 as dur
            FROM trace_events GROUP BY trace_id
        )
    """)
    row = await cursor.fetchone()
    avg_duration = round(row["avg_dur"], 2) if row and row["avg_dur"] else None

    cursor = await db.execute("""
        SELECT model, COUNT(DISTINCT trace_id) as cnt
        FROM trace_events WHERE model IS NOT NULL
        GROUP BY model ORDER BY cnt DESC LIMIT 20
    """)
    rows = await cursor.fetchall()
    models = {r["model"]: r["cnt"] for r in rows}

    cursor = await db.execute(
        "SELECT COUNT(DISTINCT trace_id) as cnt FROM trace_events WHERE timestamp >= ?",
        (one_hour_ago,),
    )
    row = await cursor.fetchone()
    recent = row["cnt"] if row else 0

    return {
        "total_traces": total_traces,
        "total_events": total_events,
        "error_count": error_count,
        "avg_duration_ms": avg_duration,
        "models": models,
        "recent_traces_per_hour": recent,
    }


async def cleanup_old_events(days: int = 7) -> int:
    cutoff = time.time() - (days * 86400)
    db = await get_db()
    cursor = await db.execute("DELETE FROM trace_events WHERE timestamp < ?", (cutoff,))
    await db.commit()
    return cursor.rowcount
