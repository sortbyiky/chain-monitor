"""
链路监控系统的数据模型定义
"""
import time
from enum import Enum
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, Field


class TraceSource(str, Enum):
    """日志来源"""
    LITELLM = "litellm2api"
    ANTIGRAVITY = "antigravity-manager"


class TracePhase(str, Enum):
    """请求阶段"""
    REQUEST_RECEIVED = "request_received"
    REQUEST_FORWARDED = "request_forwarded"
    AM_REQUEST_RECEIVED = "am_request_received"
    AM_UPSTREAM_SENT = "am_upstream_sent"
    AM_UPSTREAM_RESPONSE = "am_upstream_response"
    AM_RESPONSE_SENT = "am_response_sent"
    RESPONSE_RECEIVED = "response_received"
    STREAM_CHUNK = "stream_chunk"
    RESPONSE_COMPLETED = "response_completed"
    ERROR = "error"


class TraceEvent(BaseModel):
    """单条链路追踪事件"""
    trace_id: str = Field(..., description="链路唯一标识")
    source: TraceSource = Field(..., description="事件来源系统")
    phase: TracePhase = Field(..., description="事件阶段")
    timestamp: float = Field(default_factory=time.time, description="事件时间戳（秒）")
    model: Optional[str] = Field(None, description="请求的模型名称")
    method: Optional[str] = Field(None, description="HTTP 方法")
    url: Optional[str] = Field(None, description="请求 URL")
    status_code: Optional[int] = Field(None, description="HTTP 状态码")
    duration_ms: Optional[float] = Field(None, description="耗时（毫秒）")
    request_body: Optional[str] = Field(None, description="请求体（截断后）")
    response_body: Optional[str] = Field(None, description="响应体（截断后）")
    headers: Optional[Dict[str, str]] = Field(None, description="关键请求头")
    input_tokens: Optional[int] = Field(None, description="输入 token 数")
    output_tokens: Optional[int] = Field(None, description="输出 token 数")
    error: Optional[str] = Field(None, description="错误信息")
    extra: Optional[Dict[str, Any]] = Field(None, description="额外元数据")


class TraceEventBatch(BaseModel):
    """批量提交事件"""
    events: List[TraceEvent]


class TraceDetail(BaseModel):
    """单次完整链路追踪详情"""
    trace_id: str
    model: Optional[str] = None
    total_duration_ms: Optional[float] = None
    input_tokens: Optional[int] = None
    output_tokens: Optional[int] = None
    status: str = "unknown"
    start_time: Optional[float] = None
    end_time: Optional[float] = None
    events: List[TraceEvent] = []


class TraceListItem(BaseModel):
    """追踪列表项"""
    trace_id: str
    model: Optional[str] = None
    total_duration_ms: Optional[float] = None
    status: str = "unknown"
    start_time: Optional[float] = None
    event_count: int = 0
    has_error: bool = False


class TraceListResponse(BaseModel):
    """追踪列表响应"""
    total: int
    page: int
    page_size: int
    traces: List[TraceListItem]


class StatsResponse(BaseModel):
    """统计信息"""
    total_traces: int = 0
    total_events: int = 0
    error_count: int = 0
    avg_duration_ms: Optional[float] = None
    models: Dict[str, int] = {}
    recent_traces_per_hour: int = 0
