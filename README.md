# Chain Monitor

AI 请求链路监控系统，追踪 Cursor → litellm2api → Antigravity-Manager → LLM 的完整请求生命周期。

## 功能

- 全链路 Trace 追踪（通过 `X-Trace-Id` 关联）
- 实时 WebSocket 事件推送
- Web UI 控制台（Dashboard / Trace 列表 / 详情时间线）
- SQLite 持久化存储 + 自动清理
- API Key 认证、批量限制、连接数限制

## 快速部署（Docker）

```bash
# 拉取镜像
docker pull ghcr.io/sortbyiky/chain-monitor:latest

# 使用 docker-compose 启动
curl -O https://raw.githubusercontent.com/sortbyiky/chain-monitor/main/docker-compose.yml
docker compose up -d
```

访问 `http://<your-host>:18888` 打开 Web UI。

## 环境变量

| 变量 | 默认值 | 说明 |
|------|--------|------|
| `CHAIN_MONITOR_API_KEY` | 空（不启用认证） | 写入接口的认证密钥 |
| `CHAIN_MONITOR_PORT` | `18888` | 服务端口 |
| `CHAIN_MONITOR_CLEANUP_DAYS` | `7` | 自动清理 N 天前的数据 |
| `CHAIN_MONITOR_MAX_BATCH` | `500` | 单次批量写入上限 |
| `CHAIN_MONITOR_MAX_WS` | `20` | WebSocket 最大连接数 |
| `CHAIN_MONITOR_CORS_ORIGINS` | `*` | CORS 允许的源 |
| `CHAIN_MONITOR_DEV` | `false` | 开发模式（启用 Swagger） |

## 本地开发

```bash
pip install -r requirements.txt
CHAIN_MONITOR_DEV=true python run.py
```
