#!/usr/bin/env python3
"""Chain Monitor 启动入口"""
import os
import uvicorn

if __name__ == "__main__":
    is_dev = os.environ.get("CHAIN_MONITOR_DEV", "").lower() in ("true", "1")
    uvicorn.run(
        "app.main:app",
        host=os.environ.get("CHAIN_MONITOR_HOST", "0.0.0.0"),
        port=int(os.environ.get("CHAIN_MONITOR_PORT", "18888")),
        reload=is_dev,
        workers=1 if is_dev else int(os.environ.get("CHAIN_MONITOR_WORKERS", "1")),
        log_level=os.environ.get("CHAIN_MONITOR_LOG_LEVEL", "info"),
    )
