FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

RUN mkdir -p /app/data

EXPOSE 18888

ENV CHAIN_MONITOR_HOST=0.0.0.0 \
    CHAIN_MONITOR_PORT=18888 \
    CHAIN_MONITOR_DEV=false \
    CHAIN_MONITOR_LOG_LEVEL=info

CMD ["python", "run.py"]
