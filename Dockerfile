FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PYTHONPATH=/app \
    TZ=UTC

WORKDIR /app

# 先装依赖，利用层缓存
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

# 应用代码（验收 API + 样例端）
COPY app /app/app
COPY sample /app/sample

# 默认启动验收 API；Compose 中样例服务会覆盖 command
EXPOSE 8000/tcp 32001/udp 32002/udp 8081/tcp

# 用 python -m 启动，保证 /app 在 sys.path 上（样例服务同样使用 python -m）
CMD ["python", "-m", "uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
