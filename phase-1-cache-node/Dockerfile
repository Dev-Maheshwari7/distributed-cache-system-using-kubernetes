FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UVICORN_PORT=8000

WORKDIR /app
COPY requirements.txt ./
RUN python -m pip install --no-cache-dir -r requirements.txt
COPY lru_cache.py node.py replication.py transfers.py wait_for_drain.py ./

USER 10001
EXPOSE 8000
CMD ["python", "-m", "uvicorn", "node:create_app", "--factory", "--host", "0.0.0.0", "--workers", "1"]
