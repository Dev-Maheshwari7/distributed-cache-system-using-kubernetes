FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app
COPY requirements.txt ./
RUN python -m pip install --no-cache-dir -r requirements.txt
COPY controller.py discovery.py hash_ring.py migration.py router.py pairs.py ./

USER 10001
EXPOSE 8000
CMD ["python", "-m", "uvicorn", "router:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]
