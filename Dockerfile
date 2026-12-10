FROM python:3.13-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY pyproject.toml requirements-runtime.txt ./
COPY src ./src
RUN pip install --no-cache-dir -c requirements-runtime.txt .
USER 10001
EXPOSE 8000
ENTRYPOINT ["python", "-m", "dcache"]
CMD ["node", "--host", "0.0.0.0"]
