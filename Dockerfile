FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src

WORKDIR /app
COPY pyproject.toml README.md /app/
RUN pip install --no-cache-dir -e .
COPY . /app

CMD ["python", "-m", "uvicorn", "resilient_agents.worker.app:app", "--host", "0.0.0.0", "--port", "8001"]
