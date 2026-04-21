FROM python:3.12-slim AS base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

# Install deps first for better layer caching.
COPY pyproject.toml ./
RUN pip install --upgrade pip && \
    pip install \
      "fastapi==0.115.0" \
      "uvicorn[standard]==0.30.6" \
      "pydantic==2.9.2" \
      "pydantic-settings==2.5.2" \
      "redis==5.0.8" \
      "SQLAlchemy[asyncio]==2.0.35" \
      "asyncpg==0.29.0" \
      "tenacity==9.0.0" \
      "prometheus-client==0.20.0" \
      "orjson==3.10.7"

COPY app ./app

# Default command; compose overrides it per service.
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
