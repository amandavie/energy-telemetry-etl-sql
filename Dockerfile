FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

# Install runtime dependencies first for better Docker layer caching
COPY pyproject.toml README.md ./
COPY src ./src
COPY sql ./sql

RUN pip install --upgrade pip \
    && pip install .

RUN mkdir -p /app/data

ENTRYPOINT ["energy-etl"]
CMD ["--help"]
