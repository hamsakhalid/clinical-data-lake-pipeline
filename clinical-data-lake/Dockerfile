# ============================================================
# Dockerfile — Clinical Data Lake Pipeline
# Multi-stage build: lean production image
# ============================================================

# ── Stage 1: Builder ──────────────────────────
FROM python:3.10-slim AS builder

WORKDIR /build

# Install build dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    gcc \
    libpq-dev \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Copy and install Python dependencies
COPY requirements.txt .
RUN pip install --upgrade pip \
 && pip install --no-cache-dir --prefix=/install -r requirements.txt


# ── Stage 2: Production Image ─────────────────
FROM python:3.10-slim AS production

LABEL maintainer="Senior Data Engineer"
LABEL project="clinical-data-lake"
LABEL version="1.0.0"

# Runtime system dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    libpq5 \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Java for PySpark
RUN apt-get update && apt-get install -y --no-install-recommends default-jdk-headless \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java
ENV PATH="${JAVA_HOME}/bin:${PATH}"

# Copy installed packages from builder
COPY --from=builder /install /usr/local

# Create non-root user
RUN useradd --create-home --shell /bin/bash dataeng
USER dataeng
WORKDIR /app

# Copy application source
COPY --chown=dataeng:dataeng ingestion/       ./ingestion/
COPY --chown=dataeng:dataeng transformation/  ./transformation/
COPY --chown=dataeng:dataeng warehouse/       ./warehouse/
COPY --chown=dataeng:dataeng orchestration/   ./orchestration/
COPY --chown=dataeng:dataeng sql/             ./sql/
COPY --chown=dataeng:dataeng config/          ./config/
COPY --chown=dataeng:dataeng tests/           ./tests/

# Create log directory
RUN mkdir -p /app/logs

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD python -c "import snowflake.connector; import pyspark; print('OK')" || exit 1

# Default command
CMD ["python", "-m", "pytest", "tests/", "-v"]
