# ── Build stage ───────────────────────────────────────────────────────────────
FROM python:3.10-slim AS builder

WORKDIR /app

# Install dependencies into a local prefix so we can copy them cleanly
COPY requirements.txt .
RUN pip install --no-cache-dir --prefix=/install -r requirements.txt

# ── Runtime stage ─────────────────────────────────────────────────────────────
FROM python:3.10-slim

WORKDIR /app

# Copy installed packages from builder
COPY --from=builder /install /usr/local

# Copy producer source
COPY producer.py .

# Environment variables (overridden by docker-compose)
ENV KAFKA_BOOTSTRAP=localhost:9092
ENV KAFKA_TOPIC=prix
ENV SYMBOLS=btcusdt,ethusdt,bnbusdt,solusdt

CMD ["python", "producer.py"]
