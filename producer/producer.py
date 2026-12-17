"""
producer.py
───────────
Part 1 – Ingestion  |  Binance WebSocket → Kafka (topic "prix")

Connects to the Binance combined trade stream for BTC, ETH, BNB and SOL,
transforms each trade event into the exact JSON schema expected by Spark
(bronze_job.py / silver_job.py), and publishes to Kafka with key = symbol.
"""

from datetime import datetime, timezone
import json
import logging
import os
import signal
import sys
import time
from typing import Any, Dict, Optional

from kafka import KafkaProducer
from kafka.errors import KafkaError
import websocket

# ─── Configuration ────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "prix")
SYMBOLS = os.getenv("SYMBOLS", "btcusdt,ethusdt,bnbusdt,solusdt")
DEFAULT_WS_URL = (
    "wss://stream.binance.com:9443/stream?streams="
    + "/".join(f"{s.strip().lower()}@trade" for s in SYMBOLS.split(",") if s.strip())
)
BINANCE_WS_URL = os.getenv("BINANCE_WS_URL", DEFAULT_WS_URL)

MIN_BACKOFF_SEC = 1
MAX_BACKOFF_SEC = 30

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%SZ",
)
logger = logging.getLogger("binance-producer")

_running = True


def _handle_signal(signum: int, _frame: Any) -> None:
    global _running
    logger.info("Received signal %s, shutting down gracefully...", signum)
    _running = False


signal.signal(signal.SIGINT, _handle_signal)
signal.signal(signal.SIGTERM, _handle_signal)


def parse_binance_trade(raw_message: str) -> Optional[Dict[str, Any]]:
    """Transform a raw Binance WebSocket trade message into the lakehouse tick schema."""
    payload = json.loads(raw_message)
    data = payload.get("data", payload)
    if data.get("e") != "trade":
        return None

    ts_ms = int(data["T"])
    event_time = (
        datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc)
        .strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3]
        + "Z"
    )

    return {
        "symbol": str(data["s"]).upper(),
        "price": float(data["p"]),
        "quantity": float(data["q"]),
        "event_time": event_time,
        "trade_id": int(data["t"]),
    }


def create_kafka_producer() -> KafkaProducer:
    """Create a KafkaProducer with acks='all' and retries=5."""
    servers = [s.strip() for s in KAFKA_BOOTSTRAP.split(",") if s.strip()]
    return KafkaProducer(
        bootstrap_servers=servers,
        acks="all",
        retries=5,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


def run_stream(producer: KafkaProducer) -> None:
    """Open a blocking WebSocketApp connection and forward trades to Kafka."""
    def on_open(_ws: websocket.WebSocketApp) -> None:
        logger.info("Connected to Binance WebSocket: %s", BINANCE_WS_URL)

    def on_message(_ws: websocket.WebSocketApp, message: str) -> None:
        if not _running:
            _ws.close()
            return
        try:
            tick = parse_binance_trade(message)
            if tick is None:
                return
            producer.send(KAFKA_TOPIC, key=tick["symbol"], value=tick)
        except (KeyError, ValueError, TypeError, json.JSONDecodeError) as exc:
            logger.error("Failed to parse trade message: %s | raw=%s", exc, message[:200])
        except KafkaError as exc:
            logger.error("Kafka send error: %s", exc)
            _ws.close()

    def on_error(_ws: websocket.WebSocketApp, error: Any) -> None:
        logger.error("WebSocket error: %s", error)

    def on_close(_ws: websocket.WebSocketApp, code: Any, msg: Any) -> None:
        logger.warning("WebSocket closed (code=%s, msg=%s)", code, msg)

    ws_app = websocket.WebSocketApp(
        BINANCE_WS_URL,
        on_open=on_open,
        on_message=on_message,
        on_error=on_error,
        on_close=on_close,
    )
    ws_app.run_forever(ping_interval=20, ping_timeout=10)


def main() -> None:
    backoff = MIN_BACKOFF_SEC
    producer: Optional[KafkaProducer] = None

    while _running:
        try:
            if producer is None:
                logger.info("Connecting to Kafka at %s (topic=%s)...", KAFKA_BOOTSTRAP, KAFKA_TOPIC)
                producer = create_kafka_producer()
                backoff = MIN_BACKOFF_SEC

            run_stream(producer)
        except Exception as exc:
            logger.error("Stream loop error: %s", exc)
            if producer is not None:
                try:
                    producer.flush(timeout=5)
                    producer.close(timeout=5)
                except Exception:
                    pass
                producer = None

        if not _running:
            break

        logger.info("Reconnecting in %ds...", backoff)
        time.sleep(backoff)
        backoff = min(backoff * 2, MAX_BACKOFF_SEC)

    if producer is not None:
        logger.info("Flushing and closing Kafka producer...")
        producer.flush(timeout=5)
        producer.close(timeout=5)
    sys.exit(0)


if __name__ == "__main__":
    main()
