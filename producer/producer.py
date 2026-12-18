"""
producer.py
───────────
Part 1 – Ingestion  |  Binance WebSocket → Kafka (topic "prix")

Connects to the Binance combined trade stream for BTC, ETH, BNB and SOL,
transforms each trade event into the JSON schema expected by Spark, and
publishes to Kafka with key = symbol.
"""

import json
import logging
import os
import signal
import sys
import threading
from datetime import datetime, timezone
from typing import Any, Dict, Optional

import websocket
from kafka import KafkaProducer
from kafka.errors import KafkaError

# ─── Configuration ────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "prix")
SYMBOLS = [
    s.strip().lower()
    for s in os.getenv("SYMBOLS", "btcusdt,ethusdt,bnbusdt,solusdt").split(",")
    if s.strip()
]
DEFAULT_WS_URL = (
    "wss://stream.binance.com:9443/stream?streams="
    + "/".join(f"{s}@trade" for s in SYMBOLS)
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

_stop_event = threading.Event()


def _handle_signal(signum: int, _frame: Any) -> None:
    logger.info("Received signal %s, shutting down gracefully...", signum)
    _stop_event.set()


signal.signal(signal.SIGINT, _handle_signal)
signal.signal(signal.SIGTERM, _handle_signal)


def parse_binance_trade(raw_message: str) -> Optional[Dict[str, Any]]:
    """Transform a raw Binance WebSocket trade message into the lakehouse tick schema."""
    payload = json.loads(raw_message)
    data = payload.get("data", payload)
    if not isinstance(data, dict) or data.get("e") != "trade":
        return None

    ts_ms = int(data.get("T") or data["E"])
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
        linger_ms=50,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, separators=(",", ":")).encode("utf-8"),
    )


def _on_send_error(exc: BaseException) -> None:
    logger.error("Async Kafka delivery failed: %s", exc)


def run_stream(producer: KafkaProducer) -> bool:
    """Open a blocking WebSocketApp connection and forward trades to Kafka."""
    connected = False
    msg_count = 0

    def on_open(_ws: websocket.WebSocketApp) -> None:
        nonlocal connected
        connected = True
        logger.info("Connected to Binance WebSocket: %s", BINANCE_WS_URL)

    def on_message(ws: websocket.WebSocketApp, message: str) -> None:
        nonlocal msg_count
        if _stop_event.is_set():
            ws.close()
            return
        try:
            tick = parse_binance_trade(message)
            if tick is None:
                return
            future = producer.send(KAFKA_TOPIC, key=tick["symbol"], value=tick)
            future.add_errback(_on_send_error)
            msg_count += 1
            if msg_count % 100 == 0:
                logger.info("Produced %d ticks so far.", msg_count)
        except (KeyError, ValueError, TypeError, json.JSONDecodeError) as exc:
            logger.error("Failed to parse trade message: %s | raw=%s", exc, message[:200])
        except KafkaError as exc:
            logger.error("Kafka send error: %s", exc)
            ws.close()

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
    return connected


def main() -> None:
    if not SYMBOLS:
        logger.critical("SYMBOLS env var must contain at least one symbol.")
        sys.exit(1)

    backoff = MIN_BACKOFF_SEC
    producer: Optional[KafkaProducer] = None

    while not _stop_event.is_set():
        try:
            if producer is None:
                logger.info("Connecting to Kafka at %s (topic=%s)...", KAFKA_BOOTSTRAP, KAFKA_TOPIC)
                producer = create_kafka_producer()

            if run_stream(producer):
                backoff = MIN_BACKOFF_SEC
        except Exception as exc:
            logger.error("Stream loop error: %s", exc)
            if producer is not None:
                try:
                    producer.flush(timeout=5)
                    producer.close(timeout=5)
                except Exception:
                    pass
                producer = None

        if _stop_event.is_set():
            break

        logger.info("Reconnecting in %ds...", backoff)
        if _stop_event.wait(timeout=backoff):
            break
        backoff = min(backoff * 2, MAX_BACKOFF_SEC)

    if producer is not None:
        logger.info("Flushing and closing Kafka producer...")
        producer.flush(timeout=5)
        producer.close(timeout=5)


if __name__ == "__main__":
    main()
