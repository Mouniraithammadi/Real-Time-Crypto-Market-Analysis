"""
producer.py
───────────
Part 1 – Ingestion  |  Binance WebSocket → Kafka (topic "prix")

Connects to the Binance combined trade stream for BTC, ETH, BNB and SOL,
transforms each trade event into the exact JSON schema expected by Spark
(bronze_job.py / silver_job.py), and publishes to Kafka with key = symbol.
"""

from datetime import datetime, timezone
producer.py — Binance WebSocket → Kafka producer (Part 1 – Ingestion)

Streams live trades for BTC, ETH, BNB and SOL from Binance and publishes
each tick as a JSON message to the Kafka topic "prix".

Configuration (environment variables):
  KAFKA_BOOTSTRAP  default: localhost:9092
  KAFKA_TOPIC      default: prix
  SYMBOLS          default: btcusdt,ethusdt,bnbusdt,solusdt
"""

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
    "wss://stream.binance.us:9443/stream?streams="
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
import threading
from datetime import datetime, timezone
from typing import Any

import websocket
from confluent_kafka import Producer
from dotenv import load_dotenv

# ─────────────────────────────────────────────────────────────────────────────
# Logging
# ─────────────────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
logger = logging.getLogger("binance-producer")

# ─────────────────────────────────────────────────────────────────────────────
# Graceful shutdown event (interrupts reconnect sleeps immediately)
# ─────────────────────────────────────────────────────────────────────────────
stop_event = threading.Event()


def _handle_shutdown(signum: int, frame: Any) -> None:
    logger.info("Signal %s received — shutting down gracefully.", signum)
    stop_event.set()


signal.signal(signal.SIGTERM, _handle_shutdown)
signal.signal(signal.SIGINT, _handle_shutdown)


# ─────────────────────────────────────────────────────────────────────────────
# 1. Configuration
# ─────────────────────────────────────────────────────────────────────────────
def load_config() -> tuple[str, str, list[str]]:
    """Read settings from environment (falls back to .env file if present)."""
    load_dotenv(override=False)  # never override shell exports

    bootstrap = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092").strip()
    topic     = os.getenv("KAFKA_TOPIC",     "prix").strip()
    raw       = os.getenv("SYMBOLS",         "btcusdt,ethusdt,bnbusdt,solusdt")
    symbols   = [s.strip().lower() for s in raw.split(",") if s.strip()]

    if not symbols:
        raise ValueError("SYMBOLS env var must contain at least one symbol.")

    logger.info("Kafka bootstrap : %s", bootstrap)
    logger.info("Kafka topic     : %s", topic)
    logger.info("Symbols         : %s", symbols)
    return bootstrap, topic, symbols


# ─────────────────────────────────────────────────────────────────────────────
# 2. Build the Binance combined stream URL
# ─────────────────────────────────────────────────────────────────────────────
def build_stream_url(symbols: list[str]) -> str:
    """
    Binance combined stream URL for @trade events.
    Example: wss://stream.binance.com:9443/stream?streams=btcusdt@trade/ethusdt@trade
    """
    streams = "/".join(f"{s}@trade" for s in symbols)
    return f"wss://stream.binance.com:9443/stream?streams={streams}"


# ─────────────────────────────────────────────────────────────────────────────
# 3. Kafka producer factory
# ─────────────────────────────────────────────────────────────────────────────
def make_producer(bootstrap: str) -> Producer:
    """Create and return a confluent-kafka Producer."""
    conf = {
        "bootstrap.servers": bootstrap,
        "acks": "all",                   # strongest durability guarantee
        "retries": 5,
        "retry.backoff.ms": 500,
        "linger.ms": 50,                 # small batching window (ms)
        "compression.type": "lz4",
    }
    return Producer(conf)


def _delivery_report(err: Any, msg: Any) -> None:
    """Callback fired by confluent-kafka for every delivered message."""
    if err is not None:
        logger.error("Delivery failed | topic=%s key=%s err=%s",
                     msg.topic(), msg.key(), err)


# ─────────────────────────────────────────────────────────────────────────────
# 5. Parse a Binance @trade event into the tick schema
# ─────────────────────────────────────────────────────────────────────────────
def parse_tick(data: dict) -> dict | None:
    """
    Binance @trade event fields:
      e  event type ("trade")
      E  event time (ms epoch)
      s  symbol (e.g., "BTCUSDT")
      t  trade ID
      p  price (string)
      q  quantity (string)
      T  trade time (ms epoch)

    Returns the canonical tick dict or None if the message cannot be parsed.
    """
    try:
        trade_ms = int(data.get("T") or data["E"])
        event_time = (
            datetime.fromtimestamp(trade_ms / 1000, tz=timezone.utc)
            .isoformat(timespec="milliseconds")
            .replace("+00:00", "Z")
        )

        return {
            "symbol":     data["s"].upper(),          # e.g. "BTCUSDT"
            "price":      float(data["p"]),
            "quantity":   float(data["q"]),
            "event_time": event_time,                  # e.g. "2026-11-25T10:15:03.412Z"
            "trade_id":   int(data["t"]),
        }
    except (KeyError, TypeError, ValueError) as exc:
        logger.warning("Could not parse tick: %s — raw=%s", exc, data)
        return None


# ─────────────────────────────────────────────────────────────────────────────
# 4 + 6. WebSocket callbacks (connect, message, error, close)
# ─────────────────────────────────────────────────────────────────────────────
class BinanceStreamHandler:
    """
    Wraps the websocket-client callbacks.
    One instance is re-used across reconnect attempts.
    """

    def __init__(self, producer: Producer, topic: str) -> None:
        self.producer = producer
        self.topic    = topic
        self._msg_count = 0
        self.connected_once = False

    # ── 4. on_open ────────────────────────────────────────────────────────────
    def on_open(self, ws: websocket.WebSocketApp) -> None:
        self.connected_once = True
        logger.info("WebSocket connected.")

    # ── 4+5+6. on_message ────────────────────────────────────────────────────
    def on_message(self, ws: websocket.WebSocketApp, raw: str) -> None:
        if stop_event.is_set():
            ws.close()
            return

        try:
            envelope = json.loads(raw)
        except json.JSONDecodeError as exc:
            logger.warning("JSON decode error: %s", exc)
            return

        # Combined streams wrap each event in {"stream":..., "data":{...}}
        trade_data = envelope.get("data", envelope)

        # Ignore non-trade events (e.g., subscription confirmations)
        if trade_data.get("e") != "trade":
            return

        tick = parse_tick(trade_data)
        if tick is None:
            return

        payload = json.dumps(tick, separators=(",", ":")).encode("utf-8")
        key     = tick["symbol"].encode("utf-8")

        # 6. Produce to Kafka (handle local buffer saturation cleanly)
        try:
            self.producer.produce(
                topic=self.topic,
                key=key,
                value=payload,
                callback=_delivery_report,
            )
        except BufferError:
            logger.warning("Local Kafka buffer full — polling to drain queue.")
            self.producer.poll(0.5)
            self.producer.produce(
                topic=self.topic,
                key=key,
                value=payload,
                callback=_delivery_report,
            )

        # Process delivery callbacks on every message without blocking
        self.producer.poll(0)

        self._msg_count += 1
        if self._msg_count % 100 == 0:
            logger.info("Produced %d ticks so far.", self._msg_count)

    # ── 7. on_error ───────────────────────────────────────────────────────────
    def on_error(self, ws: websocket.WebSocketApp, error: Exception) -> None:
        logger.error("WebSocket error: %s", error)

    # ── 7. on_close ───────────────────────────────────────────────────────────
    def on_close(
        self,
        ws: websocket.WebSocketApp,
        close_status_code: int | None,
        close_msg: str | None,
    ) -> None:
        logger.warning(
            "WebSocket closed (code=%s msg=%s).", close_status_code, close_msg
        )


# ─────────────────────────────────────────────────────────────────────────────
# 7. Main loop with exponential backoff reconnect
# ─────────────────────────────────────────────────────────────────────────────
def run(bootstrap: str, topic: str, symbols: list[str]) -> None:
    producer = make_producer(bootstrap)
    handler  = BinanceStreamHandler(producer, topic)
    url      = build_stream_url(symbols)

    backoff      = 1    # seconds
    max_backoff  = 60   # cap at 60 s
    attempt      = 0

    logger.info("Connecting to: %s", url)

    while not stop_event.is_set():
        attempt += 1
        handler.connected_once = False
        logger.info("Connection attempt #%d", attempt)

        ws = websocket.WebSocketApp(
            url,
            on_open    = handler.on_open,
            on_message = handler.on_message,
            on_error   = handler.on_error,
            on_close   = handler.on_close,
        )

        try:
            # run_forever blocks until the connection drops or on_error fires
            ws.run_forever(ping_interval=20, ping_timeout=10)
        except Exception as exc:
            logger.error("Unexpected exception in run_forever: %s", exc)

        if stop_event.is_set():
            break

        # Reset backoff if the previous connection actually succeeded
        if handler.connected_once:
            backoff = 1

        logger.info("Reconnecting in %d s...", backoff)
        if stop_event.wait(timeout=backoff):
            break
        backoff = min(backoff * 2, max_backoff)  # exponential backoff

    # ── 8. Graceful shutdown ──────────────────────────────────────────────────
    logger.info("Flushing remaining Kafka messages...")
    remaining = producer.flush(timeout=10)
    if remaining > 0:
        logger.warning("%d message(s) were not delivered before shutdown.", remaining)
    logger.info("Producer shut down cleanly.")


# ─────────────────────────────────────────────────────────────────────────────
# Entry point
# ─────────────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    try:
        bootstrap, topic, symbols = load_config()
    except ValueError as exc:
        logger.critical("Configuration error: %s", exc)
        sys.exit(1)

    run(bootstrap, topic, symbols)
