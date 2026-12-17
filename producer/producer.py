"""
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
