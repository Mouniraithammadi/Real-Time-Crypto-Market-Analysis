"""Unit tests for Part 1 – Binance WebSocket → Kafka producer."""

import json
import os
import sys
import types
import unittest

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(REPO_ROOT, "producer"))

# Stub kafka and websocket if not installed in the local test environment
if "kafka" not in sys.modules:
    kafka_mod = types.ModuleType("kafka")
    kafka_mod.KafkaProducer = object
    kafka_errors = types.ModuleType("kafka.errors")
    kafka_errors.KafkaError = Exception
    sys.modules["kafka"] = kafka_mod
    sys.modules["kafka.errors"] = kafka_errors

if "websocket" not in sys.modules:
    ws_mod = types.ModuleType("websocket")
    ws_mod.WebSocketApp = object
    sys.modules["websocket"] = ws_mod

from producer import parse_binance_trade  # noqa: E402


class TestProducerTransform(unittest.TestCase):
    def test_parse_combined_stream_trade(self) -> None:
        raw = json.dumps({
            "stream": "btcusdt@trade",
            "data": {
                "e": "trade",
                "E": 1797354840123,
                "s": "BTCUSDT",
                "t": 123456789,
                "p": "67250.50",
                "q": "0.01250000",
                "T": 1797354840123,
            },
        })

        tick = parse_binance_trade(raw)
        self.assertIsNotNone(tick)
        self.assertEqual(tick["symbol"], "BTCUSDT")
        self.assertIsInstance(tick["price"], float)
        self.assertAlmostEqual(tick["price"], 67250.50)
        self.assertIsInstance(tick["quantity"], float)
        self.assertAlmostEqual(tick["quantity"], 0.0125)
        self.assertIsInstance(tick["trade_id"], int)
        self.assertEqual(tick["trade_id"], 123456789)
        self.assertRegex(tick["event_time"], r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$")

    def test_ignore_non_trade_event(self) -> None:
        raw = json.dumps({"stream": "btcusdt@kline_1m", "data": {"e": "kline"}})
        self.assertIsNone(parse_binance_trade(raw))


if __name__ == "__main__":
    unittest.main()
