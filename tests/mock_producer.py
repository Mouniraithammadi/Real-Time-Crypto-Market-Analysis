import json, os, random, time
from datetime import datetime, timezone
from kafka import KafkaProducer

bootstrap = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
topic = os.getenv("KAFKA_TOPIC", "prix")
producer = KafkaProducer(
    bootstrap_servers=bootstrap,
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

prices = {"BTCUSDT": 67250.0, "ETHUSDT": 3450.0, "BNBUSDT": 590.0, "SOLUSDT": 145.0}
trade_id = int(time.time() * 1000)

print(f"Streaming live ticks to {bootstrap} -> topic '{topic}'...")
try:
    while True:
        for sym, base_price in prices.items():
            prices[sym] = round(base_price * (1 + random.uniform(-0.0015, 0.0015)), 4)
            trade_id += 1
            tick = {
                "symbol": sym,
                "price": prices[sym],
                "quantity": round(random.uniform(0.01, 2.5), 4),
                "event_time": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
                "trade_id": trade_id,
            }
            producer.send(topic, key=sym, value=tick)
        producer.flush()
        time.sleep(0.5)
except KeyboardInterrupt:
    producer.close()

import json, os, random, time
from datetime import datetime, timezone
from kafka import KafkaProducer

bootstrap = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
topic = os.getenv("KAFKA_TOPIC", "prix")
producer = KafkaProducer(
    bootstrap_servers=bootstrap,
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

prices = {"BTCUSDT": 67250.0, "ETHUSDT": 3450.0, "BNBUSDT": 590.0, "SOLUSDT": 145.0}
trade_id = int(time.time() * 1000)

print(f"Streaming live ticks to {bootstrap} -> topic '{topic}'...")
try:
    while True:
        for sym, base_price in prices.items():
            prices[sym] = round(base_price * (1 + random.uniform(-0.0015, 0.0015)), 4)
            trade_id += 1
            tick = {
                "symbol": sym,
                "price": prices[sym],
                "quantity": round(random.uniform(0.01, 2.5), 4),
                "event_time": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
                "trade_id": trade_id,
            }
            producer.send(topic, key=sym, value=tick)
        producer.flush()
        time.sleep(0.5)
except KeyboardInterrupt:
    producer.close()
