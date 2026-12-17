import os
from pyspark.sql import SparkSession

s = SparkSession.builder.config("spark.serializer", "org.apache.spark.serializer.KryoSerializer").getOrCreate()
s.sparkContext.setLogLevel("ERROR")

print("\n=== BRONZE (Ticks bruts) ===")
s.read.format("hudi").load(os.path.abspath("data/bronze")).select("symbol", "price", "quantity", "event_time").show(5, False)

print("=== SILVER (Bougies OHLCV 1-min) ===")
try:
    s.read.format("hudi").load(os.path.abspath("data/silver")).select("symbol", "minute", "open", "high", "low", "close", "volume").show(10, False)
except Exception as e:
    print("Silver pas encore prêt:", e)

import os
from pyspark.sql import SparkSession

s = SparkSession.builder.config("spark.serializer", "org.apache.spark.serializer.KryoSerializer").getOrCreate()
s.sparkContext.setLogLevel("ERROR")

print("\n=== BRONZE (Ticks bruts) ===")
s.read.format("hudi").load(os.path.abspath("data/bronze")).select("symbol", "price", "quantity", "event_time").show(5, False)

print("=== SILVER (Bougies OHLCV 1-min) ===")
try:
    s.read.format("hudi").load(os.path.abspath("data/silver")).select("symbol", "minute", "open", "high", "low", "close", "volume").show(10, False)
except Exception as e:
    print("Silver pas encore prêt:", e)
