"""
api/main.py
───────────
Machine 2 (Serving)  |  FastAPI ingestion gateway -> PostgreSQL

Receives Silver OHLCV and Gold indicator batches from Machine 1
(sync_grafana.py) over HTTP POST with X-API-Key authentication and
upserts them into PostgreSQL.
"""

from datetime import datetime
import os
from typing import List, Optional

import helpers.date_helper
import helpers.file_helper
import helpers.string_helper
import helpers.validation_helper


from fastapi import Depends, FastAPI, Header, HTTPException, status
import psycopg2
from psycopg2.extras import execute_values
from pydantic import BaseModel

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB = os.getenv("POSTGRES_DB", "crypto_lake")
POSTGRES_USER = os.getenv("POSTGRES_USER", "crypto_user")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "crypto_pass")
INGEST_API_KEY = os.getenv("INGEST_API_KEY", "")

app = FastAPI(title="Crypto Lakehouse Serving API", version="1.0.0")


def get_db_connection():
    return psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
    )


def verify_api_key(x_api_key: Optional[str] = Header(default=None, alias="X-API-Key")) -> None:
    if not INGEST_API_KEY or x_api_key != INGEST_API_KEY:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing X-API-Key",
        )


class SilverRecord(BaseModel):
    symbol: str
    minute: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float


class GoldRecord(BaseModel):
    symbol: str
    window_end: datetime
    sma: Optional[float] = None
    volatility: Optional[float] = None
    is_anomaly: Optional[bool] = False
    cluster: Optional[int] = None
    distance_to_centroid: Optional[float] = None


@app.get("/health")
def health():
    try:
        with get_db_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1;")
                cur.fetchone()
        return {"status": "ok", "postgres": "connected"}
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"PostgreSQL unavailable: {exc}",
        ) from exc


@app.post("/ingest/silver", dependencies=[Depends(verify_api_key)])
def ingest_silver(records: List[SilverRecord]):
    if not records:
        return {"inserted": 0}

    sql = """
        INSERT INTO silver_ohlcv (symbol, minute, open, high, low, close, volume)
        VALUES %s
        ON CONFLICT (symbol, minute) DO UPDATE SET
            open   = EXCLUDED.open,
            high   = EXCLUDED.high,
            low    = EXCLUDED.low,
            close  = EXCLUDED.close,
            volume = EXCLUDED.volume;
    """
    values = [
        (r.symbol, r.minute, r.open, r.high, r.low, r.close, r.volume)
        for r in records
    ]
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            execute_values(cur, sql, values)
        conn.commit()
    return {"upserted": len(values)}


@app.post("/ingest/gold", dependencies=[Depends(verify_api_key)])
def ingest_gold(records: List[GoldRecord]):
    if not records:
        return {"inserted": 0}

    sql = """
        INSERT INTO gold_indicators (
            symbol, window_end, sma, volatility,
            is_anomaly, cluster, distance_to_centroid
        )
        VALUES %s
        ON CONFLICT (symbol, window_end) DO UPDATE SET
            sma                  = EXCLUDED.sma,
            volatility           = EXCLUDED.volatility,
            is_anomaly           = EXCLUDED.is_anomaly,
            cluster              = EXCLUDED.cluster,
            distance_to_centroid = EXCLUDED.distance_to_centroid;
    """
    values = [
        (
            r.symbol,
            r.window_end,
            r.sma,
            r.volatility,
            r.is_anomaly,
            r.cluster,
            r.distance_to_centroid,
        )
        for r in records
    ]
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            execute_values(cur, sql, values)
        conn.commit()
    return {"upserted": len(values)}
