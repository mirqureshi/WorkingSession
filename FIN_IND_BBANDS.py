import os
import time
import re
import pandas as pd
import psycopg2

from pathlib import Path
from dotenv import load_dotenv
from psycopg2.extras import execute_values


load_dotenv(Path(__file__).with_name(".env"))


def need(name: str) -> str:
    v = os.getenv(name)
    if not v:
        raise SystemExit(f"Missing env var: {name}")
    return v


DST_HOST = need("DB_HOST_MAIN")
DST_PORT = os.getenv("DB_PORT_MAIN", "5432")
DST_DB = need("DB_NAME_MAIN")
DST_USER = need("DB_USER_MAIN")
DST_PASS = need("DB_PASS_MAIN")

BATCH_SIZE_MAIN = int(need("BATCH_SIZE_MAIN"))
BATCH_INTERVAL = float(need("BATCH_INTERVAL"))
INTERVAL_PER_API = float(need("INTERVAL_PER_API"))


TARGET_SCHEMA = "FIN_IND"
TARGET_TABLE = "bbands_data"

SOURCE_TABLE = "daily_adjusted_data"
SOURCE_COLUMN = "adjusted_close"

# Change only this:
INTERVAL = "daily"      # "daily" or "weekly"

TIME_PERIOD = 5
SERIES_TYPE_TO_STORE = "adjusted_close"

STDDEV_MULTIPLIER_UP = 3
STDDEV_MULTIPLIER_DN = 3

STOCK_SYMBOLS = ["IBM"]


def safe_identifier(name: str) -> str:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
        raise ValueError(f"Invalid SQL identifier: {name}")
    return name


def fetch_prices(conn, symbol, interval):
    if interval == "daily":
        query = f"""
        SELECT
            symbol,
            date::date AS date,
            {source_column} AS price
        FROM {source_table}
        WHERE symbol = %s
          AND {source_column} IS NOT NULL
        ORDER BY date ASC;
        """
    elif interval == "weekly":
        query = f"""
        WITH weekly_data AS (
            SELECT
                symbol,
                date_trunc('week', date)::date AS week_start,
                MAX(date)::date AS date,
                (ARRAY_AGG({source_column} ORDER BY date DESC))[1] AS price
            FROM {source_table}
            WHERE symbol = %s
              AND {source_column} IS NOT NULL
            GROUP BY symbol, date_trunc('week', date)
        )
        SELECT symbol, date, price
        FROM weekly_data
        ORDER BY date ASC;
        """
    else:
        raise ValueError("INTERVAL must be 'daily' or 'weekly'")

    return pd.read_sql(query, conn, params=(symbol,))


def calculate_bbands(df):
    df = df.copy()
    price = df["price"].astype(float)

    df["real_middle_band"] = price.rolling(TIME_PERIOD).mean()
    df["stddev"] = price.rolling(TIME_PERIOD).std(ddof=0)
    df["real_upper_band"] = df["real_middle_band"] + STDDEV_MULTIPLIER_UP * df["stddev"]
    df["real_lower_band"] = df["real_middle_band"] - STDDEV_MULTIPLIER_DN * df["stddev"]

    return df.dropna(subset=["real_upper_band", "real_middle_band", "real_lower_band"])


def fetch_and_store_bbands(conn, cursor, symbol):
    df = fetch_prices(conn, symbol, INTERVAL)

    if df.empty or len(df) < TIME_PERIOD:
        return 0

    df = calculate_bbands(df)

    rows = [
        (
            symbol,
            INTERVAL,
            TIME_PERIOD,
            SERIES_TYPE_TO_STORE,
            row["date"],
            round(float(row["real_upper_band"]), 4),
            round(float(row["real_middle_band"]), 4),
            round(float(row["real_lower_band"]), 4),
        )
        for _, row in df.iterrows()
    ]

    if not rows:
        return 0

    insert_statement = f"""
    INSERT INTO {schema}.{table}
        (symbol, interval, time_period, series_type, date,
         real_upper_band, real_middle_band, real_lower_band)
    VALUES %s
    ON CONFLICT (symbol, interval, time_period, series_type, date)
    DO UPDATE SET
        real_upper_band = EXCLUDED.real_upper_band,
        real_middle_band = EXCLUDED.real_middle_band,
        real_lower_band = EXCLUDED.real_lower_band;
    """

    execute_values(cursor, insert_statement, rows)
    return len(rows)


conn = psycopg2.connect(
    dbname=DST_DB,
    user=DST_USER,
    password=DST_PASS,
    host=DST_HOST,
    port=int(DST_PORT),
    sslmode="require",
)

cursor = conn.cursor()

schema = safe_identifier(TARGET_SCHEMA)
table = safe_identifier(TARGET_TABLE)
source_table = safe_identifier(SOURCE_TABLE)
source_column = safe_identifier(SOURCE_COLUMN)

cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {schema};")

cursor.execute(f"""
CREATE TABLE IF NOT EXISTS {schema}.{table} (
    id SERIAL PRIMARY KEY,
    symbol VARCHAR(10) NOT NULL,
    interval VARCHAR(20) NOT NULL,
    time_period INT NOT NULL,
    series_type VARCHAR(20) NOT NULL,
    date DATE NOT NULL,
    real_upper_band NUMERIC NOT NULL,
    real_middle_band NUMERIC NOT NULL,
    real_lower_band NUMERIC NOT NULL,
    UNIQUE (symbol, interval, time_period, series_type, date)
);
""")

conn.commit()

for i in range(0, len(STOCK_SYMBOLS), BATCH_SIZE_MAIN):
    batch_symbols = STOCK_SYMBOLS[i:i + BATCH_SIZE_MAIN]

    for symbol in batch_symbols:
        fetch_and_store_bbands(conn, cursor, symbol)
        time.sleep(INTERVAL_PER_API)

    time.sleep(BATCH_INTERVAL)
    conn.commit()

cursor.close()
conn.close()