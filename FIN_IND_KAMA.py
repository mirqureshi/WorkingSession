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


# ============================================================
# KAMA CONFIG
# ============================================================

TARGET_SCHEMA = "FIN_IND"
TARGET_TABLE = "kama_data"

SOURCE_TABLE = "daily_adjusted_data"

# Single-series indicator, so use adjusted_close like EMA/SMA
SOURCE_COLUMN = "adjusted_close"

INTERVAL = "daily"

TIME_PERIOD = 14
FAST_PERIOD = 2
SLOW_PERIOD = 30

STOCK_SYMBOLS = ["IBM"]

DELETE_EXISTING_ROWS = True


def safe_identifier(name: str) -> str:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
        raise ValueError(f"Invalid SQL identifier: {name}")
    return name


def fetch_prices(conn, symbol):
    query = f"""
    SELECT
        symbol,
        date::date AS date,
        {source_column}::numeric AS price
    FROM {source_table}
    WHERE symbol = %s
      AND {source_column} IS NOT NULL
    ORDER BY date ASC;
    """

    return pd.read_sql(query, conn, params=(symbol,))


def calculate_kama(df):
    df = df.copy()
    df = df.sort_values("date").reset_index(drop=True)

    price = df["price"].astype(float)

    kama = [None] * len(df)

    if len(df) <= TIME_PERIOD:
        df["kama"] = kama
        return df.dropna(subset=["kama"])

    fast_sc = 2 / (FAST_PERIOD + 1)
    slow_sc = 2 / (SLOW_PERIOD + 1)

    # First KAMA seed = SMA of first TIME_PERIOD prices
    first_kama = price.iloc[:TIME_PERIOD].mean()
    kama[TIME_PERIOD - 1] = first_kama

    for i in range(TIME_PERIOD, len(df)):
        change = abs(price.iloc[i] - price.iloc[i - TIME_PERIOD])

        volatility = (
            price
            .diff()
            .abs()
            .iloc[i - TIME_PERIOD + 1:i + 1]
            .sum()
        )

        if volatility == 0:
            efficiency_ratio = 0
        else:
            efficiency_ratio = change / volatility

        smoothing_constant = (
            efficiency_ratio * (fast_sc - slow_sc) + slow_sc
        ) ** 2

        kama[i] = kama[i - 1] + smoothing_constant * (
            price.iloc[i] - kama[i - 1]
        )

    df["kama"] = kama

    return df.dropna(subset=["kama"])


def delete_existing_rows(cursor, symbol):
    if not DELETE_EXISTING_ROWS:
        return

    cursor.execute(
        f"""
        DELETE FROM {schema}.{table}
        WHERE symbol = %s
          AND interval = %s
          AND time_period = %s
          AND fast_period = %s
          AND slow_period = %s
          AND series_type = %s;
        """,
        (
            symbol,
            INTERVAL,
            TIME_PERIOD,
            FAST_PERIOD,
            SLOW_PERIOD,
            SOURCE_COLUMN,
        ),
    )


def fetch_and_store_kama(conn, cursor, symbol):
    df = fetch_prices(conn, symbol)

    if df.empty or len(df) <= TIME_PERIOD:
        return 0

    df = calculate_kama(df)

    rows = [
        (
            symbol,
            INTERVAL,
            TIME_PERIOD,
            FAST_PERIOD,
            SLOW_PERIOD,
            SOURCE_COLUMN,
            row["date"],
            round(float(row["kama"]), 4),
        )
        for _, row in df.iterrows()
    ]

    if not rows:
        return 0

    insert_statement = f"""
    INSERT INTO {schema}.{table}
        (
            symbol,
            interval,
            time_period,
            fast_period,
            slow_period,
            series_type,
            date,
            kama
        )
    VALUES %s
    ON CONFLICT (
        symbol,
        interval,
        time_period,
        fast_period,
        slow_period,
        series_type,
        date
    )
    DO UPDATE SET
        kama = EXCLUDED.kama;
    """

    delete_existing_rows(cursor, symbol)
    execute_values(cursor, insert_statement, rows, page_size=1000)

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
    fast_period INT NOT NULL,
    slow_period INT NOT NULL,
    series_type VARCHAR(20) NOT NULL,
    date DATE NOT NULL,
    kama NUMERIC NOT NULL,
    UNIQUE (
        symbol,
        interval,
        time_period,
        fast_period,
        slow_period,
        series_type,
        date
    )
);
""")

conn.commit()

for i in range(0, len(STOCK_SYMBOLS), BATCH_SIZE_MAIN):
    batch_symbols = STOCK_SYMBOLS[i:i + BATCH_SIZE_MAIN]

    for symbol in batch_symbols:
        fetch_and_store_kama(conn, cursor, symbol)
        time.sleep(INTERVAL_PER_API)

    time.sleep(BATCH_INTERVAL)
    conn.commit()

cursor.close()
conn.close()