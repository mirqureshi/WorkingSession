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
TARGET_TABLE = "ultosc_data"

SOURCE_TABLE = "daily_adjusted_data"

INTERVAL = "daily"

TIME_PERIOD_1 = 7
TIME_PERIOD_2 = 14
TIME_PERIOD_3 = 28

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
        high::numeric AS high,
        low::numeric AS low,
        close::numeric AS close
    FROM {source_table}
    WHERE symbol = %s
      AND high IS NOT NULL
      AND low IS NOT NULL
      AND close IS NOT NULL
    ORDER BY date ASC;
    """

    return pd.read_sql(query, conn, params=(symbol,))


def calculate_ultosc(df):
    df = df.copy()
    df = df.sort_values("date").reset_index(drop=True)

    df["high"] = df["high"].astype(float)
    df["low"] = df["low"].astype(float)
    df["close"] = df["close"].astype(float)

    prev_close = df["close"].shift(1)

    true_low = pd.concat(
        [df["low"], prev_close],
        axis=1
    ).min(axis=1)

    true_high = pd.concat(
        [df["high"], prev_close],
        axis=1
    ).max(axis=1)

    buying_pressure = df["close"] - true_low
    true_range = true_high - true_low

    avg1 = (
        buying_pressure.rolling(TIME_PERIOD_1).sum()
        / true_range.rolling(TIME_PERIOD_1).sum()
    )

    avg2 = (
        buying_pressure.rolling(TIME_PERIOD_2).sum()
        / true_range.rolling(TIME_PERIOD_2).sum()
    )

    avg3 = (
        buying_pressure.rolling(TIME_PERIOD_3).sum()
        / true_range.rolling(TIME_PERIOD_3).sum()
    )

    df["ultosc"] = 100 * (
        (4 * avg1) + (2 * avg2) + avg3
    ) / 7

    return df.dropna(subset=["ultosc"])


def delete_existing_rows(cursor, symbol):
    if not DELETE_EXISTING_ROWS:
        return

    cursor.execute(
        f"""
        DELETE FROM {schema}.{table}
        WHERE symbol = %s
          AND interval = %s
          AND time_period_1 = %s
          AND time_period_2 = %s
          AND time_period_3 = %s;
        """,
        (
            symbol,
            INTERVAL,
            TIME_PERIOD_1,
            TIME_PERIOD_2,
            TIME_PERIOD_3,
        ),
    )


def fetch_and_store_ultosc(conn, cursor, symbol):
    df = fetch_prices(conn, symbol)

    if df.empty or len(df) < TIME_PERIOD_3:
        return 0

    df = calculate_ultosc(df)

    rows = [
        (
            symbol,
            INTERVAL,
            TIME_PERIOD_1,
            TIME_PERIOD_2,
            TIME_PERIOD_3,
            row["date"],
            round(float(row["ultosc"]), 4),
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
            time_period_1,
            time_period_2,
            time_period_3,
            date,
            ultosc
        )
    VALUES %s
    ON CONFLICT (
        symbol,
        interval,
        time_period_1,
        time_period_2,
        time_period_3,
        date
    )
    DO UPDATE SET
        ultosc = EXCLUDED.ultosc;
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

cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {schema};")

cursor.execute(f"""
CREATE TABLE IF NOT EXISTS {schema}.{table} (
    id SERIAL PRIMARY KEY,
    symbol VARCHAR(10) NOT NULL,
    interval VARCHAR(20) NOT NULL,
    time_period_1 INT NOT NULL,
    time_period_2 INT NOT NULL,
    time_period_3 INT NOT NULL,
    date DATE NOT NULL,
    ultosc NUMERIC NOT NULL,
    UNIQUE (
        symbol,
        interval,
        time_period_1,
        time_period_2,
        time_period_3,
        date
    )
);
""")

conn.commit()

for i in range(0, len(STOCK_SYMBOLS), BATCH_SIZE_MAIN):
    batch_symbols = STOCK_SYMBOLS[i:i + BATCH_SIZE_MAIN]

    for symbol in batch_symbols:
        fetch_and_store_ultosc(conn, cursor, symbol)
        time.sleep(INTERVAL_PER_API)

    time.sleep(BATCH_INTERVAL)
    conn.commit()

cursor.close()
conn.close()