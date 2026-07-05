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
TARGET_TABLE = "di_data"

SOURCE_TABLE = "daily_adjusted_data"

INTERVAL = "daily"
TIME_PERIOD = 14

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


def calculate_di(df):
    df = df.copy()
    df = df.sort_values("date").reset_index(drop=True)

    df["high"] = df["high"].astype(float)
    df["low"] = df["low"].astype(float)
    df["close"] = df["close"].astype(float)

    plus_dm = [0.0] * len(df)
    minus_dm = [0.0] * len(df)
    tr = [0.0] * len(df)

    for i in range(1, len(df)):
        delta_high = df.loc[i, "high"] - df.loc[i - 1, "high"]
        delta_low = df.loc[i - 1, "low"] - df.loc[i, "low"]

        if (delta_high < 0 and delta_low < 0) or delta_high == delta_low:
            plus_dm[i] = 0.0
            minus_dm[i] = 0.0
        elif delta_high > delta_low:
            plus_dm[i] = max(delta_high, 0.0)
            minus_dm[i] = 0.0
        elif delta_high < delta_low:
            plus_dm[i] = 0.0
            minus_dm[i] = max(delta_low, 0.0)

        true_high = max(df.loc[i, "high"], df.loc[i - 1, "close"])
        true_low = min(df.loc[i, "low"], df.loc[i - 1, "close"])
        tr[i] = true_high - true_low

    plus_dm_sum = [None] * len(df)
    minus_dm_sum = [None] * len(df)
    tr_sum = [None] * len(df)

    plus_di = [None] * len(df)
    minus_di = [None] * len(df)

    if len(df) <= TIME_PERIOD:
        df["plus_di"] = plus_di
        df["minus_di"] = minus_di
        return df.dropna(subset=["plus_di", "minus_di"])

    plus_dm_sum[TIME_PERIOD] = sum(plus_dm[1:TIME_PERIOD + 1])
    minus_dm_sum[TIME_PERIOD] = sum(minus_dm[1:TIME_PERIOD + 1])
    tr_sum[TIME_PERIOD] = sum(tr[1:TIME_PERIOD + 1])

    for i in range(TIME_PERIOD, len(df)):
        if i > TIME_PERIOD:
            plus_dm_sum[i] = (
                plus_dm_sum[i - 1]
                - (plus_dm_sum[i - 1] / TIME_PERIOD)
                + plus_dm[i]
            )

            minus_dm_sum[i] = (
                minus_dm_sum[i - 1]
                - (minus_dm_sum[i - 1] / TIME_PERIOD)
                + minus_dm[i]
            )

            tr_sum[i] = (
                tr_sum[i - 1]
                - (tr_sum[i - 1] / TIME_PERIOD)
                + tr[i]
            )

        if tr_sum[i] and tr_sum[i] != 0:
            plus_di[i] = 100 * plus_dm_sum[i] / tr_sum[i]
            minus_di[i] = 100 * minus_dm_sum[i] / tr_sum[i]

    df["plus_di"] = plus_di
    df["minus_di"] = minus_di

    return df.dropna(subset=["plus_di", "minus_di"])


def delete_existing_rows(cursor, symbol):
    if not DELETE_EXISTING_ROWS:
        return

    cursor.execute(
        f"""
        DELETE FROM {schema}.{table}
        WHERE symbol = %s
          AND interval = %s
          AND time_period = %s;
        """,
        (symbol, INTERVAL, TIME_PERIOD),
    )


def fetch_and_store_di(conn, cursor, symbol):
    df = fetch_prices(conn, symbol)

    if df.empty or len(df) <= TIME_PERIOD:
        return 0

    df = calculate_di(df)

    rows = [
        (
            symbol,
            INTERVAL,
            TIME_PERIOD,
            row["date"],
            round(float(row["plus_di"]), 4),
            round(float(row["minus_di"]), 4),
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
            date,
            plus_di,
            minus_di
        )
    VALUES %s
    ON CONFLICT (
        symbol,
        interval,
        time_period,
        date
    )
    DO UPDATE SET
        plus_di = EXCLUDED.plus_di,
        minus_di = EXCLUDED.minus_di;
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
    time_period INT NOT NULL,
    date DATE NOT NULL,
    plus_di NUMERIC NOT NULL,
    minus_di NUMERIC NOT NULL,
    UNIQUE (
        symbol,
        interval,
        time_period,
        date
    )
);
""")

conn.commit()

for i in range(0, len(STOCK_SYMBOLS), BATCH_SIZE_MAIN):
    batch_symbols = STOCK_SYMBOLS[i:i + BATCH_SIZE_MAIN]

    for symbol in batch_symbols:
        fetch_and_store_di(conn, cursor, symbol)
        time.sleep(INTERVAL_PER_API)

    time.sleep(BATCH_INTERVAL)
    conn.commit()

cursor.close()
conn.close()