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
TARGET_TABLE = "trix_data"

SOURCE_TABLE = "daily_adjusted_data"
SOURCE_COLUMN = "adjusted_close"

INTERVAL = "daily"
TIME_PERIOD = 30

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


def calculate_ema_like_api(series, period):
    values = series.astype(float).reset_index(drop=True)
    ema = [None] * len(values)

    if len(values) < period:
        return pd.Series(ema)

    alpha = 2 / (period + 1)

    first_ema = values.iloc[:period].mean()
    ema[period - 1] = first_ema

    for i in range(period, len(values)):
        ema[i] = alpha * values.iloc[i] + (1 - alpha) * ema[i - 1]

    return pd.Series(ema)


def calculate_trix(df):
    df = df.copy()
    df = df.sort_values("date").reset_index(drop=True)

    price = df["price"].astype(float)

    ema1 = calculate_ema_like_api(price, TIME_PERIOD)

    ema2_input = ema1.dropna().reset_index(drop=True)
    ema2 = calculate_ema_like_api(ema2_input, TIME_PERIOD)

    ema3_input = ema2.dropna().reset_index(drop=True)
    ema3 = calculate_ema_like_api(ema3_input, TIME_PERIOD)

    df["ema1"] = ema1
    df["ema2"] = None
    df["ema3"] = None

    ema1_indices = df[df["ema1"].notna()].index.tolist()

    for pos, idx in enumerate(ema1_indices):
        if pos < len(ema2):
            value = ema2.iloc[pos]
            if pd.notna(value):
                df.loc[idx, "ema2"] = value

    ema2_indices = df[df["ema2"].notna()].index.tolist()

    for pos, idx in enumerate(ema2_indices):
        if pos < len(ema3):
            value = ema3.iloc[pos]
            if pd.notna(value):
                df.loc[idx, "ema3"] = value

    df["prev_ema3"] = df["ema3"].shift(1)

    df["trix"] = 100 * (
        (df["ema3"] - df["prev_ema3"]) / df["prev_ema3"]
    )

    return df.dropna(subset=["trix"])


def delete_existing_rows(cursor, symbol):
    if not DELETE_EXISTING_ROWS:
        return

    cursor.execute(
        f"""
        DELETE FROM {schema}.{table}
        WHERE symbol = %s
          AND interval = %s
          AND time_period = %s
          AND series_type = %s;
        """,
        (
            symbol,
            INTERVAL,
            TIME_PERIOD,
            SOURCE_COLUMN,
        ),
    )


def fetch_and_store_trix(conn, cursor, symbol):
    df = fetch_prices(conn, symbol)

    if df.empty or len(df) < TIME_PERIOD * 3:
        return 0

    df = calculate_trix(df)

    rows = [
        (
            symbol,
            INTERVAL,
            TIME_PERIOD,
            SOURCE_COLUMN,
            row["date"],
            round(float(row["trix"]), 4),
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
            series_type,
            date,
            trix
        )
    VALUES %s
    ON CONFLICT (
        symbol,
        interval,
        time_period,
        series_type,
        date
    )
    DO UPDATE SET
        trix = EXCLUDED.trix;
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
    series_type VARCHAR(20) NOT NULL,
    date DATE NOT NULL,
    trix NUMERIC NOT NULL,
    UNIQUE (
        symbol,
        interval,
        time_period,
        series_type,
        date
    )
);
""")

conn.commit()

for i in range(0, len(STOCK_SYMBOLS), BATCH_SIZE_MAIN):
    batch_symbols = STOCK_SYMBOLS[i:i + BATCH_SIZE_MAIN]

    for symbol in batch_symbols:
        fetch_and_store_trix(conn, cursor, symbol)
        time.sleep(INTERVAL_PER_API)

    time.sleep(BATCH_INTERVAL)
    conn.commit()

cursor.close()
conn.close()