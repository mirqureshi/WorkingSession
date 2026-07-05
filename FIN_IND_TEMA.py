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
# TEMA CONFIG
# ============================================================

TARGET_SCHEMA = "FIN_IND"
TARGET_TABLE = "tema_data"

SOURCE_TABLE = "daily_adjusted_data"
SOURCE_COLUMN = "adjusted_close"

INTERVAL = "daily"
TIME_PERIOD = 20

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
    prices = series.astype(float).reset_index(drop=True)

    ema = [None] * len(prices)

    if len(prices) < period:
        return pd.Series(ema)

    alpha = 2 / (period + 1)

    first_ema = prices.iloc[:period].mean()
    ema[period - 1] = first_ema

    for i in range(period, len(prices)):
        ema[i] = (
            prices.iloc[i] * alpha
            + ema[i - 1] * (1 - alpha)
        )

    return pd.Series(ema)


def calculate_tema(df):
    df = df.copy()
    df = df.sort_values("date").reset_index(drop=True)

    prices = df["price"].astype(float)

    ema1 = calculate_ema_like_api(prices, TIME_PERIOD)

    ema2_input = ema1.dropna().reset_index(drop=True)
    ema2 = calculate_ema_like_api(ema2_input, TIME_PERIOD)

    ema3_input = ema2.dropna().reset_index(drop=True)
    ema3 = calculate_ema_like_api(ema3_input, TIME_PERIOD)

    df["ema1"] = ema1
    df["ema2"] = None
    df["ema3"] = None

    ema1_valid_indices = df[df["ema1"].notna()].index.tolist()

    for pos, idx in enumerate(ema1_valid_indices):
        if pos < len(ema2):
            val = ema2.iloc[pos]
            if pd.notna(val):
                df.loc[idx, "ema2"] = val

    ema2_valid_indices = df[df["ema2"].notna()].index.tolist()

    for pos, idx in enumerate(ema2_valid_indices):
        if pos < len(ema3):
            val = ema3.iloc[pos]
            if pd.notna(val):
                df.loc[idx, "ema3"] = val

    df["tema"] = (
        3 * df["ema1"]
        - 3 * df["ema2"]
        + df["ema3"]
    )

    return df.dropna(subset=["tema"])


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


def fetch_and_store_tema(conn, cursor, symbol):
    df = fetch_prices(conn, symbol)

    if df.empty or len(df) < TIME_PERIOD * 3:
        return 0

    df = calculate_tema(df)

    rows = [
        (
            symbol,
            INTERVAL,
            TIME_PERIOD,
            SOURCE_COLUMN,
            row["date"],
            round(float(row["tema"]), 4),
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
            tema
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
        tema = EXCLUDED.tema;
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
    tema NUMERIC NOT NULL,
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
        fetch_and_store_tema(conn, cursor, symbol)
        time.sleep(INTERVAL_PER_API)

    time.sleep(BATCH_INTERVAL)
    conn.commit()

cursor.close()
conn.close()