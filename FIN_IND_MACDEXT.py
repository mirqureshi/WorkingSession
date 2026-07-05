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
# MACD CONFIG
# ============================================================

TARGET_SCHEMA = "FIN_IND"
TARGET_TABLE = "macd_data"

SOURCE_TABLE = "daily_adjusted_data"
SOURCE_COLUMN = "adjusted_close"

INTERVAL = "daily"

FAST_PERIOD = 12
SLOW_PERIOD = 26
SIGNAL_PERIOD = 9

FAST_ALPHA = 0.15
SLOW_ALPHA = 0.075
SIGNAL_ALPHA = 2 / (SIGNAL_PERIOD + 1)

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


def ema_fixed_alpha(series, alpha):
    values = series.astype(float).reset_index(drop=True)
    ema = [None] * len(values)

    if values.empty:
        return pd.Series(ema)

    ema[0] = values.iloc[0]

    for i in range(1, len(values)):
        ema[i] = alpha * values.iloc[i] + (1 - alpha) * ema[i - 1]

    return pd.Series(ema)


def calculate_macd(df):
    df = df.copy()
    df = df.sort_values("date").reset_index(drop=True)

    price = df["price"].astype(float)

    df["shortema"] = ema_fixed_alpha(price, FAST_ALPHA)
    df["longema"] = ema_fixed_alpha(price, SLOW_ALPHA)

    df["macd"] = df["shortema"] - df["longema"]

    df["macd_signal"] = ema_fixed_alpha(df["macd"], SIGNAL_ALPHA)
    df["macd_hist"] = df["macd"] - df["macd_signal"]

    return df.dropna(subset=["macd", "macd_signal", "macd_hist"])


def delete_existing_rows(cursor, symbol):
    if not DELETE_EXISTING_ROWS:
        return

    cursor.execute(
        f"""
        DELETE FROM {schema}.{table}
        WHERE symbol = %s
          AND interval = %s
          AND fast_period = %s
          AND slow_period = %s
          AND signal_period = %s
          AND series_type = %s;
        """,
        (
            symbol,
            INTERVAL,
            FAST_PERIOD,
            SLOW_PERIOD,
            SIGNAL_PERIOD,
            SOURCE_COLUMN,
        ),
    )


def fetch_and_store_macd(conn, cursor, symbol):
    df = fetch_prices(conn, symbol)

    if df.empty:
        return 0

    df = calculate_macd(df)

    rows = [
        (
            symbol,
            INTERVAL,
            FAST_PERIOD,
            SLOW_PERIOD,
            SIGNAL_PERIOD,
            SOURCE_COLUMN,
            row["date"],
            round(float(row["macd"]), 4),
            round(float(row["macd_signal"]), 4),
            round(float(row["macd_hist"]), 4),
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
            fast_period,
            slow_period,
            signal_period,
            series_type,
            date,
            macd,
            macd_signal,
            macd_hist
        )
    VALUES %s
    ON CONFLICT (
        symbol,
        interval,
        fast_period,
        slow_period,
        signal_period,
        series_type,
        date
    )
    DO UPDATE SET
        macd = EXCLUDED.macd,
        macd_signal = EXCLUDED.macd_signal,
        macd_hist = EXCLUDED.macd_hist;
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
    fast_period INT NOT NULL,
    slow_period INT NOT NULL,
    signal_period INT NOT NULL,
    series_type VARCHAR(20) NOT NULL,
    date DATE NOT NULL,
    macd NUMERIC NOT NULL,
    macd_signal NUMERIC NOT NULL,
    macd_hist NUMERIC NOT NULL,
    UNIQUE (
        symbol,
        interval,
        fast_period,
        slow_period,
        signal_period,
        series_type,
        date
    )
);
""")

conn.commit()

for i in range(0, len(STOCK_SYMBOLS), BATCH_SIZE_MAIN):
    batch_symbols = STOCK_SYMBOLS[i:i + BATCH_SIZE_MAIN]

    for symbol in batch_symbols:
        fetch_and_store_macd(conn, cursor, symbol)
        time.sleep(INTERVAL_PER_API)

    time.sleep(BATCH_INTERVAL)
    conn.commit()

cursor.close()
conn.close()