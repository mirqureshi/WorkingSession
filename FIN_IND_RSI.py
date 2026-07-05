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
# RSI CONFIG
# ============================================================

TARGET_SCHEMA = "FIN_IND"
TARGET_TABLE = "rsi_data"

SOURCE_TABLE = "daily_adjusted_data"

# Your EMA/SMA matched Alpha Vantage with adjusted_close.
# RSI is single-series, so use adjusted_close too.
SOURCE_COLUMN = "adjusted_close"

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
        {source_column}::numeric AS price
    FROM {source_table}
    WHERE symbol = %s
      AND {source_column} IS NOT NULL
    ORDER BY date ASC;
    """

    return pd.read_sql(query, conn, params=(symbol,))


def calculate_rsi(df):
    df = df.copy()
    df = df.sort_values("date").reset_index(drop=True)

    price = df["price"].astype(float)

    change = price.diff()

    up = change.where(change > 0, 0.0)
    down = (-change).where(change < 0, 0.0)

    avg_up = [None] * len(df)
    avg_down = [None] * len(df)
    rsi = [None] * len(df)

    if len(df) <= TIME_PERIOD:
        df["rsi"] = rsi
        return df.dropna(subset=["rsi"])

    # First Wilder averages = simple average of first N up/down moves.
    # Row 0 has no previous close, so use rows 1 through N.
    avg_up[TIME_PERIOD] = up.iloc[1:TIME_PERIOD + 1].mean()
    avg_down[TIME_PERIOD] = down.iloc[1:TIME_PERIOD + 1].mean()

    if avg_down[TIME_PERIOD] == 0:
        rsi[TIME_PERIOD] = 100.0
    else:
        rsi[TIME_PERIOD] = 100 * (
            avg_up[TIME_PERIOD] /
            (avg_up[TIME_PERIOD] + avg_down[TIME_PERIOD])
        )

    # Wilder smoothing:
    # upavg = ((prev_upavg * (n - 1)) + up) / n
    # dnavg = ((prev_dnavg * (n - 1)) + dn) / n
    for i in range(TIME_PERIOD + 1, len(df)):
        avg_up[i] = (
            (avg_up[i - 1] * (TIME_PERIOD - 1)) + up.iloc[i]
        ) / TIME_PERIOD

        avg_down[i] = (
            (avg_down[i - 1] * (TIME_PERIOD - 1)) + down.iloc[i]
        ) / TIME_PERIOD

        if avg_down[i] == 0:
            rsi[i] = 100.0
        else:
            rsi[i] = 100 * (
                avg_up[i] /
                (avg_up[i] + avg_down[i])
            )

    df["rsi"] = rsi

    return df.dropna(subset=["rsi"])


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


def fetch_and_store_rsi(conn, cursor, symbol):
    df = fetch_prices(conn, symbol)

    if df.empty or len(df) <= TIME_PERIOD:
        return 0

    df = calculate_rsi(df)

    rows = [
        (
            symbol,
            INTERVAL,
            TIME_PERIOD,
            SOURCE_COLUMN,
            row["date"],
            round(float(row["rsi"]), 4),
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
            rsi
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
        rsi = EXCLUDED.rsi;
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
    rsi NUMERIC NOT NULL,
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
        fetch_and_store_rsi(conn, cursor, symbol)
        time.sleep(INTERVAL_PER_API)

    time.sleep(BATCH_INTERVAL)
    conn.commit()

cursor.close()
conn.close()