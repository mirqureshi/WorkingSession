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
TARGET_TABLE = "adx_data"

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


def wilder_smooth(values, period):
    result = [None] * len(values)

    if len(values) <= period:
        return result

    first_sum = sum(values[1:period + 1])
    result[period] = first_sum

    for i in range(period + 1, len(values)):
        result[i] = result[i - 1] - (result[i - 1] / period) + values[i]

    return result


def calculate_adx(df):
    df = df.copy()
    df = df.sort_values("date").reset_index(drop=True)

    df["high"] = df["high"].astype(float)
    df["low"] = df["low"].astype(float)
    df["close"] = df["close"].astype(float)

    prev_high = df["high"].shift(1)
    prev_low = df["low"].shift(1)
    prev_close = df["close"].shift(1)

    up_move = df["high"] - prev_high
    down_move = prev_low - df["low"]

    plus_dm = []
    minus_dm = []

    for i in range(len(df)):
        if i == 0:
            plus_dm.append(0.0)
            minus_dm.append(0.0)
        else:
            if up_move.iloc[i] > down_move.iloc[i] and up_move.iloc[i] > 0:
                plus_dm.append(float(up_move.iloc[i]))
            else:
                plus_dm.append(0.0)

            if down_move.iloc[i] > up_move.iloc[i] and down_move.iloc[i] > 0:
                minus_dm.append(float(down_move.iloc[i]))
            else:
                minus_dm.append(0.0)

    tr1 = df["high"] - df["low"]
    tr2 = (df["high"] - prev_close).abs()
    tr3 = (df["low"] - prev_close).abs()

    true_range = pd.concat([tr1, tr2, tr3], axis=1).max(axis=1).tolist()
    true_range[0] = 0.0

    smoothed_tr = wilder_smooth(true_range, TIME_PERIOD)
    smoothed_plus_dm = wilder_smooth(plus_dm, TIME_PERIOD)
    smoothed_minus_dm = wilder_smooth(minus_dm, TIME_PERIOD)

    plus_di = [None] * len(df)
    minus_di = [None] * len(df)
    dx = [None] * len(df)

    for i in range(len(df)):
        if smoothed_tr[i] is None or smoothed_tr[i] == 0:
            continue

        plus_di[i] = 100 * (smoothed_plus_dm[i] / smoothed_tr[i])
        minus_di[i] = 100 * (smoothed_minus_dm[i] / smoothed_tr[i])

        denominator = plus_di[i] + minus_di[i]

        if denominator != 0:
            dx[i] = 100 * abs(plus_di[i] - minus_di[i]) / denominator

    adx = [None] * len(df)

    first_adx_index = TIME_PERIOD * 2

    if len(df) > first_adx_index:
        first_dx_values = [
            value for value in dx[TIME_PERIOD + 1:first_adx_index + 1]
            if value is not None
        ]

        if len(first_dx_values) == TIME_PERIOD:
            adx[first_adx_index] = sum(first_dx_values) / TIME_PERIOD

            for i in range(first_adx_index + 1, len(df)):
                adx[i] = (
                    (adx[i - 1] * (TIME_PERIOD - 1)) + dx[i]
                ) / TIME_PERIOD

    df["plus_di"] = plus_di
    df["minus_di"] = minus_di
    df["dx"] = dx
    df["adx"] = adx

    return df.dropna(subset=["adx"])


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


def fetch_and_store_adx(conn, cursor, symbol):
    df = fetch_prices(conn, symbol)

    if df.empty or len(df) <= TIME_PERIOD * 2:
        return 0

    df = calculate_adx(df)

    rows = [
        (
            symbol,
            INTERVAL,
            TIME_PERIOD,
            row["date"],
            round(float(row["adx"]), 4),
            round(float(row["plus_di"]), 4),
            round(float(row["minus_di"]), 4),
            round(float(row["dx"]), 4),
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
            adx,
            plus_di,
            minus_di,
            dx
        )
    VALUES %s
    ON CONFLICT (
        symbol,
        interval,
        time_period,
        date
    )
    DO UPDATE SET
        adx = EXCLUDED.adx,
        plus_di = EXCLUDED.plus_di,
        minus_di = EXCLUDED.minus_di,
        dx = EXCLUDED.dx;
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
    adx NUMERIC NOT NULL,
    plus_di NUMERIC,
    minus_di NUMERIC,
    dx NUMERIC,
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
        fetch_and_store_adx(conn, cursor, symbol)
        time.sleep(INTERVAL_PER_API)

    time.sleep(BATCH_INTERVAL)
    conn.commit()

cursor.close()
conn.close()