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
    value = os.getenv(name)
    if not value:
        raise SystemExit(f"Missing env var: {name}")
    return value


DST_HOST = need("DB_HOST_MAIN")
DST_PORT = os.getenv("DB_PORT_MAIN", "5432")
DST_DB = need("DB_NAME_MAIN")
DST_USER = need("DB_USER_MAIN")
DST_PASS = need("DB_PASS_MAIN")

BATCH_SIZE_MAIN = int(need("BATCH_SIZE_MAIN"))
BATCH_INTERVAL = float(need("BATCH_INTERVAL"))
INTERVAL_PER_API = float(need("INTERVAL_PER_API"))


TARGET_SCHEMA = "FIN_IND"
TARGET_TABLE = "ad_data"

SOURCE_TABLE = "daily_adjusted_data"

INTERVAL = "daily"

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
        close::numeric AS close,
        volume::numeric AS volume
    FROM {source_table}
    WHERE symbol = %s
      AND high IS NOT NULL
      AND low IS NOT NULL
      AND close IS NOT NULL
      AND volume IS NOT NULL
    ORDER BY date ASC;
    """

    return pd.read_sql(
        query,
        conn,
        params=(symbol,)
    )


# ============================================================
# ACCUMULATION / DISTRIBUTION LINE
#
# CLV =
# ((close - low) - (high - close))
# /
# (high - low)
#
# AD = previous_ad + (CLV * volume)
# ============================================================

def calculate_ad(df):

    df = df.copy()

    df = df.sort_values(
        "date"
    ).reset_index(drop=True)

    high = df["high"].astype(float)
    low = df["low"].astype(float)
    close = df["close"].astype(float)
    volume = df["volume"].astype(float)

    high_low_diff = high - low

    clv = pd.Series(0.0, index=df.index)

    valid = high_low_diff != 0

    clv.loc[valid] = (
        (
            (close[valid] - low[valid])
            -
            (high[valid] - close[valid])
        )
        /
        high_low_diff[valid]
    )

    money_flow_volume = clv * volume

    df["ad"] = money_flow_volume.cumsum()

    return df.dropna(subset=["ad"])


def delete_existing_rows(cursor, symbol):

    if not DELETE_EXISTING_ROWS:
        return

    cursor.execute(
        f"""
        DELETE FROM {schema}.{table}
        WHERE symbol = %s
          AND interval = %s;
        """,
        (
            symbol,
            INTERVAL,
        ),
    )


def fetch_and_store_ad(
    conn,
    cursor,
    symbol
):

    df = fetch_prices(conn, symbol)

    if df.empty:
        return 0

    df = calculate_ad(df)

    rows = [
        (
            symbol,
            INTERVAL,
            row["date"],
            round(
                float(row["ad"]),
                4
            ),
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
            date,
            ad
        )
    VALUES %s
    ON CONFLICT (
        symbol,
        interval,
        date
    )
    DO UPDATE SET
        ad = EXCLUDED.ad;
    """

    delete_existing_rows(
        cursor,
        symbol
    )

    execute_values(
        cursor,
        insert_statement,
        rows,
        page_size=1000
    )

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

schema = safe_identifier(
    TARGET_SCHEMA
)

table = safe_identifier(
    TARGET_TABLE
)

source_table = safe_identifier(
    SOURCE_TABLE
)

cursor.execute(
    f"""
    CREATE SCHEMA IF NOT EXISTS {schema};
    """
)

cursor.execute(f"""
CREATE TABLE IF NOT EXISTS {schema}.{table} (

    id SERIAL PRIMARY KEY,

    symbol VARCHAR(10) NOT NULL,

    interval VARCHAR(20) NOT NULL,

    date DATE NOT NULL,

    ad NUMERIC NOT NULL,

    UNIQUE (
        symbol,
        interval,
        date
    )
);
""")

conn.commit()


for i in range(
    0,
    len(STOCK_SYMBOLS),
    BATCH_SIZE_MAIN
):

    batch_symbols = STOCK_SYMBOLS[
        i:i + BATCH_SIZE_MAIN
    ]

    for symbol in batch_symbols:

        fetch_and_store_ad(
            conn,
            cursor,
            symbol
        )

        time.sleep(
            INTERVAL_PER_API
        )

    time.sleep(
        BATCH_INTERVAL
    )

    conn.commit()


cursor.close()
conn.close()