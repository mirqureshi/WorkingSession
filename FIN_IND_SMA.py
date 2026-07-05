import os
import re
import pandas as pd
import psycopg2

from pathlib import Path
from dotenv import load_dotenv
from psycopg2.extras import execute_values


# ============================================================
# LOAD ENV
# ============================================================

load_dotenv(Path(__file__).with_name(".env"))


def need(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise SystemExit(f"Missing env var: {name}")
    return value


DB_HOST = need("DB_HOST_MAIN")
DB_PORT = int(os.getenv("DB_PORT_MAIN", "5432"))
DB_NAME = need("DB_NAME_MAIN")
DB_USER = need("DB_USER_MAIN")
DB_PASS = need("DB_PASS_MAIN")


# ============================================================
# SETTINGS
# ============================================================

TARGET_SCHEMA = "FIN_IND"
TARGET_TABLE = "sma_data"

SOURCE_TABLE = "daily_adjusted_data"

# IMPORTANT:
# matches Alpha Vantage best
SOURCE_COLUMN = "adjusted_close"

TIME_PERIOD = 20

SYMBOLS = ["IBM"]

RUN_DAILY = True
RUN_WEEKLY = False


# ============================================================
# HELPERS
# ============================================================

def safe_identifier(name: str) -> str:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
        raise ValueError(f"Invalid SQL identifier: {name}")
    return name


def calculate_sma_like_api(df: pd.DataFrame, price_col: str, period: int):
    """
    SMA matching Alpha Vantage style

    SMA = average of previous N prices
    """

    return (
        df[price_col]
        .astype(float)
        .rolling(window=period)
        .mean()
    )


def create_schema_and_table(cur):
    schema = safe_identifier(TARGET_SCHEMA)
    table = safe_identifier(TARGET_TABLE)

    cur.execute(f"""
    CREATE SCHEMA IF NOT EXISTS {schema};
    """)

    cur.execute(f"""
    CREATE TABLE IF NOT EXISTS {schema}.{table} (
        id SERIAL PRIMARY KEY,
        symbol VARCHAR(10) NOT NULL,
        interval VARCHAR(20) NOT NULL,
        time_period INTEGER NOT NULL,
        series_type VARCHAR(20) NOT NULL,
        date DATE NOT NULL,
        sma NUMERIC NOT NULL,

        UNIQUE (
            symbol,
            interval,
            time_period,
            series_type,
            date
        )
    );
    """)


def fetch_daily_data(conn, symbol: str):
    source_table = safe_identifier(SOURCE_TABLE)
    source_column = safe_identifier(SOURCE_COLUMN)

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

    return pd.read_sql(query, conn, params=(symbol,))


def upsert_sma(cur, rows):
    schema = safe_identifier(TARGET_SCHEMA)
    table = safe_identifier(TARGET_TABLE)

    sql = f"""
    INSERT INTO {schema}.{table}
        (
            symbol,
            interval,
            time_period,
            series_type,
            date,
            sma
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
        sma = EXCLUDED.sma;
    """

    execute_values(cur, sql, rows, page_size=1000)


def process_symbol_interval(conn, cur, symbol: str, interval_label: str):

    if interval_label != "daily":
        raise ValueError("Only daily supported right now")

    df = fetch_daily_data(conn, symbol)

    if df.empty:
        print(f"{symbol}: no source data")
        return 0

    if len(df) < TIME_PERIOD:
        print(
            f"{symbol}: only {len(df)} rows, "
            f"need {TIME_PERIOD}"
        )
        return 0

    df["sma"] = calculate_sma_like_api(
        df,
        "price",
        TIME_PERIOD
    )

    df = df.dropna(subset=["sma"])

    rows = [
        (
            row["symbol"],
            interval_label,
            TIME_PERIOD,
            SOURCE_COLUMN,
            row["date"],
            round(float(row["sma"]), 4),
        )
        for _, row in df.iterrows()
    ]

    if not rows:
        return 0

    upsert_sma(cur, rows)

    return len(rows)


# ============================================================
# MAIN
# ============================================================

def main():

    conn = psycopg2.connect(
        host=DB_HOST,
        port=DB_PORT,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASS,
        sslmode="require",
    )

    cur = conn.cursor()

    create_schema_and_table(cur)

    conn.commit()

    total_rows = 0

    for symbol in SYMBOLS:

        if RUN_DAILY:

            count = process_symbol_interval(
                conn,
                cur,
                symbol,
                "daily"
            )

            conn.commit()

            total_rows += count

            print(
                f"{symbol} daily SMA({TIME_PERIOD}): "
                f"{count} rows"
            )

    cur.close()
    conn.close()

    print(
        f"Done. Total SMA rows inserted/updated: "
        f"{total_rows}"
    )


if __name__ == "__main__":
    main()