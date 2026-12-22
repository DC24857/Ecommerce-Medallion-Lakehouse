#!/usr/bin/env python3
"""
Load Bronze Parquet files into PostgreSQL.

Reads the single Parquet files produced by scripts/generate_bronze_data.py
and appends them to the bronze tables created by scripts/init_bronze_tables.sql.

Rows are inserted with explicit column names (INSERT via pandas.to_sql),
so column order differences between the Parquet files and the tables
do not matter.

Environment variables:
  BRONZE_OUTPUT_DIR  Parquet root dir   (default: /opt/airflow/data/bronze)
  DB_HOST            PostgreSQL host    (default: postgres)
  DB_PORT            PostgreSQL port    (default: 5432)
  DB_NAME            database name      (default: ecommerce_dw)
  DB_USER            user               (default: airflow)
  DB_PASSWORD        password           (default: airflow)
"""

import json
import os
import sys

import numpy as np
import pandas as pd
from sqlalchemy import create_engine

# table name -> path relative to BRONZE_OUTPUT_DIR (matches the generator layout)
TABLE_FILES = {
    "users": "users/users.parquet",
    "products": "products/products.parquet",
    "orders": "orders/orders.parquet",
    "order_items": "orders/order_items.parquet",
    "inventory": "inventory/inventory.parquet",
}


def prepare(df: pd.DataFrame) -> pd.DataFrame:
    """Make object columns PostgreSQL-compatible.

    - dict values (Parquet structs) -> JSON strings for JSONB columns
    - numpy arrays (how pandas 3 materializes Parquet list columns) ->
      Python lists, which psycopg2 adapts to SQL arrays (it cannot adapt
      ndarray directly)
    """
    df = df.copy()

    def convert(value):
        if isinstance(value, dict):
            return json.dumps(value)
        if isinstance(value, np.ndarray):
            return value.tolist()
        return value

    for col in df.columns:
        if df[col].dtype != object:
            continue
        sample = df[col].dropna().head(20)
        if sample.map(lambda v: isinstance(v, (dict, np.ndarray))).any():
            df[col] = df[col].map(convert)
    return df


def main() -> None:
    bronze_path = os.getenv("BRONZE_OUTPUT_DIR", "/opt/airflow/data/bronze")
    url = (
        "postgresql+psycopg2://"
        f"{os.getenv('DB_USER', 'airflow')}:{os.getenv('DB_PASSWORD', 'airflow')}"
        f"@{os.getenv('DB_HOST', 'postgres')}:{os.getenv('DB_PORT', '5432')}"
        f"/{os.getenv('DB_NAME', 'ecommerce_dw')}"
    )
    engine = create_engine(url)

    loaded = 0
    for table, rel_path in TABLE_FILES.items():
        parquet_path = os.path.join(bronze_path, rel_path)
        if not os.path.exists(parquet_path):
            print(f"SKIP bronze.{table}: {parquet_path} not found")
            continue
        df = prepare(pd.read_parquet(parquet_path))
        print(f"Loading {len(df)} rows into bronze.{table} ...")
        df.to_sql(
            table,
            engine,
            schema="bronze",
            if_exists="append",
            index=False,
            method="multi",
            chunksize=500,
        )
        print(f"Loaded bronze.{table}")
        loaded += 1

    if loaded == 0:
        sys.exit("No Parquet files found. Run scripts/generate_bronze_data.py first.")
    print(f"All bronze tables loaded ({loaded}/{len(TABLE_FILES)}).")


if __name__ == "__main__":
    main()
