"""BritMart ETL: raw orders in, clean Parquet out.

Two ways to run it, chosen by environment variables:
  * local mode (no DATABASE_URL): reads data/orders_raw.csv, writes data/cleansed/
  * lake mode (DATABASE_URL and S3_ENDPOINT set): reads the raw_orders table
    from Postgres, writes Parquet to the MinIO bucket britmart-lake/cleansed/orders/
"""
import os
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

DATA_DIR = os.getenv("DATA_DIR", "data")
DATABASE_URL = os.getenv("DATABASE_URL")
S3_ENDPOINT = os.getenv("S3_ENDPOINT")
BUCKET = os.getenv("BUCKET", "britmart-lake")


def extract():
    if DATABASE_URL:
        from sqlalchemy import create_engine
        print("Extract: reading raw_orders from Postgres")
        return pd.read_sql("SELECT * FROM raw_orders", create_engine(DATABASE_URL))
    print(f"Extract: reading {DATA_DIR}/orders_raw.csv")
    return pd.read_csv(f"{DATA_DIR}/orders_raw.csv", dtype=str)


def transform(raw):
    df = raw.copy()
    df["order_id"] = pd.to_numeric(df["order_id"], errors="coerce")
    df["customer_id"] = pd.to_numeric(df["customer_id"], errors="coerce")
    df["amount_gbp"] = pd.to_numeric(df["amount_gbp"], errors="coerce")
    df["order_date"] = pd.to_datetime(df["order_date"], format="mixed", dayfirst=True, errors="coerce").dt.date
    df["city"] = df["city"].str.strip().str.title()
    df = df.drop_duplicates(subset="order_id")
    valid = df["customer_id"].notna() & df["amount_gbp"].notna() & df["order_date"].notna()
    clean = df[valid].astype({"order_id": "int64", "customer_id": "int64"})
    print(f"Transform: {len(raw)} raw rows, {len(clean)} clean, {len(raw) - len(clean)} rejected or duplicated")
    return clean


def load(clean):
    table = pa.Table.from_pandas(clean.assign(order_date=clean["order_date"].astype(str)), preserve_index=False)
    if S3_ENDPOINT:
        from pyarrow import fs
        s3 = fs.S3FileSystem(endpoint_override=S3_ENDPOINT, scheme="http",
                             access_key=os.getenv("S3_ACCESS_KEY"), secret_key=os.getenv("S3_SECRET_KEY"),
                             allow_bucket_creation=True)
        s3.create_dir(BUCKET)
        target, filesystem = f"{BUCKET}/cleansed/orders", s3
    else:
        target, filesystem = f"{DATA_DIR}/cleansed/orders", None
    pq.write_to_dataset(table, root_path=target, partition_cols=["order_date"], filesystem=filesystem,
                        existing_data_behavior="delete_matching")
    print(f"Load: wrote Parquet partitioned by order_date to {target}")


if __name__ == "__main__":
    load(transform(extract()))
