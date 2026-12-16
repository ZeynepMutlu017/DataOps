import io
import os
from sqlalchemy import create_engine, text
import boto3
import pandas as pd

PRICE_COLUMNS = ["mrp", "cp", "discount", "sp"]

def keep_letters_and_digits(value):
    if pd.isna(value):
        return value

    result = ""
    for ch in value:
        if ch.isalnum():          
            result = result + ch  
    return result

def keep_letters_and_spaces(value):
    if pd.isna(value):
        return value

    result = ""
    for ch in value:
        if ch.isalpha() or ch == " ":  
            result = result + ch       
    return result.strip()

def to_price(value):
    if pd.isna(value):
        return None
    try:
        return float(value.replace("$", ""))
    except ValueError:
        return None

def read_csv_from_s3():
    s3 = boto3.client(
        "s3",
        endpoint_url=os.environ["S3_ENDPOINT_URL"],
        aws_access_key_id=os.environ["S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["S3_SECRET_KEY"],
        region_name="us-east-1",
    )
    response = s3.get_object(Bucket="dataops-bronze",
                             Key="raw/dirty_store_transactions.csv")
    content = response["Body"].read()
    return pd.read_csv(io.BytesIO(content), dtype=str, keep_default_na=False)

def make_engine(database):
    user = os.environ["PG_USER"]
    password = os.environ["PG_PASSWORD"]
    host = os.environ["PG_HOST"]
    port = os.environ["PG_PORT"]
    return create_engine(f"postgresql+psycopg://{user}:{password}@{host}:{port}/{database}")


def create_database_if_missing():
    engine = make_engine("postgres").execution_options(isolation_level="AUTOCOMMIT")
    with engine.connect() as conn:
        exists = conn.execute(
            text("SELECT 1 FROM pg_database WHERE datname = 'traindb'")).scalar()
        if not exists:
            conn.execute(text("CREATE DATABASE traindb"))
            print("traindb created")


def load_to_postgres(df):
    engine = make_engine("traindb")
    with engine.begin() as conn:
        df.to_sql("clean_data_transactions", conn, schema="public",
                  if_exists="replace", index=False)
    print(len(df), "rows loaded")


def clean(raw: pd.DataFrame) -> pd.DataFrame:
    df = raw.copy()

    df.columns = [c.strip().lower() for c in df.columns]

    for col in df.columns:
        df[col] = df[col].astype("string").str.strip()
        df[col] = df[col].replace({"": pd.NA})

    df["store_id"] = df["store_id"].apply(keep_letters_and_digits)
    df["product_id"] = df["product_id"].apply(keep_letters_and_digits)
    df["store_location"] = df["store_location"].apply(keep_letters_and_spaces)

    for col in PRICE_COLUMNS:
        df[col] = df[col].apply(to_price).astype("float64")

    df["date"] = pd.to_datetime(df["date"], errors="coerce").dt.date

    df["sp"] = df["sp"].fillna(df["mrp"] - df["discount"])
    df["discount"] = df["discount"].fillna(df["mrp"] - df["sp"])
    df["mrp"] = df["mrp"].fillna(df["sp"] + df["discount"])
    df["product_category"] = df["product_category"].fillna("Unknown")
    df["store_location"] = df["store_location"].fillna("Unknown")

    df = df.dropna(subset=["store_id", "product_id", "date", "sp"])
    df = df[df["sp"] > 0]

    df = df.drop_duplicates()

    return df.reset_index(drop=True)

if __name__ == "__main__":
    raw = read_csv_from_s3()
    cleaned = clean(raw)
    print(len(raw), "->", len(cleaned))
    create_database_if_missing()
    load_to_postgres(cleaned)

