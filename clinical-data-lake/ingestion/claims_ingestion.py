"""
claims_ingestion.py
-------------------
Ingests Claims data (EDI 837 / CSV) into Azure Data Lake Bronze zone.
Handles healthcare claims with payer, provider, and diagnosis information.

Author  : Senior Data Engineer
Project : Clinical Data Lake — Azure & Snowflake
"""

import os
import json
import logging
import argparse
from datetime import datetime
from typing import Optional

import pandas as pd
from azure.storage.filedatalake import DataLakeServiceClient
from azure.identity import DefaultAzureCredential

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("claims_ingestion")

BRONZE_CONTAINER = "bronze"
CLAIMS_SOURCE_SYSTEM = "claims"

CLAIMS_REQUIRED_COLS = [
    "claim_id", "patient_id", "service_date",
    "payer_code", "billed_amount", "provider_id",
]

CLAIMS_PHI_FIELDS = ["patient_name", "ssn", "member_id", "group_number"]


def get_adls_client(account_name: str) -> DataLakeServiceClient:
    credential = DefaultAzureCredential()
    return DataLakeServiceClient(
        account_url=f"https://{account_name}.dfs.core.windows.net",
        credential=credential,
    )


def mask_claims_phi(df: pd.DataFrame) -> pd.DataFrame:
    import hashlib
    for col in CLAIMS_PHI_FIELDS:
        if col in df.columns:
            df[col] = df[col].apply(
                lambda x: hashlib.sha256(str(x).encode()).hexdigest()[:16]
                if pd.notna(x) else x
            )
    return df


def validate_claims(df: pd.DataFrame) -> bool:
    missing = [c for c in CLAIMS_REQUIRED_COLS if c not in df.columns]
    if missing:
        logger.error("Claims validation failed. Missing: %s", missing)
        return False

    # Business rule: billed_amount must be positive
    if "billed_amount" in df.columns:
        invalid_amounts = df[pd.to_numeric(df["billed_amount"], errors="coerce") < 0]
        if len(invalid_amounts) > 0:
            logger.warning("Found %d claims with negative billed_amount", len(invalid_amounts))

    logger.info("Claims validation passed. Rows: %d", len(df))
    return True


def upload_claims_to_bronze(
    client: DataLakeServiceClient,
    df: pd.DataFrame,
    partition_date: str,
) -> str:
    import io
    dt = datetime.strptime(partition_date, "%Y-%m-%d")
    adls_path = (
        f"{CLAIMS_SOURCE_SYSTEM}/year={dt.year}/month={dt.month:02d}/"
        f"day={dt.day:02d}/claims_{partition_date}.parquet"
    )
    buffer = io.BytesIO()
    df.to_parquet(buffer, engine="pyarrow", index=False, compression="snappy")
    buffer.seek(0)

    fs_client = client.get_file_system_client(BRONZE_CONTAINER)
    file_client = fs_client.get_file_client(adls_path)
    file_client.upload_data(buffer.read(), overwrite=True)

    logger.info("Claims uploaded: %d rows → adls://bronze/%s", len(df), adls_path)
    return adls_path


def run_claims_ingestion(
    source_path: str,
    partition_date: str,
    adls_account: str,
    file_format: str = "csv",
) -> None:
    logger.info("── Claims Ingestion Starting ──────────────────")
    logger.info("Date: %s | Format: %s", partition_date, file_format)

    # Read source
    if file_format == "csv":
        df = pd.read_csv(source_path, dtype=str)
    elif file_format == "parquet":
        df = pd.read_parquet(source_path)
    else:
        raise ValueError(f"Unsupported format: {file_format}")

    logger.info("Claims rows loaded: %d", len(df))

    if not validate_claims(df):
        raise ValueError("Claims validation failed.")

    df = mask_claims_phi(df)
    df["ingestion_date"] = partition_date
    df["source_system"] = CLAIMS_SOURCE_SYSTEM

    client = get_adls_client(adls_account)
    upload_claims_to_bronze(client, df, partition_date)

    logger.info("── Claims Ingestion Completed ─────────────────")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Claims Data Ingestion")
    parser.add_argument("--source-path",    required=True)
    parser.add_argument("--partition-date", required=True)
    parser.add_argument("--adls-account",   required=True)
    parser.add_argument("--file-format",    default="csv")
    args = parser.parse_args()

    run_claims_ingestion(
        source_path    = args.source_path,
        partition_date = args.partition_date,
        adls_account   = args.adls_account,
        file_format    = args.file_format,
    )
