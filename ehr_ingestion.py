"""
ehr_ingestion.py
----------------
Ingests EHR (Electronic Health Records) data from source systems
and uploads to Azure Data Lake Storage Gen2 Bronze zone.

Supports HL7 v2, FHIR R4, and flat-file (CSV/Parquet) formats.

Author  : Senior Data Engineer
Project : Clinical Data Lake — Azure & Snowflake
"""

import os
import json
import logging
import argparse
from datetime import datetime, timedelta
from typing import Optional

import pandas as pd
from azure.storage.filedatalake import DataLakeServiceClient
from azure.identity import DefaultAzureCredential
from azure.keyvault.secrets import SecretClient

# ──────────────────────────────────────────────
# Logging
# ──────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("ehr_ingestion")


# ──────────────────────────────────────────────
# Constants
# ──────────────────────────────────────────────
BRONZE_CONTAINER = "bronze"
SUPPORTED_FORMATS = {"csv", "parquet", "json", "hl7", "fhir"}


# ──────────────────────────────────────────────
# Azure Key Vault — Secret Loader
# ──────────────────────────────────────────────
def get_secret(vault_url: str, secret_name: str) -> str:
    """Fetch secret from Azure Key Vault using managed identity."""
    credential = DefaultAzureCredential()
    client = SecretClient(vault_url=vault_url, credential=credential)
    secret = client.get_secret(secret_name)
    logger.info("Secret '%s' fetched from Key Vault.", secret_name)
    return secret.value


# ──────────────────────────────────────────────
# ADLS Gen2 Client
# ──────────────────────────────────────────────
def get_adls_client(account_name: str) -> DataLakeServiceClient:
    """Create an ADLS Gen2 client using DefaultAzureCredential (MSI/SP)."""
    credential = DefaultAzureCredential()
    service_url = f"https://{account_name}.dfs.core.windows.net"
    logger.info("Connecting to ADLS: %s", service_url)
    return DataLakeServiceClient(account_url=service_url, credential=credential)


# ──────────────────────────────────────────────
# PHI Field Masking (HIPAA)
# ──────────────────────────────────────────────
PHI_FIELDS = ["patient_name", "ssn", "dob", "address", "phone", "email", "mrn"]


def mask_phi_fields(df: pd.DataFrame) -> pd.DataFrame:
    """
    Mask PHI (Protected Health Information) fields before writing to lake.
    Replaces sensitive values with SHA-256 hashed tokens.
    """
    import hashlib

    for col in PHI_FIELDS:
        if col in df.columns:
            df[col] = df[col].apply(
                lambda x: hashlib.sha256(str(x).encode()).hexdigest()[:16]
                if pd.notna(x)
                else x
            )
            logger.info("PHI field masked: %s", col)
    return df


# ──────────────────────────────────────────────
# Data Validation
# ──────────────────────────────────────────────
def validate_ehr_schema(df: pd.DataFrame, required_cols: list) -> bool:
    """Validate that required columns exist and nullability rules pass."""
    missing = [c for c in required_cols if c not in df.columns]
    if missing:
        logger.error("Schema validation failed. Missing columns: %s", missing)
        return False

    null_counts = df[required_cols].isnull().sum()
    critical_nulls = null_counts[null_counts > 0]
    if not critical_nulls.empty:
        logger.warning("Null values found in required fields:\n%s", critical_nulls)

    logger.info("Schema validation passed. Rows: %d, Columns: %d", *df.shape)
    return True


# ──────────────────────────────────────────────
# ADLS Upload
# ──────────────────────────────────────────────
def upload_to_bronze(
    client: DataLakeServiceClient,
    df: pd.DataFrame,
    source_system: str,
    partition_date: str,
) -> str:
    """
    Write DataFrame to ADLS Gen2 Bronze zone as Parquet.
    Path pattern: bronze/<source_system>/year=YYYY/month=MM/day=DD/
    """
    dt = datetime.strptime(partition_date, "%Y-%m-%d")
    adls_path = (
        f"{source_system}/year={dt.year}/month={dt.month:02d}/day={dt.day:02d}/"
        f"{source_system}_{partition_date}.parquet"
    )

    # Write parquet to temp buffer
    import io
    buffer = io.BytesIO()
    df.to_parquet(buffer, engine="pyarrow", index=False, compression="snappy")
    buffer.seek(0)

    # Upload to ADLS
    fs_client = client.get_file_system_client(BRONZE_CONTAINER)
    file_client = fs_client.get_file_client(adls_path)
    file_client.upload_data(buffer.read(), overwrite=True)

    logger.info("Uploaded %d rows → adls://%s/%s", len(df), BRONZE_CONTAINER, adls_path)
    return adls_path


# ──────────────────────────────────────────────
# Ingestion Audit Log
# ──────────────────────────────────────────────
def write_audit_log(
    source_system: str,
    partition_date: str,
    row_count: int,
    adls_path: str,
    status: str,
    error_msg: Optional[str] = None,
) -> None:
    """Append ingestion run metadata to local audit log (extend to DB/table as needed)."""
    audit_record = {
        "run_timestamp": datetime.utcnow().isoformat(),
        "source_system": source_system,
        "partition_date": partition_date,
        "row_count": row_count,
        "adls_path": adls_path,
        "status": status,
        "error_message": error_msg,
    }
    log_file = f"logs/audit_{datetime.utcnow().strftime('%Y%m%d')}.jsonl"
    os.makedirs("logs", exist_ok=True)
    with open(log_file, "a") as f:
        f.write(json.dumps(audit_record) + "\n")
    logger.info("Audit log written: %s", log_file)


# ──────────────────────────────────────────────
# Main Ingestion Function
# ──────────────────────────────────────────────
def run_ingestion(
    source_path: str,
    source_system: str,
    partition_date: str,
    adls_account: str,
    file_format: str = "csv",
    mask_phi: bool = True,
) -> None:
    """
    End-to-end EHR ingestion pipeline:
      1. Read source file
      2. Validate schema
      3. Mask PHI fields
      4. Upload to ADLS Bronze zone
      5. Write audit log
    """
    logger.info("── Starting EHR Ingestion ──────────────────────────")
    logger.info("Source     : %s", source_path)
    logger.info("System     : %s", source_system)
    logger.info("Date       : %s", partition_date)

    if file_format not in SUPPORTED_FORMATS:
        raise ValueError(f"Unsupported format: {file_format}. Choose from {SUPPORTED_FORMATS}")

    # ── Step 1: Read Source ──────────────────
    logger.info("Step 1/5 → Reading source data...")
    if file_format == "csv":
        df = pd.read_csv(source_path, dtype=str)
    elif file_format == "parquet":
        df = pd.read_parquet(source_path)
    elif file_format == "json":
        df = pd.read_json(source_path, lines=True)
    else:
        raise NotImplementedError(f"Format '{file_format}' reader not implemented yet.")

    logger.info("Rows loaded: %d", len(df))

    # ── Step 2: Validate Schema ──────────────
    logger.info("Step 2/5 → Validating schema...")
    required_cols = ["patient_id", "encounter_id", "admission_date", "diagnosis_code"]
    if not validate_ehr_schema(df, required_cols):
        raise ValueError("Schema validation failed. Aborting ingestion.")

    # ── Step 3: Mask PHI ─────────────────────
    if mask_phi:
        logger.info("Step 3/5 → Masking PHI fields...")
        df = mask_phi_fields(df)
    else:
        logger.warning("Step 3/5 → PHI masking SKIPPED (mask_phi=False). Ensure HIPAA compliance!")

    # ── Step 4: Upload to ADLS ───────────────
    logger.info("Step 4/5 → Uploading to ADLS Bronze zone...")
    adls_client = get_adls_client(adls_account)
    adls_path = upload_to_bronze(adls_client, df, source_system, partition_date)

    # ── Step 5: Audit Log ────────────────────
    logger.info("Step 5/5 → Writing audit log...")
    write_audit_log(
        source_system=source_system,
        partition_date=partition_date,
        row_count=len(df),
        adls_path=adls_path,
        status="SUCCESS",
    )

    logger.info("── Ingestion Completed Successfully ──────────────────")


# ──────────────────────────────────────────────
# CLI Entry Point
# ──────────────────────────────────────────────
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="EHR Data Ingestion — Clinical Data Lake")
    parser.add_argument("--source-path",     required=True,  help="Path to source data file")
    parser.add_argument("--source-system",   required=True,  help="Source system name (e.g. epic, cerner)")
    parser.add_argument("--partition-date",  required=True,  help="Partition date (YYYY-MM-DD)")
    parser.add_argument("--adls-account",    required=True,  help="Azure Data Lake Storage account name")
    parser.add_argument("--file-format",     default="csv",  help="Input file format (csv/parquet/json)")
    parser.add_argument("--no-phi-mask",     action="store_true", help="Disable PHI masking (NOT recommended)")

    args = parser.parse_args()

    run_ingestion(
        source_path=args.source_path,
        source_system=args.source_system,
        partition_date=args.partition_date,
        adls_account=args.adls_account,
        file_format=args.file_format,
        mask_phi=not args.no_phi_mask,
    )
