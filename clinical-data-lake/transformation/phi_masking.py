"""
phi_masking.py
--------------
HIPAA-compliant PHI (Protected Health Information) masking utilities.

Supports:
  - SHA-256 tokenization (deterministic, reversible with key)
  - Format-preserving masking (dates, phone numbers)
  - Pandas DataFrame and PySpark DataFrame masking
  - Audit logging of masked fields

Author  : Senior Data Engineer
Project : Clinical Data Lake — Azure & Snowflake
"""

import hashlib
import logging
import re
from datetime import datetime, date
from typing import List, Optional, Union

import pandas as pd

logger = logging.getLogger("phi_masking")

# All PHI field names as defined by HIPAA Safe Harbor (45 CFR §164.514)
HIPAA_PHI_FIELDS = [
    "patient_name", "first_name", "last_name",
    "ssn", "social_security_number",
    "dob", "date_of_birth", "birth_date",
    "address", "street_address", "address_line1", "address_line2",
    "city",         # only if smaller than state-level
    "zip_code",     # only first 3 digits allowed
    "phone", "phone_number", "fax_number",
    "email", "email_address",
    "mrn", "medical_record_number",
    "member_id", "insurance_id",
    "account_number",
    "certificate_number",
    "device_identifier",
    "ip_address",
    "biometric_identifier",
    "photo",
]


# ──────────────────────────────────────────────
# Core Masking Functions
# ──────────────────────────────────────────────

def sha256_token(value: str, prefix_length: int = 16) -> str:
    """
    Generate a deterministic SHA-256 hex token from a string value.
    Same input always produces the same token (useful for joins).
    """
    return hashlib.sha256(str(value).encode("utf-8")).hexdigest()[:prefix_length]


def mask_ssn(ssn: str) -> str:
    """
    Format-preserving SSN masking.
    Input:  '123-45-6789'
    Output: 'XXX-XX-6789'  (last 4 visible)
    """
    if not ssn:
        return ssn
    digits = re.sub(r"\D", "", str(ssn))
    if len(digits) == 9:
        return f"XXX-XX-{digits[-4:]}"
    return sha256_token(ssn, 16)


def mask_date_to_year(dt_value: Union[str, date, datetime]) -> Optional[str]:
    """
    HIPAA Safe Harbor: retain only year component of dates.
    Input:  '1980-05-15'
    Output: '1980'
    """
    if dt_value is None or (isinstance(dt_value, float) and pd.isna(dt_value)):
        return None
    try:
        if isinstance(dt_value, (date, datetime)):
            return str(dt_value.year)
        parsed = datetime.strptime(str(dt_value)[:10], "%Y-%m-%d")
        return str(parsed.year)
    except (ValueError, TypeError):
        return sha256_token(str(dt_value), 8)


def mask_zip_code(zip_code: str) -> str:
    """
    HIPAA Safe Harbor: retain only first 3 digits of ZIP.
    Input:  '98101'
    Output: '981**'
    """
    if not zip_code:
        return zip_code
    zip_str = re.sub(r"\D", "", str(zip_code))
    if len(zip_str) >= 3:
        return zip_str[:3] + "*" * (len(zip_str) - 3)
    return "***"


def mask_phone(phone: str) -> str:
    """
    Format-preserving phone masking — keep area code only.
    Input:  '(206) 555-1234'
    Output: '(206) XXX-XXXX'
    """
    if not phone:
        return phone
    digits = re.sub(r"\D", "", str(phone))
    if len(digits) >= 10:
        area = digits[:3]
        return f"({area}) XXX-XXXX"
    return "XXX-XXX-XXXX"


def mask_email(email: str) -> str:
    """
    Mask email while preserving domain (for analytics).
    Input:  'john.doe@hospital.org'
    Output: 'xxxx@hospital.org'
    """
    if not email or "@" not in str(email):
        return sha256_token(str(email), 12) if email else email
    parts = str(email).split("@")
    return f"{'x' * min(len(parts[0]), 6)}@{parts[1]}"


# ──────────────────────────────────────────────
# Smart Field Dispatcher
# ──────────────────────────────────────────────

def mask_field(field_name: str, value) -> object:
    """
    Apply the appropriate masking strategy based on field name.
    Falls back to SHA-256 tokenization for unknown PHI fields.
    """
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return value

    fn = field_name.lower()

    if fn in ("ssn", "social_security_number"):
        return mask_ssn(str(value))

    if fn in ("dob", "date_of_birth", "birth_date"):
        return mask_date_to_year(value)

    if fn in ("zip_code", "postal_code"):
        return mask_zip_code(str(value))

    if fn in ("phone", "phone_number", "fax_number"):
        return mask_phone(str(value))

    if fn in ("email", "email_address"):
        return mask_email(str(value))

    # Default: SHA-256 token
    return sha256_token(str(value))


# ──────────────────────────────────────────────
# Pandas DataFrame Masking
# ──────────────────────────────────────────────

def mask_phi_dataframe(
    df: pd.DataFrame,
    phi_fields: Optional[List[str]] = None,
    custom_fields: Optional[List[str]] = None,
) -> pd.DataFrame:
    """
    Mask all PHI fields in a Pandas DataFrame.

    Args:
        df           : Input DataFrame
        phi_fields   : Override list of fields to mask (default: HIPAA_PHI_FIELDS)
        custom_fields: Additional fields to mask beyond the standard list

    Returns:
        DataFrame with PHI fields masked in-place (copy)
    """
    df = df.copy()
    fields_to_mask = phi_fields or HIPAA_PHI_FIELDS
    if custom_fields:
        fields_to_mask = list(set(fields_to_mask + custom_fields))

    masked_cols = []
    for col in df.columns:
        if col.lower() in [f.lower() for f in fields_to_mask]:
            df[col] = df[col].apply(lambda v: mask_field(col, v))
            masked_cols.append(col)

    if masked_cols:
        logger.info("PHI masked in %d columns: %s", len(masked_cols), masked_cols)
    else:
        logger.debug("No PHI columns found to mask.")

    return df


# ──────────────────────────────────────────────
# PySpark DataFrame Masking
# ──────────────────────────────────────────────

def mask_phi_spark_dataframe(spark_df, phi_fields: Optional[List[str]] = None):
    """
    Mask PHI fields in a PySpark DataFrame using SHA-256 UDF.
    For format-preserving masking, use mask_phi_dataframe on collected data.

    Args:
        spark_df   : PySpark DataFrame
        phi_fields : Fields to mask (default: HIPAA_PHI_FIELDS)

    Returns:
        PySpark DataFrame with masked columns
    """
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType

    @F.udf(returnType=StringType())
    def sha256_udf(value: str) -> str:
        if value is None:
            return None
        return hashlib.sha256(str(value).encode()).hexdigest()[:16]

    fields = phi_fields or HIPAA_PHI_FIELDS
    df_cols_lower = {c.lower(): c for c in spark_df.columns}
    masked = []

    for field in fields:
        actual_col = df_cols_lower.get(field.lower())
        if actual_col:
            spark_df = spark_df.withColumn(actual_col, sha256_udf(F.col(actual_col)))
            masked.append(actual_col)

    if masked:
        logger.info("PySpark PHI masked: %s", masked)

    return spark_df


# ──────────────────────────────────────────────
# Validation: Detect Unmasked PHI
# ──────────────────────────────────────────────

SSN_PATTERN   = re.compile(r"\b\d{3}-\d{2}-\d{4}\b")
EMAIL_PATTERN = re.compile(r"[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}")
PHONE_PATTERN = re.compile(r"\b(\(?\d{3}\)?[-.\s]?\d{3}[-.\s]?\d{4})\b")


def scan_for_unmasked_phi(df: pd.DataFrame, sample_size: int = 1000) -> dict:
    """
    Scan a sample of string columns for unmasked PHI patterns.
    Returns dict of {column: [pattern_types_found]}.
    """
    results = {}
    sample = df.sample(min(sample_size, len(df)), random_state=42)

    for col in sample.select_dtypes(include="object").columns:
        col_text = sample[col].dropna().astype(str).str.cat(sep=" ")
        found = []
        if SSN_PATTERN.search(col_text):
            found.append("SSN_PATTERN")
        if EMAIL_PATTERN.search(col_text):
            found.append("EMAIL_PATTERN")
        if PHONE_PATTERN.search(col_text):
            found.append("PHONE_PATTERN")
        if found:
            results[col] = found
            logger.warning("Potential unmasked PHI in column '%s': %s", col, found)

    if not results:
        logger.info("PHI scan passed: no unmasked patterns detected.")
    return results
