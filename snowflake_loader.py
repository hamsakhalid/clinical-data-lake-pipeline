"""
snowflake_loader.py
-------------------
Loads Gold-layer data from Azure Data Lake into Snowflake data warehouse.

Features:
  - Snowflake COPY INTO from Azure Blob/ADLS external stage
  - MERGE (upsert) for incremental loads
  - Auto schema creation and table management
  - Query performance optimization (clustering, partitioning)
  - Connection pooling with retry logic

Author  : Senior Data Engineer
Project : Clinical Data Lake — Azure & Snowflake
"""

import logging
import time
from typing import Optional
from contextlib import contextmanager

import snowflake.connector
from snowflake.connector import DictCursor
from snowflake.connector.errors import DatabaseError, ProgrammingError

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger("snowflake_loader")


# ──────────────────────────────────────────────
# Snowflake Connection Config
# ──────────────────────────────────────────────
class SnowflakeConfig:
    """Snowflake connection parameters. Load from env / Key Vault in production."""

    def __init__(
        self,
        account: str,
        user: str,
        password: str,
        warehouse: str,
        database: str,
        schema: str,
        role: str = "SYSADMIN",
    ):
        self.account   = account
        self.user      = user
        self.password  = password
        self.warehouse = warehouse
        self.database  = database
        self.schema    = schema
        self.role      = role

    @classmethod
    def from_env(cls) -> "SnowflakeConfig":
        """Load config from environment variables."""
        import os
        return cls(
            account   = os.environ["SNOWFLAKE_ACCOUNT"],
            user      = os.environ["SNOWFLAKE_USER"],
            password  = os.environ["SNOWFLAKE_PASSWORD"],
            warehouse = os.environ.get("SNOWFLAKE_WAREHOUSE", "CLINICAL_WH"),
            database  = os.environ.get("SNOWFLAKE_DATABASE", "CLINICAL_DB"),
            schema    = os.environ.get("SNOWFLAKE_SCHEMA", "ANALYTICS"),
            role      = os.environ.get("SNOWFLAKE_ROLE", "DATA_ENGINEER"),
        )


# ──────────────────────────────────────────────
# Connection Manager
# ──────────────────────────────────────────────
@contextmanager
def snowflake_connection(config: SnowflakeConfig, max_retries: int = 3):
    """Context manager for Snowflake connections with retry logic."""
    conn = None
    for attempt in range(1, max_retries + 1):
        try:
            conn = snowflake.connector.connect(
                account   = config.account,
                user      = config.user,
                password  = config.password,
                warehouse = config.warehouse,
                database  = config.database,
                schema    = config.schema,
                role      = config.role,
                session_parameters={
                    "QUERY_TAG": "clinical_data_lake_etl",
                    "TIMEZONE": "UTC",
                },
            )
            logger.info("Snowflake connection established (attempt %d/%d)", attempt, max_retries)
            break
        except DatabaseError as e:
            logger.warning("Connection attempt %d failed: %s", attempt, str(e))
            if attempt == max_retries:
                raise
            time.sleep(2 ** attempt)  # Exponential backoff

    try:
        yield conn
    finally:
        if conn:
            conn.close()
            logger.info("Snowflake connection closed.")


# ──────────────────────────────────────────────
# Execute SQL Helper
# ──────────────────────────────────────────────
def execute_sql(conn, sql: str, params: tuple = None, fetch: bool = False):
    """Execute SQL on Snowflake with logging and error handling."""
    with conn.cursor(DictCursor) as cur:
        logger.debug("Executing SQL:\n%s", sql[:500])
        cur.execute(sql, params)
        if fetch:
            return cur.fetchall()
        return cur.rowcount


# ──────────────────────────────────────────────
# DDL: Create Tables
# ──────────────────────────────────────────────
CREATE_PATIENT_SUMMARY = """
CREATE TABLE IF NOT EXISTS PATIENT_ENCOUNTER_SUMMARY (
    PATIENT_ID               VARCHAR(50)     NOT NULL,
    TOTAL_ENCOUNTERS         INTEGER,
    LIFETIME_CHARGES         FLOAT,
    AVG_ENCOUNTER_CHARGES    FLOAT,
    AVG_LOS_DAYS             FLOAT,
    LAST_ADMISSION_DATE      DATE,
    FIRST_ADMISSION_DATE     DATE,
    READMISSION_COUNT        INTEGER,
    UNIQUE_DIAGNOSES         INTEGER,
    UNIQUE_PROVIDERS         INTEGER,
    AVG_DQ_SCORE             FLOAT,
    READMISSION_RATE         FLOAT,
    PATIENT_RISK_TIER        VARCHAR(10),
    GOLD_UPDATED_AT          TIMESTAMP_NTZ,
    LOADED_AT                TIMESTAMP_NTZ   DEFAULT CURRENT_TIMESTAMP(),
    PRIMARY KEY (PATIENT_ID)
)
CLUSTER BY (PATIENT_RISK_TIER, LAST_ADMISSION_DATE);
"""

CREATE_FACILITY_METRICS = """
CREATE TABLE IF NOT EXISTS FACILITY_DAILY_METRICS (
    FACILITY_ID                 VARCHAR(50)   NOT NULL,
    ADMISSION_DATE              DATE          NOT NULL,
    DAILY_ADMISSIONS            INTEGER,
    UNIQUE_PATIENTS             INTEGER,
    AVG_LOS                     FLOAT,
    TOTAL_DAILY_CHARGES         FLOAT,
    AVG_CHARGE_PER_ENCOUNTER    FLOAT,
    MEDICARE_ENCOUNTERS         INTEGER,
    MEDICAID_ENCOUNTERS         INTEGER,
    COMMERCIAL_ENCOUNTERS       INTEGER,
    READMISSIONS                INTEGER,
    READMISSION_RATE_DAILY      FLOAT,
    ROLLING_7D_ADMISSIONS       FLOAT,
    GOLD_UPDATED_AT             TIMESTAMP_NTZ,
    LOADED_AT                   TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    PRIMARY KEY (FACILITY_ID, ADMISSION_DATE)
)
CLUSTER BY (ADMISSION_DATE, FACILITY_ID);
"""

CREATE_DIAGNOSIS_ANALYTICS = """
CREATE TABLE IF NOT EXISTS DIAGNOSIS_ANALYTICS (
    DIAGNOSIS_CODE      VARCHAR(20)     NOT NULL,
    DIAGNOSIS_DESC      VARCHAR(500),
    ENCOUNTER_COUNT     INTEGER,
    UNIQUE_PATIENTS     INTEGER,
    FACILITY_COUNT      INTEGER,
    AVG_LOS_DAYS        FLOAT,
    AVG_CHARGES         FLOAT,
    TOTAL_CHARGES       FLOAT,
    READMISSIONS        INTEGER,
    COST_PER_PATIENT    FLOAT,
    DIAGNOSIS_RANK      INTEGER,
    GOLD_UPDATED_AT     TIMESTAMP_NTZ,
    LOADED_AT           TIMESTAMP_NTZ   DEFAULT CURRENT_TIMESTAMP(),
    PRIMARY KEY (DIAGNOSIS_CODE)
);
"""


def create_tables(conn) -> None:
    """Create all required Snowflake tables if they don't exist."""
    tables = {
        "PATIENT_ENCOUNTER_SUMMARY": CREATE_PATIENT_SUMMARY,
        "FACILITY_DAILY_METRICS":    CREATE_FACILITY_METRICS,
        "DIAGNOSIS_ANALYTICS":       CREATE_DIAGNOSIS_ANALYTICS,
    }
    for table_name, ddl in tables.items():
        execute_sql(conn, ddl)
        logger.info("Table ready: %s", table_name)


# ──────────────────────────────────────────────
# COPY INTO from External Stage (ADLS)
# ──────────────────────────────────────────────
def copy_into_from_stage(
    conn,
    table_name: str,
    stage_name: str,
    stage_path: str,
    file_format: str = "PARQUET_FORMAT",
) -> int:
    """
    Load data from Azure external stage into Snowflake table using COPY INTO.
    Leverages Snowflake's native COPY command for high-throughput bulk loads.
    """
    copy_sql = f"""
    COPY INTO {table_name}
    FROM @{stage_name}/{stage_path}/
    FILE_FORMAT = (FORMAT_NAME = '{file_format}')
    MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
    ON_ERROR = 'CONTINUE'
    PURGE = FALSE;
    """
    logger.info("Running COPY INTO: %s ← @%s/%s", table_name, stage_name, stage_path)
    rows = execute_sql(conn, copy_sql)
    logger.info("COPY INTO completed. Rows loaded: %s", rows)
    return rows or 0


# ──────────────────────────────────────────────
# MERGE (Upsert) Logic
# ──────────────────────────────────────────────
def merge_patient_summary(conn, staging_table: str = "STG_PATIENT_SUMMARY") -> int:
    """MERGE upsert from staging → target (patient_encounter_summary)."""
    merge_sql = f"""
    MERGE INTO PATIENT_ENCOUNTER_SUMMARY tgt
    USING {staging_table} src
        ON tgt.PATIENT_ID = src.PATIENT_ID
    WHEN MATCHED THEN UPDATE SET
        TOTAL_ENCOUNTERS        = src.TOTAL_ENCOUNTERS,
        LIFETIME_CHARGES        = src.LIFETIME_CHARGES,
        AVG_ENCOUNTER_CHARGES   = src.AVG_ENCOUNTER_CHARGES,
        AVG_LOS_DAYS            = src.AVG_LOS_DAYS,
        LAST_ADMISSION_DATE     = src.LAST_ADMISSION_DATE,
        READMISSION_COUNT       = src.READMISSION_COUNT,
        READMISSION_RATE        = src.READMISSION_RATE,
        PATIENT_RISK_TIER       = src.PATIENT_RISK_TIER,
        GOLD_UPDATED_AT         = src.GOLD_UPDATED_AT,
        LOADED_AT               = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN INSERT (
        PATIENT_ID, TOTAL_ENCOUNTERS, LIFETIME_CHARGES,
        AVG_ENCOUNTER_CHARGES, AVG_LOS_DAYS, LAST_ADMISSION_DATE,
        FIRST_ADMISSION_DATE, READMISSION_COUNT, UNIQUE_DIAGNOSES,
        UNIQUE_PROVIDERS, AVG_DQ_SCORE, READMISSION_RATE,
        PATIENT_RISK_TIER, GOLD_UPDATED_AT
    ) VALUES (
        src.PATIENT_ID, src.TOTAL_ENCOUNTERS, src.LIFETIME_CHARGES,
        src.AVG_ENCOUNTER_CHARGES, src.AVG_LOS_DAYS, src.LAST_ADMISSION_DATE,
        src.FIRST_ADMISSION_DATE, src.READMISSION_COUNT, src.UNIQUE_DIAGNOSES,
        src.UNIQUE_PROVIDERS, src.AVG_DQ_SCORE, src.READMISSION_RATE,
        src.PATIENT_RISK_TIER, src.GOLD_UPDATED_AT
    );
    """
    rows = execute_sql(conn, merge_sql)
    logger.info("MERGE completed: %s rows affected", rows)
    return rows or 0


# ──────────────────────────────────────────────
# Optimize: Clustering & Statistics
# ──────────────────────────────────────────────
def optimize_tables(conn) -> None:
    """Run Snowflake maintenance: clustering, stats refresh."""
    cmds = [
        "ALTER TABLE PATIENT_ENCOUNTER_SUMMARY RECLUSTER;",
        "ALTER TABLE FACILITY_DAILY_METRICS RECLUSTER;",
        "ALTER WAREHOUSE CLINICAL_WH SUSPEND;",
    ]
    for cmd in cmds:
        try:
            execute_sql(conn, cmd)
            logger.info("Executed: %s", cmd.strip())
        except ProgrammingError as e:
            logger.warning("Non-critical optimization error: %s", str(e))


# ──────────────────────────────────────────────
# Main Loader
# ──────────────────────────────────────────────
def run_snowflake_load(
    stage_name: str,
    gold_path: str,
    run_optimize: bool = False,
) -> None:
    """End-to-end Snowflake load from Gold ADLS stage."""
    config = SnowflakeConfig.from_env()

    logger.info("══════════════════════════════════════════")
    logger.info("  Snowflake Loader Starting")
    logger.info("  Database  : %s.%s", config.database, config.schema)
    logger.info("  Warehouse : %s", config.warehouse)
    logger.info("══════════════════════════════════════════")

    with snowflake_connection(config) as conn:
        create_tables(conn)

        copy_into_from_stage(conn, "PATIENT_ENCOUNTER_SUMMARY", stage_name, f"{gold_path}/patient_encounter_summary")
        copy_into_from_stage(conn, "FACILITY_DAILY_METRICS",    stage_name, f"{gold_path}/facility_daily_metrics")
        copy_into_from_stage(conn, "DIAGNOSIS_ANALYTICS",       stage_name, f"{gold_path}/diagnosis_analytics")

        if run_optimize:
            optimize_tables(conn)

    logger.info("══════════════════════════════════════════")
    logger.info("  Snowflake Loader Completed")
    logger.info("══════════════════════════════════════════")


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Load Gold data into Snowflake")
    parser.add_argument("--stage-name", required=True, help="Snowflake external stage name")
    parser.add_argument("--gold-path",  required=True, help="Gold layer path prefix")
    parser.add_argument("--optimize",   action="store_true", help="Run post-load optimization")
    args = parser.parse_args()

    run_snowflake_load(args.stage_name, args.gold_path, args.optimize)
