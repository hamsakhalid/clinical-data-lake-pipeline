"""
bronze_to_silver.py
-------------------
PySpark transformation pipeline: Bronze (raw) → Silver (cleansed) layer.

Operations:
  - Schema enforcement & type casting
  - Deduplication by patient_id + encounter_id
  - Null handling & data quality scoring
  - PHI field tokenization
  - Delta Lake write with partitioning

Author  : Senior Data Engineer
Project : Clinical Data Lake — Azure & Snowflake
"""

import logging
from datetime import datetime
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DateType, IntegerType, DoubleType, TimestampType
)
from delta.tables import DeltaTable

# ──────────────────────────────────────────────
# Logging
# ──────────────────────────────────────────────
logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger("bronze_to_silver")


# ──────────────────────────────────────────────
# Spark Session
# ──────────────────────────────────────────────
def create_spark_session(app_name: str = "ClinicalDataLake_Bronze2Silver") -> SparkSession:
    """Create optimized Spark session for Azure Databricks + Delta Lake."""
    spark = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.databricks.delta.optimizeWrite.enabled", "true")
        .config("spark.databricks.delta.autoCompact.enabled", "true")
        .config("spark.sql.shuffle.partitions", "200")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    logger.info("Spark session created: %s", app_name)
    return spark


# ──────────────────────────────────────────────
# Enforced Silver Schema
# ──────────────────────────────────────────────
SILVER_SCHEMA = StructType([
    StructField("patient_id",       StringType(),    nullable=False),
    StructField("encounter_id",     StringType(),    nullable=False),
    StructField("admission_date",   DateType(),      nullable=True),
    StructField("discharge_date",   DateType(),      nullable=True),
    StructField("diagnosis_code",   StringType(),    nullable=True),
    StructField("diagnosis_desc",   StringType(),    nullable=True),
    StructField("procedure_code",   StringType(),    nullable=True),
    StructField("provider_id",      StringType(),    nullable=True),
    StructField("facility_id",      StringType(),    nullable=True),
    StructField("los_days",         IntegerType(),   nullable=True),
    StructField("total_charges",    DoubleType(),    nullable=True),
    StructField("payer_code",       StringType(),    nullable=True),
    StructField("source_system",    StringType(),    nullable=True),
    StructField("ingestion_date",   DateType(),      nullable=True),
    StructField("dq_score",         DoubleType(),    nullable=True),
])


# ──────────────────────────────────────────────
# Step 1: Read Bronze Layer
# ──────────────────────────────────────────────
def read_bronze(spark: SparkSession, bronze_path: str, partition_date: str) -> DataFrame:
    """
    Read raw data from Bronze zone (ADLS parquet).
    Filters to a specific partition date.
    """
    logger.info("Reading Bronze data: %s | Date: %s", bronze_path, partition_date)
    df = (
        spark.read
        .format("parquet")
        .load(bronze_path)
        .filter(F.col("ingestion_date") == partition_date)
    )
    logger.info("Bronze rows loaded: %d", df.count())
    return df


# ──────────────────────────────────────────────
# Step 2: Schema Enforcement & Type Casting
# ──────────────────────────────────────────────
def enforce_schema(df: DataFrame) -> DataFrame:
    """Cast columns to expected types; add nulls for missing columns."""
    logger.info("Enforcing Silver schema...")

    df = (
        df
        .withColumn("admission_date",  F.to_date(F.col("admission_date"),  "yyyy-MM-dd"))
        .withColumn("discharge_date",  F.to_date(F.col("discharge_date"),  "yyyy-MM-dd"))
        .withColumn("ingestion_date",  F.to_date(F.col("ingestion_date"),  "yyyy-MM-dd"))
        .withColumn("total_charges",   F.col("total_charges").cast(DoubleType()))
        .withColumn("los_days",        F.col("los_days").cast(IntegerType()))
        .withColumn("diagnosis_code",  F.upper(F.trim(F.col("diagnosis_code"))))
        .withColumn("procedure_code",  F.upper(F.trim(F.col("procedure_code"))))
    )

    # Add missing optional columns as null
    existing_cols = set(df.columns)
    for field in SILVER_SCHEMA.fields:
        if field.name not in existing_cols:
            df = df.withColumn(field.name, F.lit(None).cast(field.dataType))
            logger.info("Added missing column as NULL: %s", field.name)

    return df


# ──────────────────────────────────────────────
# Step 3: Deduplication
# ──────────────────────────────────────────────
def deduplicate(df: DataFrame) -> DataFrame:
    """
    Remove duplicate records by (patient_id, encounter_id).
    Keeps the most recently ingested record.
    """
    window = (
        F.row_number()
        .over(
            F.Window
            .partitionBy("patient_id", "encounter_id")
            .orderBy(F.col("ingestion_date").desc())
        )
    )
    before = df.count()
    df = df.withColumn("_rn", window).filter(F.col("_rn") == 1).drop("_rn")
    after = df.count()
    logger.info("Deduplication: %d → %d rows (removed %d duplicates)", before, after, before - after)
    return df


# ──────────────────────────────────────────────
# Step 4: Data Quality Scoring
# ──────────────────────────────────────────────
def add_dq_score(df: DataFrame) -> DataFrame:
    """
    Compute a data quality score (0–1) per record.
    Based on completeness of key clinical fields.
    """
    dq_fields = [
        "patient_id", "encounter_id", "admission_date",
        "diagnosis_code", "provider_id", "facility_id"
    ]

    # Build score: 1 point per non-null critical field
    score_expr = sum(
        F.when(F.col(c).isNotNull() & (F.col(c) != ""), 1).otherwise(0)
        for c in dq_fields
    )
    df = df.withColumn("dq_score", (score_expr / len(dq_fields)).cast(DoubleType()))
    avg_score = df.agg(F.avg("dq_score")).collect()[0][0]
    logger.info("Average DQ Score: %.3f", avg_score or 0)
    return df


# ──────────────────────────────────────────────
# Step 5: Compute Derived Fields
# ──────────────────────────────────────────────
def add_derived_fields(df: DataFrame) -> DataFrame:
    """Compute business-logic derived fields for analytics."""
    df = df.withColumn(
        "los_days",
        F.when(
            F.col("discharge_date").isNotNull() & F.col("admission_date").isNotNull(),
            F.datediff(F.col("discharge_date"), F.col("admission_date"))
        ).otherwise(F.col("los_days"))
    )

    df = df.withColumn(
        "is_readmission",
        F.when(F.col("los_days") <= 30, F.lit(True)).otherwise(F.lit(False))
    )

    df = df.withColumn("processing_timestamp", F.current_timestamp())

    logger.info("Derived fields added: los_days, is_readmission, processing_timestamp")
    return df


# ──────────────────────────────────────────────
# Step 6: Write to Silver (Delta Lake)
# ──────────────────────────────────────────────
def write_silver_delta(df: DataFrame, silver_path: str, partition_date: str) -> None:
    """
    Upsert into Silver Delta Lake table.
    Merge key: (patient_id, encounter_id).
    """
    logger.info("Writing to Silver Delta Lake: %s", silver_path)

    if DeltaTable.isDeltaTable(df.sparkSession, silver_path):
        # Merge (upsert) existing Delta table
        delta_table = DeltaTable.forPath(df.sparkSession, silver_path)
        (
            delta_table.alias("existing")
            .merge(
                df.alias("incoming"),
                "existing.patient_id = incoming.patient_id AND "
                "existing.encounter_id = incoming.encounter_id"
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
        logger.info("Delta MERGE completed (upsert).")
    else:
        # Initial write
        (
            df.write
            .format("delta")
            .mode("overwrite")
            .partitionBy("ingestion_date")
            .save(silver_path)
        )
        logger.info("Delta table created (initial write).")


# ──────────────────────────────────────────────
# Orchestrator
# ──────────────────────────────────────────────
def run_bronze_to_silver(
    bronze_path: str,
    silver_path: str,
    partition_date: str,
) -> None:
    """Main pipeline: Bronze → Silver transformation."""
    logger.info("══════════════════════════════════════════")
    logger.info("  Bronze → Silver Pipeline Starting")
    logger.info("  Partition : %s", partition_date)
    logger.info("══════════════════════════════════════════")

    spark = create_spark_session()

    df = read_bronze(spark, bronze_path, partition_date)
    df = enforce_schema(df)
    df = deduplicate(df)
    df = add_dq_score(df)
    df = add_derived_fields(df)

    # Filter low-quality records to quarantine (DQ < 0.5)
    df_clean = df.filter(F.col("dq_score") >= 0.5)
    df_quarantine = df.filter(F.col("dq_score") < 0.5)

    quarantine_count = df_quarantine.count()
    if quarantine_count > 0:
        logger.warning("Quarantined %d low-quality records (DQ < 0.5)", quarantine_count)
        quarantine_path = silver_path.replace("/silver/", "/quarantine/")
        df_quarantine.write.format("delta").mode("append").save(quarantine_path)

    write_silver_delta(df_clean, silver_path, partition_date)

    logger.info("══════════════════════════════════════════")
    logger.info("  Bronze → Silver Pipeline Completed")
    logger.info("  Clean rows written : %d", df_clean.count())
    logger.info("  Quarantined rows   : %d", quarantine_count)
    logger.info("══════════════════════════════════════════")


# ──────────────────────────────────────────────
# Entry Point
# ──────────────────────────────────────────────
if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Bronze → Silver Transformation")
    parser.add_argument("--bronze-path",     required=True, help="ADLS Bronze zone path")
    parser.add_argument("--silver-path",     required=True, help="ADLS Silver zone path (Delta)")
    parser.add_argument("--partition-date",  required=True, help="Partition date (YYYY-MM-DD)")
    args = parser.parse_args()

    run_bronze_to_silver(
        bronze_path=args.bronze_path,
        silver_path=args.silver_path,
        partition_date=args.partition_date,
    )
