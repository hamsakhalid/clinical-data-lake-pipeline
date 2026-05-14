"""
silver_to_gold.py
-----------------
PySpark transformation: Silver (cleansed) → Gold (analytics-ready) layer.

Builds enterprise-grade aggregated datasets for:
  - Clinical outcomes analytics
  - Financial / claims reporting
  - Population health metrics
  - Readmission risk scoring

Author  : Senior Data Engineer
Project : Clinical Data Lake — Azure & Snowflake
"""

import logging
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger("silver_to_gold")


# ──────────────────────────────────────────────
# Spark Session
# ──────────────────────────────────────────────
def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("ClinicalDataLake_Silver2Gold")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.shuffle.partitions", "100")
        .getOrCreate()
    )


# ──────────────────────────────────────────────
# Gold Table 1: Patient Encounter Summary
# ──────────────────────────────────────────────
def build_patient_encounter_summary(df_silver: DataFrame) -> DataFrame:
    """
    Gold table: one row per patient_id with lifetime encounter metrics.
    Used for population health dashboards and risk stratification.
    """
    logger.info("Building: patient_encounter_summary...")

    window_patient = Window.partitionBy("patient_id").orderBy(F.col("admission_date").desc())

    df_gold = (
        df_silver
        .withColumn("rank_latest", F.row_number().over(window_patient))
        .groupBy("patient_id")
        .agg(
            F.count("encounter_id").alias("total_encounters"),
            F.sum("total_charges").alias("lifetime_charges"),
            F.avg("total_charges").alias("avg_encounter_charges"),
            F.avg("los_days").alias("avg_los_days"),
            F.max("admission_date").alias("last_admission_date"),
            F.min("admission_date").alias("first_admission_date"),
            F.sum(F.when(F.col("is_readmission") == True, 1).otherwise(0)).alias("readmission_count"),
            F.countDistinct("diagnosis_code").alias("unique_diagnoses"),
            F.countDistinct("provider_id").alias("unique_providers"),
            F.avg("dq_score").alias("avg_dq_score"),
        )
        .withColumn(
            "readmission_rate",
            F.round(F.col("readmission_count") / F.col("total_encounters"), 4)
        )
        .withColumn(
            "patient_risk_tier",
            F.when(F.col("readmission_rate") >= 0.30, "HIGH")
            .when(F.col("readmission_rate") >= 0.10, "MEDIUM")
            .otherwise("LOW")
        )
        .withColumn("gold_updated_at", F.current_timestamp())
    )

    logger.info("patient_encounter_summary built: %d patients", df_gold.count())
    return df_gold


# ──────────────────────────────────────────────
# Gold Table 2: Daily Facility Metrics
# ──────────────────────────────────────────────
def build_facility_daily_metrics(df_silver: DataFrame) -> DataFrame:
    """
    Gold table: daily operational metrics per facility.
    Used for capacity planning and financial reporting.
    """
    logger.info("Building: facility_daily_metrics...")

    df_gold = (
        df_silver
        .groupBy("facility_id", "admission_date")
        .agg(
            F.count("encounter_id").alias("daily_admissions"),
            F.countDistinct("patient_id").alias("unique_patients"),
            F.avg("los_days").alias("avg_los"),
            F.sum("total_charges").alias("total_daily_charges"),
            F.avg("total_charges").alias("avg_charge_per_encounter"),
            F.count(F.when(F.col("payer_code") == "MEDICARE", 1)).alias("medicare_encounters"),
            F.count(F.when(F.col("payer_code") == "MEDICAID", 1)).alias("medicaid_encounters"),
            F.count(F.when(F.col("payer_code") == "COMMERCIAL", 1)).alias("commercial_encounters"),
            F.count(F.when(F.col("is_readmission") == True, 1)).alias("readmissions"),
        )
        .withColumn(
            "readmission_rate_daily",
            F.round(F.col("readmissions") / F.col("daily_admissions"), 4)
        )
        # 7-day rolling average of admissions
        .withColumn(
            "rolling_7d_admissions",
            F.avg("daily_admissions").over(
                Window.partitionBy("facility_id")
                .orderBy(F.col("admission_date").cast("long"))
                .rangeBetween(-6 * 86400, 0)
            )
        )
        .withColumn("gold_updated_at", F.current_timestamp())
    )

    logger.info("facility_daily_metrics built.")
    return df_gold


# ──────────────────────────────────────────────
# Gold Table 3: Diagnosis Code Analytics
# ──────────────────────────────────────────────
def build_diagnosis_analytics(df_silver: DataFrame) -> DataFrame:
    """
    Gold table: aggregated diagnosis-level analytics.
    Used for clinical quality and disease burden analysis.
    """
    logger.info("Building: diagnosis_analytics...")

    df_gold = (
        df_silver
        .filter(F.col("diagnosis_code").isNotNull())
        .groupBy("diagnosis_code", "diagnosis_desc")
        .agg(
            F.count("encounter_id").alias("encounter_count"),
            F.countDistinct("patient_id").alias("unique_patients"),
            F.countDistinct("facility_id").alias("facility_count"),
            F.avg("los_days").alias("avg_los_days"),
            F.avg("total_charges").alias("avg_charges"),
            F.sum("total_charges").alias("total_charges"),
            F.sum(F.when(F.col("is_readmission") == True, 1).otherwise(0)).alias("readmissions"),
        )
        .withColumn(
            "cost_per_patient",
            F.round(F.col("total_charges") / F.col("unique_patients"), 2)
        )
        .withColumn(
            "diagnosis_rank",
            F.dense_rank().over(Window.orderBy(F.col("encounter_count").desc()))
        )
        .withColumn("gold_updated_at", F.current_timestamp())
    )

    logger.info("diagnosis_analytics built.")
    return df_gold


# ──────────────────────────────────────────────
# Write Gold Tables
# ──────────────────────────────────────────────
def write_gold_table(df: DataFrame, gold_path: str, table_name: str, partition_col: str = None) -> None:
    """Write Gold DataFrame to Delta Lake. Overwrites full table (SCD Type 0)."""
    full_path = f"{gold_path}/{table_name}"
    logger.info("Writing Gold table → %s", full_path)

    writer = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")

    if partition_col and partition_col in df.columns:
        writer = writer.partitionBy(partition_col)

    writer.save(full_path)
    logger.info("Gold table written: %s (%d rows)", table_name, df.count())


# ──────────────────────────────────────────────
# Main Orchestrator
# ──────────────────────────────────────────────
def run_silver_to_gold(silver_path: str, gold_path: str) -> None:
    """Run all Silver → Gold transformations."""
    logger.info("══════════════════════════════════════════")
    logger.info("  Silver → Gold Pipeline Starting")
    logger.info("══════════════════════════════════════════")

    spark = create_spark_session()

    # Read Silver layer
    logger.info("Reading Silver Delta table: %s", silver_path)
    df_silver = spark.read.format("delta").load(silver_path).cache()
    total_rows = df_silver.count()
    logger.info("Silver rows available: %d", total_rows)

    # Build and write all Gold tables
    df_patient  = build_patient_encounter_summary(df_silver)
    df_facility = build_facility_daily_metrics(df_silver)
    df_diagnosis = build_diagnosis_analytics(df_silver)

    write_gold_table(df_patient,   gold_path, "patient_encounter_summary")
    write_gold_table(df_facility,  gold_path, "facility_daily_metrics",  partition_col="admission_date")
    write_gold_table(df_diagnosis, gold_path, "diagnosis_analytics")

    df_silver.unpersist()

    logger.info("══════════════════════════════════════════")
    logger.info("  Silver → Gold Pipeline Completed")
    logger.info("  Gold tables written: 3")
    logger.info("══════════════════════════════════════════")


# ──────────────────────────────────────────────
# Entry Point
# ──────────────────────────────────────────────
if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Silver → Gold Transformation")
    parser.add_argument("--silver-path", required=True, help="Delta Lake Silver path")
    parser.add_argument("--gold-path",   required=True, help="Delta Lake Gold output path")
    args = parser.parse_args()

    run_silver_to_gold(args.silver_path, args.gold_path)
