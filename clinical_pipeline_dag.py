"""
clinical_pipeline_dag.py
------------------------
Apache Airflow DAG: Clinical Data Lake End-to-End Pipeline

Schedule  : Daily at 02:00 UTC
Pipeline  : Ingest → Bronze → Silver → Gold → Snowflake Load → Notify

Author  : Senior Data Engineer
Project : Clinical Data Lake — Azure & Snowflake
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.providers.microsoft.azure.hooks.wasb import WasbHook
from airflow.utils.trigger_rule import TriggerRule
from airflow.models import Variable

# ──────────────────────────────────────────────
# Default Arguments
# ──────────────────────────────────────────────
DEFAULT_ARGS = {
    "owner"            : "data-engineering",
    "depends_on_past"  : False,
    "start_date"       : datetime(2025, 1, 1),
    "email"            : ["data-alerts@yourorg.com"],
    "email_on_failure" : True,
    "email_on_retry"   : False,
    "retries"          : 2,
    "retry_delay"      : timedelta(minutes=10),
    "execution_timeout": timedelta(hours=3),
}

# ──────────────────────────────────────────────
# Airflow Variables (set in Airflow UI / Secrets)
# ──────────────────────────────────────────────
ADLS_ACCOUNT    = Variable.get("adls_account_name",   default_var="clinicaldatalake")
BRONZE_PATH     = Variable.get("bronze_path",          default_var="abfss://bronze@clinicaldatalake.dfs.core.windows.net/ehr")
SILVER_PATH     = Variable.get("silver_path",          default_var="abfss://silver@clinicaldatalake.dfs.core.windows.net/ehr")
GOLD_PATH       = Variable.get("gold_path",            default_var="abfss://gold@clinicaldatalake.dfs.core.windows.net")
STAGE_NAME      = Variable.get("snowflake_stage",      default_var="CLINICAL_ADLS_STAGE")
SOURCE_PATH     = Variable.get("ehr_source_path",      default_var="/data/ehr/raw")
DATABRICKS_HOST = Variable.get("databricks_host",      default_var="https://adb-xxxx.azuredatabricks.net")
DATABRICKS_TOKEN= Variable.get("databricks_token",     default_var="")


# ──────────────────────────────────────────────
# Python Callables
# ──────────────────────────────────────────────
def check_source_data(**context) -> str:
    """
    Branching: check if source EHR data exists for partition date.
    Returns task_id to branch to.
    """
    partition_date = context["ds"]  # e.g. 2025-01-15
    # In production: check ADLS path / source API for data availability
    import os
    source_file = f"{SOURCE_PATH}/{partition_date}.csv"
    if os.path.exists(source_file):
        return "run_ehr_ingestion"
    else:
        # Try previous day fallback
        return "no_data_alert"


def run_data_quality_check(**context) -> None:
    """Post-Silver DQ gate: fail DAG if DQ score too low."""
    from airflow.exceptions import AirflowException
    partition_date = context["ds"]
    # In production: query Snowflake/Delta for DQ metrics
    # Simulated threshold check
    avg_dq_score = 0.92  # fetch from metadata table in real pipeline
    threshold = 0.80
    if avg_dq_score < threshold:
        raise AirflowException(
            f"DQ gate failed! avg_dq_score={avg_dq_score:.3f} < threshold={threshold}"
        )
    print(f"DQ gate passed: avg_dq_score={avg_dq_score:.3f} ≥ {threshold}")


def send_pipeline_success_alert(**context) -> None:
    """Send Slack/Teams notification on pipeline success."""
    partition_date = context["ds"]
    dag_id = context["dag"].dag_id
    duration = context.get("task_instance").duration
    message = (
        f"✅ *Clinical Data Lake Pipeline Completed*\n"
        f"  • DAG        : `{dag_id}`\n"
        f"  • Date       : `{partition_date}`\n"
        f"  • Duration   : `{duration:.0f}s`\n"
        f"  • Status     : SUCCESS"
    )
    # In production: use SlackWebhookOperator or Teams connector
    print(message)


def send_pipeline_failure_alert(**context) -> None:
    """Send alert on pipeline failure."""
    partition_date = context["ds"]
    task_id = context.get("task_instance").task_id
    print(f"❌ FAILURE: Task '{task_id}' failed for partition {partition_date}")


# ──────────────────────────────────────────────
# DAG Definition
# ──────────────────────────────────────────────
with DAG(
    dag_id          = "clinical_data_pipeline",
    description     = "End-to-end Clinical Data Lake: Ingest → Bronze → Silver → Gold → Snowflake",
    default_args    = DEFAULT_ARGS,
    schedule_interval = "0 2 * * *",   # Daily 02:00 UTC
    catchup         = False,
    max_active_runs = 1,
    tags            = ["clinical", "healthcare", "azure", "snowflake", "etl"],
    doc_md          = """
## Clinical Data Lake Pipeline

End-to-end orchestration for Healthcare data lake:

| Layer    | Technology                  |
|----------|-----------------------------|
| Bronze   | ADLS Gen2 (raw parquet)     |
| Silver   | Delta Lake (cleansed)       |
| Gold     | Delta Lake (aggregated)     |
| Warehouse| Snowflake (star schema)     |

**SLA**: Complete by 06:00 UTC daily  
**Contact**: data-engineering@yourorg.com
    """,
) as dag:

    # ── Start ─────────────────────────────────
    start = EmptyOperator(task_id="start")

    # ── Branch: Check Source Data ─────────────
    check_source = BranchPythonOperator(
        task_id         = "check_source_availability",
        python_callable = check_source_data,
        provide_context = True,
    )

    no_data_alert = BashOperator(
        task_id      = "no_data_alert",
        bash_command = 'echo "⚠️  No source data found for {{ ds }}. Skipping pipeline."',
    )

    # ── Step 1: EHR Ingestion ─────────────────
    run_ehr_ingestion = BashOperator(
        task_id      = "run_ehr_ingestion",
        bash_command = (
            f"python /opt/airflow/dags/repo/ingestion/ehr_ingestion.py "
            f"--source-path {SOURCE_PATH}/{{{{ ds }}}}.csv "
            f"--source-system epic "
            f"--partition-date {{{{ ds }}}} "
            f"--adls-account {ADLS_ACCOUNT} "
            f"--file-format csv"
        ),
    )

    # ── Step 2: Claims Ingestion ──────────────
    run_claims_ingestion = BashOperator(
        task_id      = "run_claims_ingestion",
        bash_command = (
            f"python /opt/airflow/dags/repo/ingestion/claims_ingestion.py "
            f"--partition-date {{{{ ds }}}} "
            f"--adls-account {ADLS_ACCOUNT}"
        ),
    )

    # ── Step 3: Bronze → Silver (Databricks) ──
    bronze_to_silver = BashOperator(
        task_id      = "bronze_to_silver_transform",
        bash_command = (
            f"python /opt/airflow/dags/repo/transformation/bronze_to_silver.py "
            f"--bronze-path {BRONZE_PATH} "
            f"--silver-path {SILVER_PATH} "
            f"--partition-date {{{{ ds }}}}"
        ),
    )

    # ── Step 4: DQ Gate ───────────────────────
    dq_gate = PythonOperator(
        task_id         = "data_quality_gate",
        python_callable = run_data_quality_check,
        provide_context = True,
    )

    # ── Step 5: Silver → Gold ─────────────────
    silver_to_gold = BashOperator(
        task_id      = "silver_to_gold_transform",
        bash_command = (
            f"python /opt/airflow/dags/repo/transformation/silver_to_gold.py "
            f"--silver-path {SILVER_PATH} "
            f"--gold-path {GOLD_PATH}"
        ),
    )

    # ── Step 6: Snowflake Load ────────────────
    snowflake_load = BashOperator(
        task_id      = "snowflake_load",
        bash_command = (
            f"python /opt/airflow/dags/repo/warehouse/snowflake_loader.py "
            f"--stage-name {STAGE_NAME} "
            f"--gold-path {GOLD_PATH}"
        ),
    )

    # ── Step 7: Snowflake Post-Load Validation ─
    snowflake_validate = SnowflakeOperator(
        task_id            = "snowflake_post_load_validation",
        snowflake_conn_id  = "snowflake_clinical_conn",
        sql                = """
            -- Validate row counts loaded today
            SELECT
                'PATIENT_ENCOUNTER_SUMMARY' AS table_name,
                COUNT(*) AS row_count,
                MAX(LOADED_AT) AS last_loaded
            FROM PATIENT_ENCOUNTER_SUMMARY
            WHERE DATE(LOADED_AT) = CURRENT_DATE()

            UNION ALL

            SELECT
                'FACILITY_DAILY_METRICS',
                COUNT(*),
                MAX(LOADED_AT)
            FROM FACILITY_DAILY_METRICS
            WHERE DATE(LOADED_AT) = CURRENT_DATE()

            UNION ALL

            SELECT
                'DIAGNOSIS_ANALYTICS',
                COUNT(*),
                MAX(LOADED_AT)
            FROM DIAGNOSIS_ANALYTICS
            WHERE DATE(LOADED_AT) = CURRENT_DATE();
        """,
    )

    # ── Step 8: Update Audit Table ────────────
    update_audit = SnowflakeOperator(
        task_id           = "update_pipeline_audit",
        snowflake_conn_id = "snowflake_clinical_conn",
        sql               = """
            INSERT INTO PIPELINE_AUDIT_LOG (
                dag_id, partition_date, status, completed_at
            ) VALUES (
                'clinical_data_pipeline',
                '{{ ds }}',
                'SUCCESS',
                CURRENT_TIMESTAMP()
            );
        """,
    )

    # ── Success / Failure Alerts ──────────────
    success_alert = PythonOperator(
        task_id         = "send_success_alert",
        python_callable = send_pipeline_success_alert,
        provide_context = True,
        trigger_rule    = TriggerRule.ALL_SUCCESS,
    )

    failure_alert = PythonOperator(
        task_id         = "send_failure_alert",
        python_callable = send_pipeline_failure_alert,
        provide_context = True,
        trigger_rule    = TriggerRule.ONE_FAILED,
    )

    end = EmptyOperator(
        task_id      = "end",
        trigger_rule = TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # ──────────────────────────────────────────
    # DAG Dependency Graph
    # ──────────────────────────────────────────
    start >> check_source

    check_source >> no_data_alert >> end
    check_source >> [run_ehr_ingestion, run_claims_ingestion]

    [run_ehr_ingestion, run_claims_ingestion] >> bronze_to_silver
    bronze_to_silver >> dq_gate
    dq_gate >> silver_to_gold
    silver_to_gold >> snowflake_load
    snowflake_load >> snowflake_validate
    snowflake_validate >> update_audit
    update_audit >> success_alert >> end

    # Failure hook listens to all major steps
    [bronze_to_silver, dq_gate, silver_to_gold, snowflake_load] >> failure_alert >> end
