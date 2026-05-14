# Architecture: Clinical Data Lake — Azure & Snowflake

## High-Level Design

```
┌─────────────────────────────────────────────────────────────────────┐
│                        SOURCE SYSTEMS                               │
│   EHR (Epic/Cerner)  │  Claims (EDI 837)  │  Labs  │  ADT Feeds   │
└──────────────┬──────────────────────────────────────────────────────┘
               │  HL7 / FHIR / CSV / Parquet
               ▼
┌─────────────────────────────────────────────────────────────────────┐
│              INGESTION LAYER (Azure Data Factory + Python)          │
│   • PHI Masking (SHA-256)    • Schema Validation                    │
│   • Audit Logging            • Format Normalization                 │
└──────────────┬──────────────────────────────────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────────────────────────────────┐
│           AZURE DATA LAKE STORAGE GEN2 (Medallion Architecture)     │
│                                                                      │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────────────────┐  │
│  │ BRONZE ZONE  │  │ SILVER ZONE  │  │      GOLD ZONE           │  │
│  │ (Raw Parquet)│─►│(Delta Lake)  │─►│    (Delta Lake)          │  │
│  │              │  │ Cleansed +   │  │  Aggregated Analytics    │  │
│  │ Partitioned  │  │ Deduplicated │  │  Ready for Snowflake     │  │
│  │ by date      │  │ + DQ Scored  │  │                          │  │
│  └──────────────┘  └──────────────┘  └──────────────────────────┘  │
└─────────────────────────────────────────────────────────────────────┘
               │  Apache Spark / PySpark / Databricks
               ▼
┌─────────────────────────────────────────────────────────────────────┐
│                SNOWFLAKE DATA WAREHOUSE                              │
│                                                                      │
│  STAGING ──► DIMENSIONS (SCD2) ──► FACTS ──► ANALYTICS VIEWS       │
│                                                                      │
│  • DIM_PATIENT      • FACT_ENCOUNTERS      • VW_HIGH_RISK_PATIENTS  │
│  • DIM_PROVIDER     • FACT_DAILY_CENSUS    • VW_FACILITY_METRICS    │
│  • DIM_FACILITY     • FACT_CLAIMS          • VW_DIAGNOSIS_ANALYTICS │
│  • DIM_DIAGNOSIS                                                     │
│  • DIM_DATE                                                          │
└──────────────┬──────────────────────────────────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────────────────────────────────┐
│                    REPORTING / BI LAYER                              │
│              Power BI Dashboards  │  Ad-hoc SQL Analytics           │
└─────────────────────────────────────────────────────────────────────┘

ORCHESTRATION:  Apache Airflow (daily @ 02:00 UTC)
MONITORING:     Azure Monitor + Snowflake Query History
CI/CD:          Azure DevOps (Dev → QA → Prod)
SECURITY:       Azure Key Vault + Snowflake RBAC + PHI Masking
```

## Data Flow Details

| Stage | Input | Process | Output | SLA |
|-------|-------|---------|--------|-----|
| Ingest | EHR CSV/FHIR | ADF + Python | Bronze Parquet | T+30min |
| Bronze→Silver | Raw Parquet | PySpark + Delta | Cleansed Delta | T+90min |
| Silver→Gold | Cleansed Delta | PySpark Aggregations | Gold Delta | T+2.5hr |
| Snowflake Load | Gold Delta | COPY INTO + MERGE | Star Schema | T+3.5hr |
| Reporting | Snowflake | Views + Power BI | Dashboards | T+4hr |

## Security Architecture

- **PHI Masking**: SHA-256 tokenization at ingestion (HIPAA §164.514)
- **Encryption**: AES-256 at rest (ADLS + Snowflake), TLS 1.2+ in transit
- **Access Control**: Azure AD → Snowflake RBAC role mapping
- **Audit**: All data access logged to `AUDIT.PHI_ACCESS_LOG`
- **Secrets**: Azure Key Vault (never in code/config files)
