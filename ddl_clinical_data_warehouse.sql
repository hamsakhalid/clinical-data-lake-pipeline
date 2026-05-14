-- ============================================================
-- ddl_clinical_data_warehouse.sql
-- Snowflake DDL: Clinical Data Warehouse — Full Schema
--
-- Includes:
--   - Database, Schema, Warehouse setup
--   - Staging tables (raw loads)
--   - Dimension tables (SCD Type 2)
--   - Fact tables (star schema)
--   - Gold analytics tables
--   - Audit & monitoring tables
--   - RBAC roles and row-level security
--
-- Author  : Senior Data Engineer
-- Project : Clinical Data Lake — Azure & Snowflake
-- ============================================================


-- ──────────────────────────────────────────────
-- 1. ENVIRONMENT SETUP
-- ──────────────────────────────────────────────
USE ROLE SYSADMIN;

CREATE DATABASE IF NOT EXISTS CLINICAL_DB
    DATA_RETENTION_TIME_IN_DAYS = 14
    COMMENT = 'Clinical Data Lake — Snowflake Warehouse';

CREATE SCHEMA IF NOT EXISTS CLINICAL_DB.STAGING
    COMMENT = 'Raw staging tables — temporary load zone';

CREATE SCHEMA IF NOT EXISTS CLINICAL_DB.DIMENSIONS
    COMMENT = 'Dimension tables (SCD Type 2)';

CREATE SCHEMA IF NOT EXISTS CLINICAL_DB.FACTS
    COMMENT = 'Fact tables — transactional grain';

CREATE SCHEMA IF NOT EXISTS CLINICAL_DB.ANALYTICS
    COMMENT = 'Gold analytics / aggregated tables for BI reporting';

CREATE SCHEMA IF NOT EXISTS CLINICAL_DB.AUDIT
    COMMENT = 'Pipeline audit logs and data quality metrics';

-- Virtual Warehouses
CREATE WAREHOUSE IF NOT EXISTS CLINICAL_WH
    WAREHOUSE_SIZE        = 'MEDIUM'
    AUTO_SUSPEND          = 120
    AUTO_RESUME           = TRUE
    MIN_CLUSTER_COUNT     = 1
    MAX_CLUSTER_COUNT     = 3
    SCALING_POLICY        = 'ECONOMY'
    COMMENT               = 'Primary ETL warehouse — clinical pipeline';

CREATE WAREHOUSE IF NOT EXISTS CLINICAL_REPORTING_WH
    WAREHOUSE_SIZE    = 'SMALL'
    AUTO_SUSPEND      = 60
    AUTO_RESUME       = TRUE
    COMMENT           = 'Reporting warehouse — BI / Power BI queries';

USE WAREHOUSE CLINICAL_WH;
USE DATABASE  CLINICAL_DB;


-- ──────────────────────────────────────────────
-- 2. EXTERNAL STAGE (Azure Data Lake)
-- ──────────────────────────────────────────────
USE SCHEMA STAGING;

CREATE STAGE IF NOT EXISTS CLINICAL_ADLS_STAGE
    URL               = 'azure://clinicaldatalake.blob.core.windows.net/gold/'
    CREDENTIALS       = (AZURE_SAS_TOKEN = '<<sas_token_from_key_vault>>')
    FILE_FORMAT       = (TYPE = PARQUET)
    COMMENT           = 'External stage pointing to Gold ADLS zone';

-- Parquet file format
CREATE FILE FORMAT IF NOT EXISTS PARQUET_FORMAT
    TYPE              = PARQUET
    SNAPPY_COMPRESSION = TRUE
    BINARY_AS_TEXT    = FALSE;

-- CSV file format
CREATE FILE FORMAT IF NOT EXISTS CSV_FORMAT
    TYPE              = CSV
    FIELD_DELIMITER   = ','
    SKIP_HEADER       = 1
    NULL_IF           = ('NULL', 'null', '')
    EMPTY_FIELD_AS_NULL = TRUE
    COMPRESSION       = AUTO;


-- ──────────────────────────────────────────────
-- 3. STAGING TABLES (Transient — no Fail-safe)
-- ──────────────────────────────────────────────
USE SCHEMA STAGING;

CREATE OR REPLACE TRANSIENT TABLE STG_EHR_ENCOUNTERS (
    PATIENT_ID          VARCHAR(50),
    ENCOUNTER_ID        VARCHAR(50),
    ADMISSION_DATE      VARCHAR(20),
    DISCHARGE_DATE      VARCHAR(20),
    DIAGNOSIS_CODE      VARCHAR(20),
    DIAGNOSIS_DESC      VARCHAR(500),
    PROCEDURE_CODE      VARCHAR(20),
    PROVIDER_ID         VARCHAR(50),
    FACILITY_ID         VARCHAR(50),
    LOS_DAYS            VARCHAR(10),
    TOTAL_CHARGES       VARCHAR(20),
    PAYER_CODE          VARCHAR(30),
    SOURCE_SYSTEM       VARCHAR(50),
    INGESTION_DATE      VARCHAR(20),
    _LOAD_TIMESTAMP     TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE OR REPLACE TRANSIENT TABLE STG_PATIENT_SUMMARY (
    PATIENT_ID               VARCHAR(50),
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
    _LOAD_TIMESTAMP          TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);


-- ──────────────────────────────────────────────
-- 4. DIMENSION TABLES (SCD Type 2)
-- ──────────────────────────────────────────────
USE SCHEMA DIMENSIONS;

CREATE TABLE IF NOT EXISTS DIM_PATIENT (
    PATIENT_SK          INTEGER AUTOINCREMENT PRIMARY KEY,  -- Surrogate key
    PATIENT_ID          VARCHAR(50)     NOT NULL,           -- Natural key
    PATIENT_TOKEN       VARCHAR(64),                        -- HIPAA-compliant hashed ID
    GENDER_CODE         VARCHAR(10),
    AGE_BAND            VARCHAR(20),                        -- e.g. '45-54'
    ZIP_CODE            VARCHAR(10),
    STATE_CODE          VARCHAR(5),
    INSURANCE_TYPE      VARCHAR(30),
    -- SCD Type 2 Columns
    EFF_START_DATE      DATE            NOT NULL DEFAULT CURRENT_DATE(),
    EFF_END_DATE        DATE            DEFAULT '9999-12-31',
    IS_CURRENT          BOOLEAN         DEFAULT TRUE,
    CREATED_AT          TIMESTAMP_NTZ   DEFAULT CURRENT_TIMESTAMP(),
    UPDATED_AT          TIMESTAMP_NTZ   DEFAULT CURRENT_TIMESTAMP()
);

CREATE TABLE IF NOT EXISTS DIM_PROVIDER (
    PROVIDER_SK         INTEGER AUTOINCREMENT PRIMARY KEY,
    PROVIDER_ID         VARCHAR(50)     NOT NULL,
    PROVIDER_NPI        VARCHAR(20),
    PROVIDER_NAME       VARCHAR(200),
    SPECIALTY_CODE      VARCHAR(50),
    SPECIALTY_DESC      VARCHAR(200),
    FACILITY_ID         VARCHAR(50),
    STATE_CODE          VARCHAR(5),
    EFF_START_DATE      DATE            DEFAULT CURRENT_DATE(),
    EFF_END_DATE        DATE            DEFAULT '9999-12-31',
    IS_CURRENT          BOOLEAN         DEFAULT TRUE,
    CREATED_AT          TIMESTAMP_NTZ   DEFAULT CURRENT_TIMESTAMP()
);

CREATE TABLE IF NOT EXISTS DIM_FACILITY (
    FACILITY_SK         INTEGER AUTOINCREMENT PRIMARY KEY,
    FACILITY_ID         VARCHAR(50)     NOT NULL,
    FACILITY_NAME       VARCHAR(200),
    FACILITY_TYPE       VARCHAR(50),    -- HOSPITAL, CLINIC, SNF, etc.
    ADDRESS_LINE1       VARCHAR(200),
    CITY                VARCHAR(100),
    STATE_CODE          VARCHAR(5),
    ZIP_CODE            VARCHAR(10),
    BED_COUNT           INTEGER,
    TRAUMA_LEVEL        VARCHAR(10),
    TEACHING_FLAG       BOOLEAN,
    EFF_START_DATE      DATE            DEFAULT CURRENT_DATE(),
    EFF_END_DATE        DATE            DEFAULT '9999-12-31',
    IS_CURRENT          BOOLEAN         DEFAULT TRUE,
    CREATED_AT          TIMESTAMP_NTZ   DEFAULT CURRENT_TIMESTAMP()
);

CREATE TABLE IF NOT EXISTS DIM_DIAGNOSIS (
    DIAGNOSIS_SK        INTEGER AUTOINCREMENT PRIMARY KEY,
    DIAGNOSIS_CODE      VARCHAR(20)     NOT NULL,
    DIAGNOSIS_DESC      VARCHAR(500),
    ICD_VERSION         VARCHAR(5),     -- ICD-9, ICD-10
    CATEGORY_CODE       VARCHAR(10),
    CATEGORY_DESC       VARCHAR(200),
    CHAPTER_CODE        VARCHAR(10),
    CHAPTER_DESC        VARCHAR(200),
    IS_CHRONIC_FLAG     BOOLEAN,
    IS_ACTIVE           BOOLEAN         DEFAULT TRUE,
    CREATED_AT          TIMESTAMP_NTZ   DEFAULT CURRENT_TIMESTAMP()
);

CREATE TABLE IF NOT EXISTS DIM_DATE (
    DATE_SK             INTEGER         PRIMARY KEY,        -- YYYYMMDD format
    FULL_DATE           DATE            NOT NULL,
    DAY_OF_WEEK         INTEGER,        -- 1=Sunday
    DAY_NAME            VARCHAR(10),
    DAY_OF_MONTH        INTEGER,
    DAY_OF_YEAR         INTEGER,
    WEEK_OF_YEAR        INTEGER,
    MONTH_NUMBER        INTEGER,
    MONTH_NAME          VARCHAR(10),
    QUARTER             INTEGER,
    YEAR                INTEGER,
    IS_WEEKEND          BOOLEAN,
    IS_HOLIDAY          BOOLEAN         DEFAULT FALSE,
    FISCAL_QUARTER      INTEGER,
    FISCAL_YEAR         INTEGER
);


-- ──────────────────────────────────────────────
-- 5. FACT TABLES
-- ──────────────────────────────────────────────
USE SCHEMA FACTS;

CREATE TABLE IF NOT EXISTS FACT_ENCOUNTERS (
    ENCOUNTER_SK            INTEGER AUTOINCREMENT PRIMARY KEY,
    ENCOUNTER_ID            VARCHAR(50)     NOT NULL,
    PATIENT_SK              INTEGER         REFERENCES DIMENSIONS.DIM_PATIENT(PATIENT_SK),
    PROVIDER_SK             INTEGER         REFERENCES DIMENSIONS.DIM_PROVIDER(PROVIDER_SK),
    FACILITY_SK             INTEGER         REFERENCES DIMENSIONS.DIM_FACILITY(FACILITY_SK),
    DIAGNOSIS_SK            INTEGER         REFERENCES DIMENSIONS.DIM_DIAGNOSIS(DIAGNOSIS_SK),
    ADMISSION_DATE_SK       INTEGER         REFERENCES DIMENSIONS.DIM_DATE(DATE_SK),
    DISCHARGE_DATE_SK       INTEGER         REFERENCES DIMENSIONS.DIM_DATE(DATE_SK),
    -- Measures
    LOS_DAYS                INTEGER,
    TOTAL_CHARGES           FLOAT,
    TOTAL_PAYMENTS          FLOAT,
    PATIENT_RESPONSIBILITY  FLOAT,
    IS_READMISSION          BOOLEAN,
    PAYER_CODE              VARCHAR(30),
    PROCEDURE_CODE          VARCHAR(20),
    DQ_SCORE                FLOAT,
    SOURCE_SYSTEM           VARCHAR(50),
    -- Audit
    CREATED_AT              TIMESTAMP_NTZ   DEFAULT CURRENT_TIMESTAMP(),
    UPDATED_AT              TIMESTAMP_NTZ   DEFAULT CURRENT_TIMESTAMP()
)
CLUSTER BY (ADMISSION_DATE_SK, FACILITY_SK);

CREATE TABLE IF NOT EXISTS FACT_DAILY_CENSUS (
    CENSUS_SK               INTEGER AUTOINCREMENT PRIMARY KEY,
    CENSUS_DATE_SK          INTEGER         REFERENCES DIMENSIONS.DIM_DATE(DATE_SK),
    FACILITY_SK             INTEGER         REFERENCES DIMENSIONS.DIM_FACILITY(FACILITY_SK),
    TOTAL_ADMISSIONS        INTEGER,
    TOTAL_DISCHARGES        INTEGER,
    OCCUPIED_BEDS           INTEGER,
    AVAILABLE_BEDS          INTEGER,
    OCCUPANCY_RATE          FLOAT,
    AVG_LOS                 FLOAT,
    CREATED_AT              TIMESTAMP_NTZ   DEFAULT CURRENT_TIMESTAMP()
)
CLUSTER BY (CENSUS_DATE_SK, FACILITY_SK);


-- ──────────────────────────────────────────────
-- 6. GOLD ANALYTICS TABLES
-- ──────────────────────────────────────────────
USE SCHEMA ANALYTICS;

CREATE TABLE IF NOT EXISTS PATIENT_ENCOUNTER_SUMMARY (
    PATIENT_ID               VARCHAR(50)     NOT NULL PRIMARY KEY,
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
    LOADED_AT                TIMESTAMP_NTZ   DEFAULT CURRENT_TIMESTAMP()
)
CLUSTER BY (PATIENT_RISK_TIER, LAST_ADMISSION_DATE);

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

CREATE TABLE IF NOT EXISTS DIAGNOSIS_ANALYTICS (
    DIAGNOSIS_CODE      VARCHAR(20)     NOT NULL PRIMARY KEY,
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
    LOADED_AT           TIMESTAMP_NTZ   DEFAULT CURRENT_TIMESTAMP()
);


-- ──────────────────────────────────────────────
-- 7. AUDIT TABLES
-- ──────────────────────────────────────────────
USE SCHEMA AUDIT;

CREATE TABLE IF NOT EXISTS PIPELINE_AUDIT_LOG (
    AUDIT_SK            INTEGER AUTOINCREMENT PRIMARY KEY,
    DAG_ID              VARCHAR(100),
    PARTITION_DATE      DATE,
    STAGE               VARCHAR(50),
    STATUS              VARCHAR(20),   -- SUCCESS, FAILED, SKIPPED
    ROWS_INGESTED       INTEGER,
    ROWS_REJECTED       INTEGER,
    AVG_DQ_SCORE        FLOAT,
    STARTED_AT          TIMESTAMP_NTZ,
    COMPLETED_AT        TIMESTAMP_NTZ,
    DURATION_SECONDS    FLOAT,
    ERROR_MESSAGE       VARCHAR(2000),
    PIPELINE_VERSION    VARCHAR(20),
    CREATED_AT          TIMESTAMP_NTZ  DEFAULT CURRENT_TIMESTAMP()
);

CREATE TABLE IF NOT EXISTS DATA_QUALITY_METRICS (
    DQ_SK               INTEGER AUTOINCREMENT PRIMARY KEY,
    TABLE_NAME          VARCHAR(100),
    PARTITION_DATE      DATE,
    METRIC_NAME         VARCHAR(100),
    METRIC_VALUE        FLOAT,
    THRESHOLD           FLOAT,
    PASSED              BOOLEAN,
    CHECKED_AT          TIMESTAMP_NTZ  DEFAULT CURRENT_TIMESTAMP()
);
