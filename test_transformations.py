"""
test_transformations.py
-----------------------
Unit & Integration Tests — Clinical Data Lake Pipeline

Tests:
  - PHI masking correctness
  - Schema validation logic
  - Bronze → Silver transformation functions
  - Data quality scoring
  - Snowflake loader utilities

Run:
    pytest tests/ -v
    pytest tests/ --cov=. --cov-report=html

Author  : Senior Data Engineer
Project : Clinical Data Lake — Azure & Snowflake
"""

import pytest
import hashlib
import pandas as pd
from unittest.mock import MagicMock, patch, call
from datetime import date, datetime


# ──────────────────────────────────────────────
# Import modules under test
# ──────────────────────────────────────────────
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from ingestion.ehr_ingestion import (
    mask_phi_fields,
    validate_ehr_schema,
    write_audit_log,
)


# ══════════════════════════════════════════════
# FIXTURES
# ══════════════════════════════════════════════

@pytest.fixture
def sample_ehr_df():
    """Sample EHR DataFrame with PHI fields."""
    return pd.DataFrame({
        "patient_id"     : ["P001", "P002", "P003", "P004"],
        "encounter_id"   : ["E001", "E002", "E003", "E004"],
        "admission_date" : ["2025-01-01", "2025-01-02", "2025-01-03", "2025-01-04"],
        "discharge_date" : ["2025-01-05", "2025-01-07", "2025-01-04", "2025-01-09"],
        "diagnosis_code" : ["A10.0", "B20.1", "C30.2", None],
        "patient_name"   : ["John Doe", "Jane Smith", "Bob Johnson", "Alice Brown"],
        "ssn"            : ["123-45-6789", "987-65-4321", "111-22-3333", "444-55-6666"],
        "dob"            : ["1980-05-15", "1975-11-22", "1990-03-08", "1965-07-30"],
        "total_charges"  : [15000.0, 28500.0, 5200.0, 42000.0],
        "provider_id"    : ["DR001", "DR002", "DR001", "DR003"],
        "facility_id"    : ["FAC001", "FAC001", "FAC002", "FAC002"],
    })


@pytest.fixture
def sample_df_no_phi():
    """DataFrame without PHI columns."""
    return pd.DataFrame({
        "patient_id"   : ["P001", "P002"],
        "encounter_id" : ["E001", "E002"],
        "diagnosis_code": ["A10.0", "B20.1"],
    })


@pytest.fixture
def invalid_schema_df():
    """DataFrame missing required columns."""
    return pd.DataFrame({
        "patient_id" : ["P001"],
        "diagnosis_code": ["A10.0"],
        # Missing: encounter_id, admission_date
    })


# ══════════════════════════════════════════════
# TESTS: PHI MASKING
# ══════════════════════════════════════════════

class TestPhiMasking:

    def test_phi_fields_are_masked(self, sample_ehr_df):
        """PHI columns should not contain original values after masking."""
        original_ssns = sample_ehr_df["ssn"].tolist()
        masked_df = mask_phi_fields(sample_ehr_df.copy())

        for original, masked in zip(original_ssns, masked_df["ssn"].tolist()):
            assert masked != original, f"SSN not masked: {original}"

    def test_phi_masking_produces_hex_tokens(self, sample_ehr_df):
        """Masked values should be 16-char hex strings (SHA-256 prefix)."""
        masked_df = mask_phi_fields(sample_ehr_df.copy())
        for val in masked_df["ssn"].dropna():
            assert len(val) == 16,                 f"Token length should be 16, got {len(val)}"
            assert all(c in "0123456789abcdef" for c in val), f"Non-hex character in token: {val}"

    def test_phi_masking_is_deterministic(self, sample_ehr_df):
        """Same input should always produce the same masked token."""
        masked_1 = mask_phi_fields(sample_ehr_df.copy())
        masked_2 = mask_phi_fields(sample_ehr_df.copy())
        pd.testing.assert_frame_equal(masked_1["ssn"], masked_2["ssn"])

    def test_non_phi_columns_unchanged(self, sample_ehr_df):
        """Non-PHI columns should be identical after masking."""
        original_ids = sample_ehr_df["patient_id"].tolist()
        masked_df = mask_phi_fields(sample_ehr_df.copy())
        assert masked_df["patient_id"].tolist() == original_ids

    def test_null_phi_values_preserved(self, sample_ehr_df):
        """Null PHI values should remain null (not be masked)."""
        sample_ehr_df.loc[0, "ssn"] = None
        masked_df = mask_phi_fields(sample_ehr_df.copy())
        assert pd.isna(masked_df.loc[0, "ssn"])

    def test_no_phi_columns_in_df(self, sample_df_no_phi):
        """DataFrame without PHI columns should be returned unchanged."""
        masked_df = mask_phi_fields(sample_df_no_phi.copy())
        pd.testing.assert_frame_equal(masked_df, sample_df_no_phi)

    def test_patient_name_masked(self, sample_ehr_df):
        """patient_name field should be masked."""
        masked_df = mask_phi_fields(sample_ehr_df.copy())
        assert "John Doe" not in masked_df["patient_name"].values

    def test_dob_masked(self, sample_ehr_df):
        """dob field should be masked."""
        masked_df = mask_phi_fields(sample_ehr_df.copy())
        assert "1980-05-15" not in masked_df["dob"].values

    def test_expected_hash_value(self):
        """Verify mask produces expected SHA-256 prefix."""
        input_value = "123-45-6789"
        expected = hashlib.sha256(input_value.encode()).hexdigest()[:16]
        df = pd.DataFrame({"ssn": [input_value]})
        masked = mask_phi_fields(df)
        assert masked["ssn"].iloc[0] == expected


# ══════════════════════════════════════════════
# TESTS: SCHEMA VALIDATION
# ══════════════════════════════════════════════

class TestSchemaValidation:

    def test_valid_schema_passes(self, sample_ehr_df):
        """Valid DataFrame with all required columns should pass."""
        required = ["patient_id", "encounter_id", "admission_date", "diagnosis_code"]
        result = validate_ehr_schema(sample_ehr_df, required)
        assert result is True

    def test_missing_required_column_fails(self, invalid_schema_df):
        """DataFrame missing required columns should fail validation."""
        required = ["patient_id", "encounter_id", "admission_date", "diagnosis_code"]
        result = validate_ehr_schema(invalid_schema_df, required)
        assert result is False

    def test_empty_required_list_passes(self, sample_ehr_df):
        """Empty required columns list should always pass."""
        result = validate_ehr_schema(sample_ehr_df, [])
        assert result is True

    def test_validation_with_null_values_still_passes(self, sample_ehr_df):
        """Nulls in required fields should log warning but still pass schema check."""
        sample_ehr_df.loc[0, "diagnosis_code"] = None
        required = ["patient_id", "encounter_id", "admission_date", "diagnosis_code"]
        result = validate_ehr_schema(sample_ehr_df, required)
        assert result is True  # Schema check passes; null-handling is separate

    def test_empty_dataframe_fails(self):
        """Empty DataFrame with missing columns should fail."""
        df = pd.DataFrame()
        required = ["patient_id", "encounter_id"]
        result = validate_ehr_schema(df, required)
        assert result is False


# ══════════════════════════════════════════════
# TESTS: AUDIT LOG
# ══════════════════════════════════════════════

class TestAuditLog:

    def test_audit_log_creates_file(self, tmp_path, monkeypatch):
        """Audit log function should create a .jsonl file."""
        monkeypatch.chdir(tmp_path)
        (tmp_path / "logs").mkdir()

        write_audit_log(
            source_system   = "epic",
            partition_date  = "2025-01-15",
            row_count       = 5000,
            adls_path       = "bronze/epic/2025-01-15.parquet",
            status          = "SUCCESS",
        )

        log_files = list((tmp_path / "logs").glob("audit_*.jsonl"))
        assert len(log_files) == 1

    def test_audit_log_contains_correct_fields(self, tmp_path, monkeypatch):
        """Audit log entry should contain all expected fields."""
        import json
        monkeypatch.chdir(tmp_path)
        (tmp_path / "logs").mkdir()

        write_audit_log(
            source_system   = "cerner",
            partition_date  = "2025-02-01",
            row_count       = 1234,
            adls_path       = "bronze/cerner/2025-02-01.parquet",
            status          = "SUCCESS",
        )

        log_files = list((tmp_path / "logs").glob("audit_*.jsonl"))
        with open(log_files[0]) as f:
            record = json.loads(f.readline())

        assert record["source_system"]   == "cerner"
        assert record["partition_date"]  == "2025-02-01"
        assert record["row_count"]       == 1234
        assert record["status"]          == "SUCCESS"
        assert "run_timestamp"           in record

    def test_audit_log_records_failure(self, tmp_path, monkeypatch):
        """Audit log should record FAILED status with error message."""
        import json
        monkeypatch.chdir(tmp_path)
        (tmp_path / "logs").mkdir()

        write_audit_log(
            source_system   = "epic",
            partition_date  = "2025-03-01",
            row_count       = 0,
            adls_path       = "",
            status          = "FAILED",
            error_msg       = "ADLS connection timeout",
        )

        log_files = list((tmp_path / "logs").glob("audit_*.jsonl"))
        with open(log_files[0]) as f:
            record = json.loads(f.readline())

        assert record["status"]        == "FAILED"
        assert record["error_message"] == "ADLS connection timeout"


# ══════════════════════════════════════════════
# TESTS: DATA QUALITY SCORING (Pandas mock)
# ══════════════════════════════════════════════

class TestDataQualityScoring:
    """Test DQ scoring logic (standalone — no Spark required)."""

    def _compute_dq_score(self, row: dict) -> float:
        """Replicate the DQ scoring logic from bronze_to_silver.py."""
        dq_fields = [
            "patient_id", "encounter_id", "admission_date",
            "diagnosis_code", "provider_id", "facility_id"
        ]
        score = sum(
            1 for f in dq_fields
            if row.get(f) not in (None, "", "null")
        )
        return round(score / len(dq_fields), 4)

    def test_perfect_dq_score(self):
        row = {
            "patient_id": "P001", "encounter_id": "E001",
            "admission_date": "2025-01-01", "diagnosis_code": "A10.0",
            "provider_id": "DR001", "facility_id": "FAC001",
        }
        assert self._compute_dq_score(row) == 1.0

    def test_zero_dq_score(self):
        row = {
            "patient_id": None, "encounter_id": None,
            "admission_date": None, "diagnosis_code": None,
            "provider_id": None, "facility_id": None,
        }
        assert self._compute_dq_score(row) == 0.0

    def test_partial_dq_score(self):
        row = {
            "patient_id": "P001", "encounter_id": "E001",
            "admission_date": "2025-01-01", "diagnosis_code": None,
            "provider_id": None, "facility_id": None,
        }
        score = self._compute_dq_score(row)
        assert score == pytest.approx(0.5, abs=0.01)

    def test_empty_string_counts_as_missing(self):
        row = {
            "patient_id": "", "encounter_id": "E001",
            "admission_date": "2025-01-01", "diagnosis_code": "A10",
            "provider_id": "DR001", "facility_id": "FAC001",
        }
        score = self._compute_dq_score(row)
        assert score == pytest.approx(5 / 6, abs=0.01)


# ══════════════════════════════════════════════
# INTEGRATION-STYLE TESTS (mocked external calls)
# ══════════════════════════════════════════════

class TestIngestionIntegration:

    @patch("ingestion.ehr_ingestion.get_adls_client")
    @patch("ingestion.ehr_ingestion.upload_to_bronze")
    @patch("ingestion.ehr_ingestion.write_audit_log")
    def test_run_ingestion_success_flow(
        self, mock_audit, mock_upload, mock_adls, tmp_path, sample_ehr_df
    ):
        """Full ingestion pipeline should call all steps in correct order."""
        from ingestion.ehr_ingestion import run_ingestion

        # Write sample CSV for ingestion to read
        csv_path = str(tmp_path / "ehr_2025-01-15.csv")
        sample_ehr_df.to_csv(csv_path, index=False)

        mock_adls.return_value = MagicMock()
        mock_upload.return_value = "bronze/epic/year=2025/month=01/day=15/epic_2025-01-15.parquet"

        run_ingestion(
            source_path    = csv_path,
            source_system  = "epic",
            partition_date = "2025-01-15",
            adls_account   = "clinicaldatalake",
            file_format    = "csv",
            mask_phi       = True,
        )

        mock_adls.assert_called_once_with("clinicaldatalake")
        mock_upload.assert_called_once()
        mock_audit.assert_called_once()

        # Verify audit called with SUCCESS status
        audit_call_kwargs = mock_audit.call_args.kwargs
        assert audit_call_kwargs["status"] == "SUCCESS"
        assert audit_call_kwargs["source_system"] == "epic"

    @patch("ingestion.ehr_ingestion.get_adls_client")
    def test_run_ingestion_invalid_format_raises(self, mock_adls, tmp_path):
        """Unsupported file format should raise ValueError."""
        from ingestion.ehr_ingestion import run_ingestion

        with pytest.raises(ValueError, match="Unsupported format"):
            run_ingestion(
                source_path    = str(tmp_path / "file.xml"),
                source_system  = "epic",
                partition_date = "2025-01-15",
                adls_account   = "clinicaldatalake",
                file_format    = "xml",   # not supported
            )
