from datetime import date
from pathlib import Path

import pandas as pd
import pytest

from scripts.transaction_mis import (
    DataValidationError,
    get_expected_files,
    get_completion_marker,
    validate_parameters,
    validate_and_load_files,
    run_transaction_mis,
    _build_summaries,
)


COLUMNS = [
    "Transaction_ID",
    "Customer_ID",
    "Transaction_Date",
    "Transaction_Type",
    "Amount",
    "Channel",
    "Status",
]


def write_day(folder: Path, day="2026-12-01", rows=None, marker=True):
    folder.mkdir(parents=True, exist_ok=True)

    rows = rows or [{
        "Transaction_ID": "T001",
        "Customer_ID": "C001",
        "Transaction_Date": day,
        "Transaction_Type": "UPI",
        "Amount": 500,
        "Channel": "Mobile",
        "Status": "SUCCESS",
    }]

    csv_path = folder / f"transactions_{day.replace('-', '')}.csv"

    pd.DataFrame(rows, columns=COLUMNS).to_csv(
        csv_path,
        index=False,
    )

    if marker:
        get_completion_marker(csv_path).write_text(
            "complete",
            encoding="utf-8",
        )

    return csv_path


# --------------------------------------------------
# Test 1: Expected files accept string and date inputs
# --------------------------------------------------

def test_get_expected_files_accepts_string_and_date(tmp_path):
    a = get_expected_files(
        "2026-12-01",
        "2026-12-02",
        tmp_path,
    )

    b = get_expected_files(
        date(2026, 12, 1),
        date(2026, 12, 2),
        tmp_path,
    )

    assert a == b
    assert len(a) == 2


# --------------------------------------------------
# Test 2: Reject start date after end date
# --------------------------------------------------

def test_rejects_start_after_end():
    with pytest.raises(DataValidationError):
        validate_parameters(
            "2026-12-02",
            "2026-12-01",
        )


# --------------------------------------------------
# Test 3: Reject NaN minimum amount
# --------------------------------------------------

def test_rejects_nan_minimum_amount():
    with pytest.raises(DataValidationError):
        validate_parameters(
            "2026-12-01",
            "2026-12-01",
            min_amount=float("nan"),
        )


# --------------------------------------------------
# Test 4: Reject boolean minimum amount
# --------------------------------------------------

def test_rejects_boolean_minimum_amount():
    with pytest.raises(DataValidationError):
        validate_parameters(
            "2026-12-01",
            "2026-12-01",
            min_amount=True,
        )


# --------------------------------------------------
# Test 5: Reject missing required columns
# --------------------------------------------------

def test_rejects_missing_required_column(tmp_path):
    path = tmp_path / "transactions_20261201.csv"

    pd.DataFrame([
        {"Transaction_ID": "T1"}
    ]).to_csv(path, index=False)

    with pytest.raises(
        DataValidationError,
        match="missing columns",
    ):
        validate_and_load_files([path])


# --------------------------------------------------
# Test 6: Reject filename and transaction date mismatch
# --------------------------------------------------

def test_rejects_filename_date_mismatch(tmp_path):
    path = write_day(tmp_path)

    df = pd.read_csv(path)
    df["Transaction_Date"] = "2026-12-02"

    df.to_csv(path, index=False)

    with pytest.raises(
        DataValidationError,
        match="do not match",
    ):
        validate_and_load_files([path])


# --------------------------------------------------
# Test 7: Reject duplicate transaction IDs across files
# --------------------------------------------------

def test_rejects_duplicate_transaction_ids_across_files(tmp_path):
    row1 = {
        "Transaction_ID": "DUP",
        "Customer_ID": "C001",
        "Transaction_Date": "2026-12-01",
        "Transaction_Type": "UPI",
        "Amount": 500,
        "Channel": "Mobile",
        "Status": "SUCCESS",
    }

    row2 = {
        **row1,
        "Transaction_Date": "2026-12-02",
    }

    p1 = write_day(
        tmp_path,
        "2026-12-01",
        [row1],
    )

    p2 = write_day(
        tmp_path,
        "2026-12-02",
        [row2],
    )

    with pytest.raises(
        DataValidationError,
        match="Duplicate",
    ):
        validate_and_load_files([p1, p2])


# --------------------------------------------------
# Test 8: Verify report generation and filters
# --------------------------------------------------

def test_run_generates_report_and_applies_filters(tmp_path):
    inbound = tmp_path / "inbound"

    rows = [
        {
            "Transaction_ID": "T1",
            "Customer_ID": "C1",
            "Transaction_Date": "2026-12-01",
            "Transaction_Type": "UPI",
            "Amount": 500,
            "Channel": "Mobile",
            "Status": "SUCCESS",
        },
        {
            "Transaction_ID": "T2",
            "Customer_ID": "C2",
            "Transaction_Date": "2026-12-01",
            "Transaction_Type": "NEFT",
            "Amount": 100,
            "Channel": "Branch",
            "Status": "FAILED",
        },
    ]

    write_day(inbound, rows=rows)

    output = run_transaction_mis(
        "2026-12-01",
        "2026-12-01",
        channel="Mobile",
        min_amount=500,
        input_dir=inbound,
        run_id="test-run",
    )

    assert isinstance(output, dict)
    assert output["run_id"] == "test-run"

    assert output["kpis"][0]["transaction_count"] == 1
    assert output["kpis"][0]["total_amount"] == 500

    assert len(output["transaction_preview"]) == 1
    assert output["transaction_preview"][0]["Transaction_ID"] == "T1"

    assert output["execution_summary"]["rows_before_filters"] == 2
    assert output["execution_summary"]["rows_after_filters"] == 1


# --------------------------------------------------
# Test 9: Require completion marker
# --------------------------------------------------

def test_requires_completion_marker(tmp_path):
    inbound = tmp_path / "inbound"
    reports = tmp_path / "reports"

    write_day(
        inbound,
        marker=False,
    )

    with pytest.raises(
        FileNotFoundError,
        match="completion markers",
    ):
        run_transaction_mis(
            "2026-12-01",
            "2026-12-01",
            input_dir=inbound,
            report_dir=reports,
        )


# --------------------------------------------------
# Test 10: Empty DataFrame summary handling
# --------------------------------------------------

def test_build_summaries_handles_empty_dataframe():
    empty_df = pd.DataFrame(columns=COLUMNS)

    summaries = _build_summaries(empty_df)

    # KPI checks
    assert summaries["KPI Summary"].iloc[0]["transaction_count"] == 0
    assert summaries["KPI Summary"].iloc[0]["total_amount"] == 0
    assert summaries["KPI Summary"].iloc[0]["success_rate_pct"] == 0
    assert summaries["KPI Summary"].iloc[0]["failure_rate_pct"] == 0

    # Grouped summaries should be empty
    assert summaries["Daily Summary"].empty
    assert summaries["Channel Summary"].empty
    assert summaries["Type Summary"].empty
    assert summaries["Status Summary"].empty
    assert summaries["Top 10 Customers"].empty

def test_combined_business_filters(tmp_path):
    inbound = tmp_path / "inbound"

    rows = [
        {
            "Transaction_ID": "T1",
            "Customer_ID": "C1",
            "Transaction_Date": "2026-12-01",
            "Transaction_Type": "UPI",
            "Amount": 700,
            "Channel": "Mobile",
            "Status": "SUCCESS",
        },
        {
            "Transaction_ID": "T2",
            "Customer_ID": "C2",
            "Transaction_Date": "2026-12-01",
            "Transaction_Type": "UPI",
            "Amount": 900,
            "Channel": "Branch",
            "Status": "SUCCESS",
        },
        {
            "Transaction_ID": "T3",
            "Customer_ID": "C3",
            "Transaction_Date": "2026-12-01",
            "Transaction_Type": "UPI",
            "Amount": 800,
            "Channel": "Mobile",
            "Status": "FAILED",
        },
        {
            "Transaction_ID": "T4",
            "Customer_ID": "C4",
            "Transaction_Date": "2026-12-01",
            "Transaction_Type": "NEFT",
            "Amount": 600,
            "Channel": "Mobile",
            "Status": "SUCCESS",
        },
        {
            "Transaction_ID": "T5",
            "Customer_ID": "C5",
            "Transaction_Date": "2026-12-01",
            "Transaction_Type": "UPI",
            "Amount": 300,
            "Channel": "Mobile",
            "Status": "SUCCESS",
        },
    ]

    write_day(inbound, rows=rows)

    output = run_transaction_mis(
        "2026-12-01",
        "2026-12-01",
        channel="Mobile",
        transaction_type="UPI",
        status="SUCCESS",
        min_amount=500,
        input_dir=inbound,
        run_id="combined-filter-test",
    )

    assert output["kpis"][0]["transaction_count"] == 1

    assert len(output["transaction_preview"]) == 1
    assert output["transaction_preview"][0]["Transaction_ID"] == "T1"