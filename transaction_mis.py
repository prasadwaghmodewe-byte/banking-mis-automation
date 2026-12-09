"""
Core business logic for the Banking Ad-hoc Transaction MIS.

This module is intentionally independent of Airflow and Gradio.
Expected input file: transactions_YYYYMMDD.csv
Completion contract: the upstream process creates a companion .done file
(e.g. transactions_20261208.csv.done) only after the CSV is fully written.
"""

from __future__ import annotations

import json
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any
import math
import re

import duckdb
import pandas as pd

REQUIRED_COLUMNS = [
    "Transaction_ID", "Customer_ID", "Transaction_Date",
    "Transaction_Type", "Amount", "Channel", "Status"
]
ALLOWED_CHANNELS = {"MOBILE": "Mobile", "INTERNET": "Internet", "BRANCH": "Branch"}
ALLOWED_TYPES = {"UPI": "UPI", "NEFT": "NEFT", "IMPS": "IMPS"}
ALLOWED_STATUSES = {"SUCCESS": "SUCCESS", "FAILED": "FAILED"}


class DataValidationError(ValueError):
    """Raised for deterministic input or business-rule validation failures."""


def _as_date(value: str | date) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    try:
        return datetime.strptime(str(value), "%Y-%m-%d").date()
    except (TypeError, ValueError) as exc:
        raise DataValidationError(f"Date must be in YYYY-MM-DD format: {value!r}") from exc


def validate_parameters(
    start_date: str | date,
    end_date: str | date,
    channel: str = "ALL",
    transaction_type: str = "ALL",
    min_amount: float = 0,
    status: str = "ALL",
) -> dict[str, Any]:
    start = _as_date(start_date)
    end = _as_date(end_date)
    if start > end:
        raise DataValidationError("Start date cannot be later than end date.")

    if isinstance(min_amount, bool):
        raise DataValidationError("Minimum amount must be a finite non-negative number.")
    try:
        amount = float(min_amount)
    except (TypeError, ValueError) as exc:
        raise DataValidationError("Minimum amount must be numeric.") from exc
    if not math.isfinite(amount) or amount < 0:
        raise DataValidationError("Minimum amount must be a finite non-negative number.")

    channel_key = str(channel).strip().upper()
    type_key = str(transaction_type).strip().upper()
    status_key = str(status).strip().upper()
    if channel_key != "ALL" and channel_key not in ALLOWED_CHANNELS:
        raise DataValidationError(f"Unsupported channel: {channel!r}")
    if type_key != "ALL" and type_key not in ALLOWED_TYPES:
        raise DataValidationError(f"Unsupported transaction type: {transaction_type!r}")
    if status_key != "ALL" and status_key not in ALLOWED_STATUSES:
        raise DataValidationError(f"Unsupported status: {status!r}")

    return {
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "channel": "ALL" if channel_key == "ALL" else ALLOWED_CHANNELS[channel_key],
        "transaction_type": "ALL" if type_key == "ALL" else ALLOWED_TYPES[type_key],
        "min_amount": amount,
        "status": "ALL" if status_key == "ALL" else ALLOWED_STATUSES[status_key],
    }


def get_expected_files(
    start_date: str | date,
    end_date: str | date,
    input_dir: str | Path,
) -> list[Path]:
    start, end = _as_date(start_date), _as_date(end_date)
    if start > end:
        raise DataValidationError("Start date cannot be later than end date.")
    folder = Path(input_dir)
    paths: list[Path] = []
    current = start
    while current <= end:
        paths.append(folder / f"transactions_{current:%Y%m%d}.csv")
        current += timedelta(days=1)
    return paths


def get_completion_marker(csv_path: str | Path) -> Path:
    path = Path(csv_path)
    return Path(str(path) + ".done")


def validate_and_load_files(file_paths: list[Path]) -> pd.DataFrame:
    if not file_paths:
        raise DataValidationError("No input files were selected.")
    missing = [p.name for p in file_paths if not p.is_file()]
    if missing:
        raise FileNotFoundError("Missing input files: " + ", ".join(missing))

    frames: list[pd.DataFrame] = []
    for path in file_paths:
        try:
            frame = pd.read_csv(path)
        except Exception as exc:
            raise DataValidationError(f"Could not read {path.name}: {exc}") from exc

        missing_columns = sorted(set(REQUIRED_COLUMNS) - set(frame.columns))
        if missing_columns:
            raise DataValidationError(f"{path.name} is missing columns: {missing_columns}")
        frame = frame[REQUIRED_COLUMNS].copy()

        frame["Transaction_ID"] = frame["Transaction_ID"].astype("string").str.strip()
        frame["Customer_ID"] = frame["Customer_ID"].astype("string").str.strip()
        if frame["Transaction_ID"].isna().any() or frame["Transaction_ID"].eq("").any():
            raise DataValidationError(f"{path.name} contains blank Transaction_ID values.")
        if frame["Customer_ID"].isna().any() or frame["Customer_ID"].eq("").any():
            raise DataValidationError(f"{path.name} contains blank Customer_ID values.")

        frame["Transaction_Date"] = pd.to_datetime(
            frame["Transaction_Date"], errors="coerce"
        ).dt.date
        if frame["Transaction_Date"].isna().any():
            raise DataValidationError(f"{path.name} contains invalid Transaction_Date values.")

        match = re.fullmatch(r"transactions_(\d{8})", path.stem)
        if not match:
            raise DataValidationError(f"Unexpected input filename: {path.name}")
        expected_day = datetime.strptime(match.group(1), "%Y%m%d").date()
        if not frame["Transaction_Date"].eq(expected_day).all():
            raise DataValidationError(
                f"{path.name} contains transaction dates that do not match its filename date."
            )

        frame["Amount"] = pd.to_numeric(frame["Amount"], errors="coerce")
        if frame["Amount"].isna().any() or not frame["Amount"].map(math.isfinite).all():
            raise DataValidationError(f"{path.name} contains blank or non-finite Amount values.")
        if frame["Amount"].lt(0).any():
            raise DataValidationError(f"{path.name} contains negative Amount values.")

        for column, allowed, label in [
            ("Channel", ALLOWED_CHANNELS, "channel"),
            ("Transaction_Type", ALLOWED_TYPES, "transaction type"),
            ("Status", ALLOWED_STATUSES, "status"),
        ]:
            normalized = frame[column].astype("string").str.strip().str.upper()
            invalid = sorted(set(normalized.dropna()) - set(allowed))
            if normalized.isna().any() or invalid:
                raise DataValidationError(
                    f"{path.name} contains invalid {label} values: {invalid or ['blank']}"
                )
            mapping = allowed
            frame[column] = normalized.map(mapping)

        frames.append(frame)

    combined = pd.concat(frames, ignore_index=True)
    duplicate_mask = combined["Transaction_ID"].duplicated(keep=False)
    if duplicate_mask.any():
        examples = combined.loc[duplicate_mask, "Transaction_ID"].head(10).tolist()
        raise DataValidationError(f"Duplicate Transaction_ID values found: {examples}")
    return combined


def _build_summaries(filtered: pd.DataFrame) -> dict[str, pd.DataFrame]:
    """
    Generate banking transaction MIS summaries using DuckDB.

    Returns:
        KPI Summary
        Daily Summary
        Channel Summary
        Type Summary
        Status Summary
        Top 10 Customers
    """

    con = duckdb.connect(database=":memory:")
    con.register("transactions", filtered)

    try:
        # -------------------------------------------------
        # 1. Overall KPI Summary
        # -------------------------------------------------

        kpi_summary = con.execute("""
            SELECT
                COUNT(*) AS transaction_count,

                COALESCE(SUM(Amount), 0) AS total_amount,

                COALESCE(SUM(
                    CASE WHEN Status = 'SUCCESS' THEN 1 ELSE 0 END
                ), 0) AS successful_count,

                COALESCE(SUM(
                    CASE WHEN Status = 'FAILED' THEN 1 ELSE 0 END
                ), 0) AS failed_count,

                COALESCE(SUM(
                    CASE WHEN Status = 'SUCCESS' THEN Amount ELSE 0 END
                ), 0) AS successful_amount,

                COALESCE(SUM(
                    CASE WHEN Status = 'FAILED' THEN Amount ELSE 0 END
                ), 0) AS failed_amount,

                COALESCE(AVG(Amount), 0) AS average_ticket_size

            FROM transactions
        """).df()

        kpi_summary["success_rate_pct"] = (
            kpi_summary["successful_count"]
            / kpi_summary["transaction_count"].replace(0, 1)
        ) * 100

        kpi_summary["failure_rate_pct"] = (
            kpi_summary["failed_count"]
            / kpi_summary["transaction_count"].replace(0, 1)
        ) * 100

        # -------------------------------------------------
        # 2. Daily Summary
        # -------------------------------------------------

        daily_summary = con.execute("""
            SELECT
                CAST(Transaction_Date AS DATE) AS transaction_date,
                COUNT(*) AS transaction_count,
                COALESCE(SUM(Amount), 0) AS total_amount,

                COALESCE(SUM(
                    CASE WHEN Status = 'SUCCESS' THEN 1 ELSE 0 END
                ), 0) AS successful_count,

                COALESCE(SUM(
                    CASE WHEN Status = 'FAILED' THEN 1 ELSE 0 END
                ), 0) AS failed_count

            FROM transactions

            GROUP BY CAST(Transaction_Date AS DATE)
            ORDER BY transaction_date
        """).df()

        daily_summary["success_rate_pct"] = (
            daily_summary["successful_count"]
            / daily_summary["transaction_count"].replace(0, 1)
        ) * 100

        # -------------------------------------------------
        # 3. Channel Summary
        # -------------------------------------------------

        channel_summary = con.execute("""
            SELECT
                Channel,
                COUNT(*) AS transaction_count,
                COALESCE(SUM(Amount), 0) AS total_amount,

                COALESCE(SUM(
                    CASE WHEN Status = 'SUCCESS' THEN 1 ELSE 0 END
                ), 0) AS successful_count,

                COALESCE(SUM(
                    CASE WHEN Status = 'FAILED' THEN 1 ELSE 0 END
                ), 0) AS failed_count,

                COALESCE(AVG(Amount), 0) AS average_ticket_size

            FROM transactions

            GROUP BY Channel
            ORDER BY total_amount DESC
        """).df()

        channel_summary["contribution_pct"] = (
            channel_summary["total_amount"]
            / kpi_summary["total_amount"].replace(0, 1).iloc[0]
        ) * 100

        channel_summary["success_rate_pct"] = (
            channel_summary["successful_count"]
            / channel_summary["transaction_count"].replace(0, 1)
        ) * 100

        # -------------------------------------------------
        # 4. Transaction Type Summary
        # -------------------------------------------------

        type_summary = con.execute("""
            SELECT
                Transaction_Type,
                COUNT(*) AS transaction_count,
                COALESCE(SUM(Amount), 0) AS total_amount,

                COALESCE(SUM(
                    CASE WHEN Status = 'SUCCESS' THEN 1 ELSE 0 END
                ), 0) AS successful_count,

                COALESCE(SUM(
                    CASE WHEN Status = 'FAILED' THEN 1 ELSE 0 END
                ), 0) AS failed_count,

                COALESCE(AVG(Amount), 0) AS average_ticket_size

            FROM transactions

            GROUP BY Transaction_Type
            ORDER BY total_amount DESC
        """).df()

        type_summary["contribution_pct"] = (
            type_summary["total_amount"]
            / kpi_summary["total_amount"].replace(0, 1).iloc[0]
        ) * 100

        type_summary["success_rate_pct"] = (
            type_summary["successful_count"]
            / type_summary["transaction_count"].replace(0, 1)
        ) * 100

        # -------------------------------------------------
        # 5. Status Summary
        # -------------------------------------------------

        status_summary = con.execute("""
            SELECT
                Status,
                COUNT(*) AS transaction_count,
                COALESCE(SUM(Amount), 0) AS total_amount

            FROM transactions

            GROUP BY Status
            ORDER BY transaction_count DESC
        """).df()

        # -------------------------------------------------
        # 6. Top 10 Customers
        # -------------------------------------------------

        top_customers = con.execute("""
            SELECT
                Customer_ID,
                COUNT(*) AS transaction_count,
                COALESCE(SUM(Amount), 0) AS total_amount

            FROM transactions

            GROUP BY Customer_ID
            ORDER BY total_amount DESC
            LIMIT 10
        """).df()

        return {
            "KPI Summary": kpi_summary,
            "Daily Summary": daily_summary,
            "Channel Summary": channel_summary,
            "Type Summary": type_summary,
            "Status Summary": status_summary,
            "Top 10 Customers": top_customers
        }

    finally:
        con.close()


def _independent_reconciliation(raw: pd.DataFrame, filtered: pd.DataFrame,
                                summaries: dict[str, pd.DataFrame]) -> None:
    # Independent Pandas calculations are compared with DuckDB output.
    if int(summaries["KPI Summary"].loc[0, "transaction_count"]) != len(filtered):
        raise DataValidationError("Reconciliation failed: transaction count mismatch.")
    duck_total = float(summaries["KPI Summary"].loc[0, "total_amount"])
    pandas_total = float(filtered["Amount"].sum())
    if not math.isclose(duck_total, pandas_total, rel_tol=1e-9, abs_tol=0.01):
        raise DataValidationError("Reconciliation failed: transaction amount mismatch.")
    if len(raw) != int(raw["Status"].isin(["SUCCESS", "FAILED"]).sum()):
        raise DataValidationError("Reconciliation failed: unexpected transaction status.")


def export_mis_report(
    summaries: dict[str, pd.DataFrame],
    detail_df: pd.DataFrame,
    output_dir: str | Path,
    parameters: dict[str, Any],
    run_id: str = "local",
) -> Path:
    output_folder = Path(output_dir)
    output_folder.mkdir(parents=True, exist_ok=True)
    safe_run_id = re.sub(r"[^A-Za-z0-9_.-]+", "_", str(run_id))[:80]
    filename = (
        f"MIS_{parameters['start_date']}_{parameters['end_date']}_{safe_run_id}.xlsx"
    )
    output_path = output_folder / filename
    params_df = pd.DataFrame(
        [{"Parameter": key, "Value": str(value)} for key, value in parameters.items()]
    )

    # Excel worksheets support at most 1,048,576 rows including the header.
    excel_detail_limit = 1_048_575
    detail_to_export = detail_df.head(excel_detail_limit)
    with pd.ExcelWriter(output_path, engine="openpyxl") as writer:
        for sheet_name, summary_df in summaries.items():
            summary_df.to_excel(writer, sheet_name=sheet_name[:31], index=False)
        detail_to_export.to_excel(writer, sheet_name="Filtered Transactions", index=False)
        params_df.to_excel(writer, sheet_name="Run Parameters", index=False)
        if len(detail_df) > excel_detail_limit:
            pd.DataFrame([{
                "Message": f"Excel detail sheet capped at {excel_detail_limit:,} rows.",
                "Full detail file": str(output_path.with_suffix(".csv")),
            }]).to_excel(writer, sheet_name="Export Note", index=False)

        for ws in writer.book.worksheets:
            ws.freeze_panes = "A2"
            ws.auto_filter.ref = ws.dimensions
            for column_cells in ws.columns:
                max_length = min(
                    max((len(str(cell.value)) if cell.value is not None else 0)
                        for cell in column_cells) + 2,
                    36,
                )
                ws.column_dimensions[column_cells[0].column_letter].width = max(12, max_length)

    if len(detail_df) > excel_detail_limit:
        detail_df.to_csv(output_path.with_suffix(".csv"), index=False)
    return output_path


def run_transaction_mis(
    start_date: str | date,
    end_date: str | date,
    channel: str = "ALL",
    transaction_type: str = "ALL",
    min_amount: float = 0,
    status: str = "ALL",
    input_dir: str | Path = "data/inbound",
    report_dir: str | Path = "reports",
    run_id: str = "local",
    require_completion_markers: bool = True,
    export_excel: bool = False,
) -> dict[str, Any]:

    # 1. Validate input parameters
    params = validate_parameters(
        start_date, end_date, channel, transaction_type, min_amount, status
    )

    # 2. Identify expected input files
    files = get_expected_files(
        params["start_date"],
        params["end_date"],
        input_dir,
    )

    # 3. Validate input file availability
    missing = [p.name for p in files if not p.is_file()]

    if missing:
        raise FileNotFoundError(
            "Missing input files: " + ", ".join(missing)
        )

    # 4. Validate completion markers
    if require_completion_markers:
        missing_markers = [
            get_completion_marker(p).name
            for p in files
            if not get_completion_marker(p).is_file()
        ]

        if missing_markers:
            raise FileNotFoundError(
                "Missing file-completion markers: "
                + ", ".join(missing_markers)
            )

    # 5. Load and validate transaction data
    raw = validate_and_load_files(files)

    # 6. Apply business filters
    filtered = raw.copy()

    if params["channel"] != "ALL":
        filtered = filtered[
            filtered["Channel"] == params["channel"]
        ]

    if params["transaction_type"] != "ALL":
        filtered = filtered[
            filtered["Transaction_Type"] == params["transaction_type"]
        ]

    if params["status"] != "ALL":
        filtered = filtered[
            filtered["Status"] == params["status"]
        ]

    filtered = filtered[
        filtered["Amount"] >= params["min_amount"]
    ].copy()

    # 7. Generate summaries using DuckDB
    summaries = _build_summaries(filtered)

    # 8. Perform independent reconciliation
    _independent_reconciliation(raw, filtered, summaries)

    # 9. Prepare execution metadata
    run_parameters = {
        **params,
        "files_processed": len(files),
        "rows_before_filters": len(raw),
        "rows_after_filters": len(filtered),
        "rows_excluded_by_filters": len(raw) - len(filtered),
        "completion_markers_required": require_completion_markers,
    }

    # 10. Optionally export the MIS to Excel
    excel_path = None

    if export_excel:
        excel_path = export_mis_report(
            summaries=summaries,
            detail_df=filtered,
            output_dir=report_dir,
            parameters=run_parameters,
            run_id=run_id,
        )


    # 11. Convert DataFrames into JSON-compatible records
    def dataframe_to_records(df: pd.DataFrame) -> list[dict]:
        return json.loads(
            df.to_json(
                orient="records",
                date_format="iso",
            )
        )

    # 12. Return structured results
    results = {
        "run_id": run_id,
        "excel_report": str(excel_path) if excel_path else None,

        "parameters": json.loads(
            pd.DataFrame([run_parameters]).to_json(
                orient="records",
                date_format="iso",
            )
        )[0],

        "kpis": dataframe_to_records(
            summaries["KPI Summary"]
        ),

        "daily_summary": dataframe_to_records(
            summaries["Daily Summary"]
        ),

        "channel_summary": dataframe_to_records(
            summaries["Channel Summary"]
        ),

        "type_summary": dataframe_to_records(
            summaries["Type Summary"]
        ),

        "status_summary": dataframe_to_records(
            summaries["Status Summary"]
        ),

        "top_customers": dataframe_to_records(
            summaries["Top 10 Customers"]
        ),

        "transaction_preview": dataframe_to_records(
            filtered.nlargest(100, "Amount")
        ),

        "execution_summary": {
            "files_processed": len(files),
            "rows_before_filters": len(raw),
            "rows_after_filters": len(filtered),
            "rows_excluded_by_filters": len(raw) - len(filtered),
            "preview_records": min(len(filtered), 100),
        },
    }

    return results
