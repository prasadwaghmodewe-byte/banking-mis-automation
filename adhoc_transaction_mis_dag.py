"""Airflow DAG: parameter-driven Banking Ad-hoc Transaction MIS."""
from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path
import logging
import os

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from airflow.exceptions import AirflowFailException
from airflow.sensors.python import PythonSensor

DAG_ID = "adhoc_banking_transaction_mis"
INPUT_DIR = Path(os.getenv("BANKING_MIS_INPUT_DIR", "/opt/airflow/data/inbound"))
REPORT_DIR = Path(os.getenv("BANKING_MIS_REPORT_DIR", "/opt/airflow/reports"))
SCRIPTS_DIR = Path(os.getenv("BANKING_MIS_SCRIPTS_DIR", "/opt/airflow/scripts"))


def _load_business_module():
    import sys
    scripts = str(SCRIPTS_DIR)
    if scripts not in sys.path:
        sys.path.insert(0, scripts)
    from transaction_mis import (
        DataValidationError, get_expected_files, get_completion_marker,
        validate_parameters, run_transaction_mis,
    )
    return DataValidationError, get_expected_files, get_completion_marker, validate_parameters, run_transaction_mis


def _requested_parameters(context):
    # Trigger-time conf takes precedence; DAG Params supply defaults in the UI.
    conf = (context.get("dag_run").conf or {}) if context.get("dag_run") else {}
    params = context.get("params", {})
    merged = dict(params)
    merged.update(conf)
    return merged


def validate_request(**context):
    DataValidationError, _, _, validate_parameters, _ = _load_business_module()
    raw = _requested_parameters(context)
    try:
        validated = validate_parameters(
            raw.get("start_date"), raw.get("end_date"),
            raw.get("channel", "ALL"),
            raw.get("transaction_type", "ALL"),
            raw.get("min_amount", 0),
            raw.get("status", "ALL"),
        )
    except DataValidationError as exc:
        raise AirflowFailException(str(exc)) from exc
    context["ti"].xcom_push(key="validated_params", value=validated)
    return validated


def all_files_complete(**context):
    _, get_expected_files, get_completion_marker, _, _ = _load_business_module()
    params = context["ti"].xcom_pull(task_ids="validate_request", key="validated_params")
    if not params:
        raise AirflowFailException("Validated request parameters were not found in XCom.")
    expected = get_expected_files(params["start_date"], params["end_date"], INPUT_DIR)
    missing = [p.name for p in expected
               if not p.is_file() or not get_completion_marker(p).is_file()]
    if missing:
        logging.info("Waiting for completed daily files: %s", ", ".join(missing))
        return False
    return True


def generate_report(**context):
    DataValidationError, _, _, _, run_transaction_mis = _load_business_module()
    params = context["ti"].xcom_pull(task_ids="validate_request", key="validated_params")
    if not params:
        raise AirflowFailException("Validated request parameters were not found in XCom.")
    dag_run = context["dag_run"]
    try:
        report_path = run_transaction_mis(
            **params,
            input_dir=INPUT_DIR,
            report_dir=REPORT_DIR,
            run_id=dag_run.run_id,
            require_completion_markers=True,
        )
    except DataValidationError as exc:
        raise AirflowFailException(str(exc)) from exc
    logging.info("MIS report generated: %s", report_path)
    return report_path


default_args = {
    "owner": "banking_analytics",
    "retries": 1,
    "retry_delay": timedelta(minutes=3),
}

with DAG(
    dag_id=DAG_ID,
    description="Generate an ad-hoc transaction MIS for selected dates and filters.",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={
        "start_date": Param("2026-12-03", type="string", format="date"),
        "end_date": Param("2026-12-08", type="string", format="date"),
        "channel": Param("ALL", type="string", enum=["ALL", "Mobile", "Internet", "Branch"]),
        "transaction_type": Param("ALL", type="string", enum=["ALL", "UPI", "NEFT", "IMPS"]),
        "min_amount": Param(0, type="number", minimum=0),
        "status": Param("ALL", type="string", enum=["ALL", "SUCCESS", "FAILED"]),
    },
    tags=["banking", "mis", "adhoc", "analytics"],
) as dag:
    validate = PythonOperator(
        task_id="validate_request",
        python_callable=validate_request,
    )
    wait_for_files = PythonSensor(
        task_id="wait_for_completed_daily_files",
        python_callable=all_files_complete,
        poke_interval=60,
        timeout=3600,
        mode="reschedule",
    )
    report = PythonOperator(
        task_id="generate_report",
        python_callable=generate_report,
    )
    validate >> wait_for_files >> report
