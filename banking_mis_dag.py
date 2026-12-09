import sys
import json
import re

from pathlib import Path
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator


# --------------------------------------------------
# Project paths
# --------------------------------------------------

PROJECT_DIR = Path(__file__).resolve().parent.parent
INPUT_DIR = PROJECT_DIR / "data" / "inbound"
REPORT_DIR = PROJECT_DIR / "reports"

# Make project scripts accessible to Airflow
sys.path.insert(0, str(PROJECT_DIR))

from scripts.transaction_mis import run_transaction_mis


# --------------------------------------------------
# Task 1: Check input folder
# --------------------------------------------------

def check_input_files():

    if not INPUT_DIR.exists():
        raise FileNotFoundError(
            f"Input directory not found: {INPUT_DIR}"
        )

    csv_files = list(INPUT_DIR.glob("*.csv"))

    if not csv_files:
        raise FileNotFoundError(
            f"No transaction CSV files found in {INPUT_DIR}"
        )

    print(f"Input directory: {INPUT_DIR}")
    print(f"CSV files available: {len(csv_files)}")


# --------------------------------------------------
# Task 2: Generate Banking MIS
# --------------------------------------------------

def generate_mis(**context):

    dag_run = context.get("dag_run")
    parameters = dag_run.conf if dag_run and dag_run.conf else {}

    start_date = parameters.get("start_date", "2026-11-01")
    end_date = parameters.get("end_date", "2026-11-30")

    channel = parameters.get("channel", "ALL")
    transaction_type = parameters.get("transaction_type", "ALL")
    min_amount = float(parameters.get("min_amount", 0))
    status = parameters.get("status", "ALL")

    # Create a safe run ID for the output file
    airflow_run_id = dag_run.run_id if dag_run else "manual"
    safe_run_id = re.sub(r"[^a-zA-Z0-9_-]", "_", airflow_run_id)

    REPORT_DIR.mkdir(parents=True, exist_ok=True)

    print("Starting Banking MIS generation...")
    print(f"Date range: {start_date} to {end_date}")

    results = run_transaction_mis(
        start_date=start_date,
        end_date=end_date,
        channel=channel,
        transaction_type=transaction_type,
        min_amount=min_amount,
        status=status,
        input_dir=INPUT_DIR,
        report_dir=REPORT_DIR,
        run_id=safe_run_id,
        require_completion_markers=True,
    )

    # Save structured results for Gradio
    output_file = REPORT_DIR / f"airflow_mis_{safe_run_id}.json"

    with open(output_file, "w", encoding="utf-8") as file:
        json.dump(results, file, indent=4, default=str)

    print(f"MIS generation completed: {output_file}")

    return str(output_file)


# --------------------------------------------------
# DAG definition
# --------------------------------------------------

with DAG(
    dag_id="banking_mis_automation",
    description="Automated Banking Transaction MIS workflow",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["banking", "analytics", "mis"],
) as dag:

    start = EmptyOperator(
        task_id="start"
    )

    input_check = PythonOperator(
        task_id="check_input_files",
        python_callable=check_input_files
    )

    mis_generation = PythonOperator(
        task_id="generate_mis",
        python_callable=generate_mis
    )

    end = EmptyOperator(
        task_id="end"
    )

    start >> input_check >> mis_generation >> end