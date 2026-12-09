from datetime import datetime, timedelta, date
from pathlib import Path
import sys
import logging

from airflow import DAG
from airflow.operators.python import PythonOperator


# --------------------------------------------------
# 1. Project configuration
# --------------------------------------------------

PROJECT_DIR = Path(__file__).resolve().parent.parent

INPUT_DIR = PROJECT_DIR / "data" / "inbound"
REPORT_DIR = PROJECT_DIR / "reports"

sys.path.insert(0, str(PROJECT_DIR))

from scripts.transaction_mis import run_transaction_mis


# --------------------------------------------------
# 2. Rolling five-day MIS function
# --------------------------------------------------

def generate_rolling_mis():

    logging.info("Checking for newly completed daily transaction files.")

    # Find CSV files having completion markers
    completed_dates = []

    for csv_file in INPUT_DIR.glob("transactions_*.csv"):

        marker_file = Path(str(csv_file) + ".done")

        if not marker_file.exists():
            continue

        try:
            file_date = datetime.strptime(
                csv_file.stem.replace("transactions_", ""),
                "%Y%m%d"
            ).date()

            completed_dates.append(file_date)

        except ValueError:
            logging.warning("Ignoring invalid filename: %s", csv_file.name)

    if not completed_dates:
        logging.info("No completed transaction files found.")
        return

    # Identify the latest completed transaction date
    latest_date = max(completed_dates)

    # Calculate rolling five-day window
    start_date = latest_date - timedelta(days=4)

    logging.info(
        "Checking MIS window: %s to %s",
        start_date,
        latest_date
    )

    # Verify all five consecutive files and markers
    for offset in range(5):

        required_date = start_date + timedelta(days=offset)

        filename = f"transactions_{required_date.strftime('%Y%m%d')}.csv"
        csv_path = INPUT_DIR / filename
        marker_path = Path(str(csv_path) + ".done")

        if not csv_path.exists() or not marker_path.exists():

            logging.info(
                "Waiting for complete input: %s",
                filename
            )

            return

    # Avoid duplicate report generation
    expected_report = (
        REPORT_DIR
        / f"MIS_{start_date}_{latest_date}_rolling_5day.xlsx"
    )

    if expected_report.exists():

        logging.info(
            "Rolling MIS already exists: %s",
            expected_report
        )

        return

    # Generate the consolidated Excel MIS
    result = run_transaction_mis(
        start_date=start_date.isoformat(),
        end_date=latest_date.isoformat(),
        input_dir=INPUT_DIR,
        report_dir=REPORT_DIR,
        run_id="rolling_5day",
        require_completion_markers=True,
        export_excel=True
    )

    logging.info(
        "Rolling five-day MIS generated successfully: %s",
        result["excel_report"]
    )


# --------------------------------------------------
# 3. Airflow DAG definition
# --------------------------------------------------

with DAG(
    dag_id="banking_rolling_5day_mis",
    description="Automatically generates a rolling five-day Banking MIS",
    start_date=datetime(2026, 12, 9),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["Banking", "MIS", "Automation"]
) as dag:

    generate_report = PythonOperator(
        task_id="generate_rolling_5day_mis",
        python_callable=generate_rolling_mis
    )