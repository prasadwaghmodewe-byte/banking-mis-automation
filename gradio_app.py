"""Banking Ad-hoc Transaction MIS - Gradio Dashboard."""

import os
import json
import time
import uuid
import urllib.request
import urllib.error

from pathlib import Path

import gradio as gr
import pandas as pd


# --------------------------------------------------
# 1. PROJECT CONFIGURATION
# --------------------------------------------------

PROJECT_DIR = Path(__file__).resolve().parent.parent
REPORT_DIR = PROJECT_DIR / "reports"

DEFAULT_START = "2026-11-01"
DEFAULT_END = "2026-11-30"

AIRFLOW_URL = "http://localhost:8080"
DAG_ID = "banking_mis_automation"


# --------------------------------------------------
# 2. AIRFLOW API HELPERS
# --------------------------------------------------

def airflow_request(endpoint, method="GET", payload=None, token=None):

    url = f"{AIRFLOW_URL}{endpoint}"

    headers = {
        "Content-Type": "application/json"
    }

    if token:
        headers["Authorization"] = f"Bearer {token}"

    data = None

    if payload is not None:
        data = json.dumps(payload).encode("utf-8")

    request = urllib.request.Request(
        url,
        data=data,
        headers=headers,
        method=method,
    )

    with urllib.request.urlopen(request, timeout=30) as response:
        return json.loads(response.read().decode("utf-8"))


def get_airflow_token():

    username = os.getenv("AIRFLOW_API_USERNAME")
    password = os.getenv("AIRFLOW_API_PASSWORD")

    if not username or not password:
        raise ValueError(
            "Set AIRFLOW_API_USERNAME and AIRFLOW_API_PASSWORD "
            "in Windows environment variables."
        )

    result = airflow_request(
        "/auth/token",
        method="POST",
        payload={
            "username": username,
            "password": password,
        },
    )

    return result["access_token"]


def trigger_airflow_dag(parameters):

    token = get_airflow_token()

    # Use a predictable unique ID for the output JSON file
    dag_run_id = f"gradio_{uuid.uuid4().hex}"

    airflow_request(
        f"/api/v2/dags/{DAG_ID}/dagRuns",
        method="POST",
        token=token,
        payload={
            "dag_run_id": dag_run_id,
            "logical_date": None,
            "conf": parameters,
        },
    )

    # Wait for Airflow execution to finish
    timeout_seconds = 180
    start_time = time.time()

    while time.time() - start_time < timeout_seconds:

        run_status = airflow_request(
            f"/api/v2/dags/{DAG_ID}/dagRuns/{dag_run_id}",
            token=token,
        )

        state = run_status.get("state")

        if state == "success":
            return dag_run_id

        if state == "failed":
            raise RuntimeError(
                "Airflow DAG execution failed. "
                "Please check the Airflow task logs."
            )

        time.sleep(3)

    raise TimeoutError(
        "Airflow execution exceeded the 3-minute waiting period."
    )


# --------------------------------------------------
# 3. MIS GENERATION FUNCTION
# --------------------------------------------------

def generate_mis(
    start_date,
    end_date,
    channel,
    transaction_type,
    min_amount,
    status,
):
    """Trigger Airflow and display its MIS results."""

    if not start_date or not end_date:
        raise gr.Error("Please select both dates.")

    try:

        parameters = {
            "start_date": start_date,
            "end_date": end_date,
            "channel": channel,
            "transaction_type": transaction_type,
            "min_amount": float(min_amount or 0),
            "status": status,
        }

        # ------------------------------------------
        # Trigger Airflow DAG
        # ------------------------------------------

        dag_run_id = trigger_airflow_dag(parameters)

        # ------------------------------------------
        # Read Airflow-generated JSON
        # ------------------------------------------

        output_file = REPORT_DIR / f"airflow_mis_{dag_run_id}.json"

        if not output_file.exists():
            raise FileNotFoundError(
                f"Airflow completed, but output file was not found: "
                f"{output_file}"
            )

        with open(output_file, "r", encoding="utf-8") as file:
            results = json.load(file)

        # ------------------------------------------
        # Convert Results into DataFrames
        # ------------------------------------------

        kpis = pd.DataFrame(results["kpis"])

        daily = pd.DataFrame(results["daily_summary"])

        channel_summary = pd.DataFrame(
            results["channel_summary"]
        )

        status_summary = pd.DataFrame(
            results["status_summary"]
        )

        top_customers = pd.DataFrame(
            results["top_customers"]
        )

        transaction_preview = pd.DataFrame(
            results["transaction_preview"]
        )

        execution = results["execution_summary"]

        # ------------------------------------------
        # Currency Formatting Helpers
        # ------------------------------------------

        def format_crore(amount):
            return f"₹{amount / 10000000:,.2f} Cr"

        def format_rupees(amount):
            return f"₹{amount:,.2f}"

        # ------------------------------------------
        # 1. KPI SUMMARY
        # ------------------------------------------

        for col in [
            "total_amount",
            "successful_amount",
            "failed_amount",
        ]:
            if col in kpis.columns:
                kpis[col] = kpis[col].apply(format_crore)

        if "average_ticket_size" in kpis.columns:
            kpis["average_ticket_size"] = (
                kpis["average_ticket_size"].apply(format_rupees)
            )

        for col in [
            "success_rate_pct",
            "failure_rate_pct",
        ]:
            if col in kpis.columns:
                kpis[col] = kpis[col].apply(
                    lambda x: f"{x:.2f}%"
                )

        # ------------------------------------------
        # 2. TRANSACTION ANALYSIS
        # ------------------------------------------

        for df in [
            daily,
            channel_summary,
            status_summary,
        ]:

            if "total_amount" in df.columns:
                df["total_amount"] = (
                    df["total_amount"].apply(format_crore)
                )

            if "success_rate_pct" in df.columns:
                df["success_rate_pct"] = (
                    df["success_rate_pct"].apply(
                        lambda x: f"{x:.2f}%"
                    )
                )

        # ------------------------------------------
        # 3. CUSTOMER ANALYSIS
        # ------------------------------------------

        if "total_amount" in top_customers.columns:
            top_customers["total_amount"] = (
                top_customers["total_amount"].apply(format_crore)
            )

        # ------------------------------------------
        # 4. TRANSACTION DETAILS
        # ------------------------------------------

        if "Amount" in transaction_preview.columns:
            transaction_preview["Amount"] = (
                transaction_preview["Amount"].apply(format_rupees)
            )

        # ------------------------------------------
        # EXECUTION STATUS
        # ------------------------------------------

        message = (
            f"Airflow MIS generated successfully | "
            f"Airflow Run: {dag_run_id} | "
            f"Files processed: {execution['files_processed']} | "
            f"Transactions: {execution['rows_after_filters']:,} | "
            f"Top-value transactions displayed: "
            f"{execution['preview_records']}"
        )

        return (
            message,
            kpis,
            daily,
            channel_summary,
            status_summary,
            top_customers,
            transaction_preview,
        )

    except gr.Error:
        raise

    except Exception as exc:
        raise gr.Error(
            f"MIS generation failed: {str(exc)}"
        ) from exc


# --------------------------------------------------
# 4. GRADIO DASHBOARD LAYOUT
# --------------------------------------------------

with gr.Blocks(
    title="Banking Ad-hoc Transaction MIS",
    theme=gr.themes.Soft(),
) as demo:

    gr.Markdown(
        """
        # Banking Ad-hoc Transaction MIS

        Generate transaction MIS using Python, Pandas, DuckDB and Airflow.

        Select your reporting period and business filters below.
        """
    )

    gr.Markdown("## MIS Parameters")

    with gr.Row():

        start = gr.Textbox(
            label="Start Date (YYYY-MM-DD)",
            value=DEFAULT_START,
        )

        end = gr.Textbox(
            label="End Date (YYYY-MM-DD)",
            value=DEFAULT_END,
        )

    with gr.Row():

        channel = gr.Dropdown(
            choices=[
                "ALL",
                "Mobile",
                "Internet",
                "Branch",
            ],
            value="ALL",
            label="Channel",
        )

        txn_type = gr.Dropdown(
            choices=[
                "ALL",
                "UPI",
                "NEFT",
                "IMPS",
            ],
            value="ALL",
            label="Transaction Type",
        )

        status = gr.Dropdown(
            choices=[
                "ALL",
                "SUCCESS",
                "FAILED",
            ],
            value="ALL",
            label="Transaction Status",
        )

    min_amount = gr.Number(
        label="Minimum Transaction Amount (₹)",
        value=0,
        precision=2,
    )

    submit = gr.Button(
        "Generate MIS",
        variant="primary",
    )

    execution_status = gr.Textbox(
        label="Execution Status",
        interactive=False,
    )

    gr.Markdown("---")

    gr.Markdown("# MIS Dashboard")

    with gr.Tab("KPI Summary"):

        kpi_output = gr.Dataframe(
            label="Key Performance Indicators",
            interactive=False,
        )

    with gr.Tab("Transaction Analysis"):

        gr.Markdown("### Daily Transaction Summary")

        daily_output = gr.Dataframe(
            interactive=False,
        )

        gr.Markdown("### Channel-wise Summary")

        channel_output = gr.Dataframe(
            interactive=False,
        )

        gr.Markdown("### Transaction Status Summary")

        status_output = gr.Dataframe(
            interactive=False,
        )

    with gr.Tab("Customer Analysis"):

        customer_output = gr.Dataframe(
            label="Top 10 Customers by Transaction Value",
            interactive=False,
        )

    with gr.Tab("Transaction Details"):

        transaction_output = gr.Dataframe(
            label="Top 100 Transactions by Value",
            interactive=False,
        )

    submit.click(
        fn=generate_mis,

        inputs=[
            start,
            end,
            channel,
            txn_type,
            min_amount,
            status,
        ],

        outputs=[
            execution_status,
            kpi_output,
            daily_output,
            channel_output,
            status_output,
            customer_output,
            transaction_output,
        ],
    )


# --------------------------------------------------
# 5. APPLICATION LAUNCH
# --------------------------------------------------

if __name__ == "__main__":

    demo.launch(
        server_name="127.0.0.1",
        server_port=7860,
    )