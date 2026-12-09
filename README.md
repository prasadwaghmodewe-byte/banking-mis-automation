# Automated Banking Transaction Summary using Apache Airflow

A local-first banking analytics project that demonstrates how recurring transaction reporting can be automated using Python, DuckDB and Apache Airflow.

The project processes daily banking transaction files, generates business summaries, performs basic data validation and reconciliation, and produces Excel MIS reports.

It includes two reporting workflows:

1. **Ad-hoc Transaction MIS:** A business user selects a reporting period and transaction filters through a Gradio interface. The request triggers an Airflow DAG to generate the MIS.
2. **Scheduled Rolling MIS:** An Airflow DAG checks for newly completed transaction files every five minutes and generates a rolling five-day Excel report when a new reporting window is available.

The objective is to demonstrate practical workflow automation for recurring banking analytics and reporting.

---

## 1. Business Objective

Recurring banking reports often involve manual activities such as:

- Collecting daily transaction files.
- Checking file availability and completeness.
- Consolidating transaction data.
- Preparing transaction summaries.
- Validating totals and generating MIS reports.

This project demonstrates how these activities can be organised into a repeatable automated workflow.

**Expected outcome:** Reduce manual reporting effort, improve consistency and introduce basic controls into recurring transaction reporting.

## 2. Solution Architecture

### Ad-hoc reporting

Gradio Interface → Airflow REST API → Airflow DAG → Python + DuckDB → Excel MIS

### Scheduled reporting

Daily Transaction Files → Airflow Scheduler → File Availability Check → Python + DuckDB → Reconciliation → Excel MIS

### Technology stack

| Component | Technology | Purpose |
|---|---|---|
| User interface | Gradio | Select reporting dates and business filters |
| Workflow orchestration | Apache Airflow | Schedule and manage reporting workflows |
| Data processing | Python and Pandas | Validate and prepare transaction data |
| Analytical processing | DuckDB | Generate transaction summaries |
| Report generation | OpenPyXL | Export Excel MIS reports |
| Testing | Pytest | Validate business logic and reporting controls |

## 3. Key Functionalities

### Transaction MIS

Generates the following summaries:

- Overall transaction KPIs.
- Daily transaction summary.
- Channel-wise transaction summary.
- Transaction type summary.
- Transaction status summary.
- Top 10 customers by transaction value.
- Filtered transaction details.

### Workflow automation

- Manual triggering of ad-hoc reporting through Gradio.
- Scheduled execution of the rolling MIS workflow.
- Daily file availability checks.
- Completion marker validation.
- Task dependencies and workflow monitoring through Airflow.
- Prevention of duplicate rolling report generation.

### Data validation and reconciliation

The reporting engine performs basic checks:

- Required column validation.
- Transaction date and filename consistency.
- Duplicate transaction ID checks.
- Data type and business-rule validation.
- Transaction count and amount reconciliation between source data and generated summaries.

**Note:** The reconciliation demonstrated here is internal validation of the reporting output. It is not an independent reconciliation against a core banking system.

## 4. Expected Input Data

The project uses one CSV file per calendar day.

Expected naming convention:

`data/inbound/transactions_YYYYMMDD.csv`

Required columns:

| Column | Description |
|---|---|
| Transaction_ID | Unique transaction identifier |
| Customer_ID | Customer identifier |
| Transaction_Date | Transaction date (YYYY-MM-DD) |
| Transaction_Type | UPI / NEFT / IMPS |
| Amount | Non-negative transaction amount |
| Channel | Mobile / Internet / Branch |
| Status | SUCCESS / FAILED |

### File completion mechanism

After the upstream process has fully written and closed a CSV file, it creates a companion `.done` marker.

Example:

`transactions_20261208.csv.done`

The reporting workflow checks for both the CSV file and its completion marker before processing.

This is a simple file-completion mechanism for the prototype. A production implementation would normally use stronger source-system controls, such as control totals or ingestion manifests.

**Prototype assumption:** Every calendar date in the selected reporting period is expected to have a daily file. Weekends and public holidays therefore require either a zero-transaction file or a future business-calendar enhancement.

## 5. Airflow Workflows

The project demonstrates two DAGs.

| DAG | Purpose | Execution |
|---|---|---|
| `banking_mis_automation` | Generate an ad-hoc transaction MIS based on user-selected parameters | Manually triggered through Gradio |
| `banking_rolling_5day_mis` | Generate a rolling five-day transaction MIS when a new completed reporting window is available | Scheduled every five minutes |

### Airflow concepts demonstrated

- DAG definition and task dependencies.
- Task execution and monitoring.
- Workflow scheduling.
- Parameter handling.
- File availability and completion checks.
- Basic duplicate report prevention.
- Execution status and error handling.

The rolling workflow uses scheduled polling rather than a true event-driven file notification mechanism.

## 6. Project Structure

```text
Banking_MIS_V2/
│
├── dags/
│   ├── banking_mis_dag.py
│   ├── banking_rolling_mis_dag.py
│   └── first_airflow_dag.py
│
├── scripts/
│   ├── transaction_mis.py
│   ├── transaction_mis_backup.py
│   └── generate_synthetic_data.py
│
├── app/
│   └── gradio_app.py
│
├── data/
│   └── inbound/
│
├── reports/
│
├── tests/
│   └── test_transaction_mis.py
│
├── requirements.txt
└── README.md
```

## 7. Local Setup

The project was developed using:

- Windows.
- VS Code.
- WSL2 with Ubuntu.
- Python virtual environments.
- Apache Airflow 3.4.0.

### Step 1: Set up the Python environment

From the project root:

```powershell
python -m venv .venv
.venv\Scripts\activate

pip install -r requirements.txt
```

### Step 2: Configure Airflow in WSL

Airflow runs separately inside an Ubuntu virtual environment.

The project DAG folder is:

```text
/mnt/d/Deep_Learning/Airflow/Banking_MIS_V2/dags
```

Set the Airflow DAG folder configuration in the WSL environment:

```bash
export AIRFLOW__CORE__DAGS_FOLDER=/mnt/d/Deep_Learning/Airflow/Banking_MIS_V2/dags
```

The Airflow API server, scheduler and DAG processor should run with this configuration.

### Step 3: Start the Gradio interface

From Windows PowerShell, with the project environment activated:

```powershell
python app/gradio_app.py
```

Open the local Gradio URL:

`http://127.0.0.1:7860`

The Gradio application communicates with the Airflow REST API to trigger the ad-hoc reporting workflow.

### Step 4: Access Airflow

The local Airflow interface is available at:

`http://localhost:8080`

Use the configured local Airflow credentials.

The two project DAGs can be monitored through the Airflow interface.

## 8. Running Tests

Execute the test suite from the project root:

```powershell
pytest -q
```

The tests cover:

- Date and parameter validation.
- Missing input columns.
- Filename and transaction date mismatch.
- Duplicate transaction IDs.
- Completion marker checks.
- Report generation and business logic validation.

## 9. Running the MIS Engine Independently

The core reporting logic is independent of Airflow and Gradio.

It can also be executed directly:

```python
from scripts.transaction_mis import run_transaction_mis

report = run_transaction_mis(
    start_date="2026-12-01",
    end_date="2026-12-03",
    channel="ALL",
    transaction_type="ALL",
    min_amount=0,
    status="ALL",
    input_dir="data/inbound",
    report_dir="reports",
    run_id="local-test",
    export_excel=True,
)

print(report)
```

The generated Excel report is saved in the `reports` directory.

## 10. Prototype Limitations

- Uses synthetic banking transaction data.
- Runs locally and is not connected to a live banking system.
- Uses calendar-day file expectations rather than a business holiday calendar.
- `.done` files indicate completion but do not independently verify source-system control totals.
- Reconciliation is internal to the reporting process.
- The rolling MIS uses five-minute scheduled polling rather than event-driven processing.
- Gradio waits for the ad-hoc Airflow run to complete, so long-running workflows may exceed the configured UI wait time.

This is a learning and demonstration project. It is not intended for production banking operations.

---

## Project Summary

**Automating recurring banking transaction summaries using Apache Airflow, Python and DuckDB.**

The project demonstrates how business reporting processes can be converted into scheduled, repeatable workflows with basic validation, reconciliation and execution monitoring.