from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator


# Task 1
def validate_input():

    print("Checking banking transaction input files")

    print("Input validation completed")


# Task 2
def generate_mis():

    print("Generating Banking Transaction MIS")

    print("MIS generation completed")


# Define DAG
with DAG(
    dag_id="banking_mis_first_dag",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["banking", "mis"],
) as dag:

    start = EmptyOperator(
        task_id="start"
    )

    validate = PythonOperator(
        task_id="validate_input",
        python_callable=validate_input
    )

    generate = PythonOperator(
        task_id="generate_mis",
        python_callable=generate_mis
    )

    end = EmptyOperator(
        task_id="end"
    )

    # Define task dependencies
    start >> validate >> generate >> end