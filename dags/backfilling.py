from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator

# DAG definition
with DAG(
    dag_id="backfill_example",
    start_date=datetime(2026, 2, 20),   # 👈 IMPORTANT (past date)
    schedule="@daily",                  # 👈 MUST be scheduled
    catchup=True,                       # 👈 REQUIRED for backfill
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
    },
) as dag:

    print_execution_date = BashOperator(
        task_id="print_execution_date",
        bash_command="""
        echo "Execution date is: {{ ds }}"
        """,
    )
    