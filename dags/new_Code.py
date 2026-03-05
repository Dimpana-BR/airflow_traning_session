from datetime import datetime
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator

# Simple dummy function
def print_task(task_name):
    print(f"Task {task_name} is running")

# Create DAG
dag = DAG(
    dag_id="fan_out_fan_in_example",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
)

# Define tasks
a = PythonOperator(
    task_id="a",
    python_callable=print_task,
    op_args=["a"],
    dag=dag,
)

b = PythonOperator(
    task_id="b",
    python_callable=print_task,
    op_args=["b"],
    dag=dag,
)

c = PythonOperator(
    task_id="c",
    python_callable=print_task,
    op_args=["c"],
    dag=dag,
)

d = PythonOperator(
    task_id="d",
    python_callable=print_task,
    op_args=["d"],
    dag=dag,
)

e = PythonOperator(
    task_id="e",
    python_callable=print_task,
    op_args=["e"],
    dag=dag,
)

f = PythonOperator(
    task_id="f",
    python_callable=print_task,
    op_args=["f"],
    dag=dag,
)

# Set dependencies
a >> b >> d
a >> c >> e
[d, e] >> f