from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator

dag = DAG(
    dag_id="split_join_example",
    start_date=datetime.now() - timedelta(days=1),
    schedule=None,
)

# A
task_a = BashOperator(
    task_id="A",
    bash_command="echo 'Task A completed'",
    dag=dag,
)

# B
task_b = BashOperator(
    task_id="B",
    bash_command="echo 'Task B completed'",
    dag=dag,
)

# C
task_c = BashOperator(
    task_id="C",
    bash_command="echo 'Task C completed'",
    dag=dag,
)

# G  (New branch start)
task_g = BashOperator(
    task_id="G",
    bash_command="echo 'Task G completed'",
    dag=dag,
)

# D
task_d = BashOperator(
    task_id="D",
    bash_command="echo 'Task D completed'",
    dag=dag,
)

# E
task_e = BashOperator(
    task_id="E",
    bash_command="echo 'Task E completed'",
    dag=dag,
)

# H (New branch end)
task_h = BashOperator(
    task_id="H",
    bash_command="echo 'Task H completed'",
    dag=dag,
)

# F (Final Join)
task_f = BashOperator(
    task_id="F",
    bash_command="echo 'All branches completed'",
    dag=dag,
)

# ---------------- Dependencies ----------------

# A splits into 3 branches
task_a >> [task_b, task_c, task_g]

# First branch
task_b >> task_d

# Second branch
task_c >> task_e

# Third branch (new one)
task_g >> task_h

# Final Join (wait for D, E, H)
[task_d, task_e, task_h] >> task_f