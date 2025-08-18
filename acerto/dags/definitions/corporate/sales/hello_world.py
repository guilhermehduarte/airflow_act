from datetime import datetime
from airflow import DAG
from airflow.operators.python_operator import PythonOperator

def print_hello():
    print("Hello World")

# Definindo a DAG
dag = DAG(
    'hello_world_ingestion',
    description='Uma DAG simples que imprime Hello World',
    schedule_interval=None,  # Sem agendamento
    start_date=datetime(2023, 1, 1),
    catchup=False
)

# Definindo a tarefa
hello_task = PythonOperator(
    task_id='hello_task',                          
    python_callable=print_hello,
    dag=dag
)
                                                   