from airflow import DAG
import os
from airflow.operators.python_operator import PythonOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'admin',
    'start_date': datetime(2023, 11, 23),
    'email': ['leandro@lndata.com.br'],
    'email_on_failure': True,
}

dag_name = f"clean_logs"
dag_description = f"DAG de limpeza de logs antigos"

dag = DAG(
    dag_name,
    default_args=default_args,
    description=dag_description,
    schedule_interval='0 4 * * *',  
    catchup=False,
)

def delete_old_logs(**context):
    log_directory = "/opt/airflow/logs"
    retention_days = 7

    # Data atual menos o número de dias de retenção
    cutoff_date = datetime.now() - timedelta(days=retention_days)

    # Percorre o diretório de logs
    for subdir, dirs, files in os.walk(log_directory):
        if subdir.startswith(os.path.join(log_directory, "dag_id=")):
            for file in files:
                file_path = os.path.join(subdir, file)
                # Pega a data de última modificação do arquivo
                file_modification_time = datetime.fromtimestamp(os.path.getmtime(file_path))
                # Se o arquivo for mais antigo que a data de corte, deleta
                if file_modification_time < cutoff_date:
                    os.remove(file_path)
                    print(f"Deleted log file: {file_path}")

    for subdir, dirs, files in os.walk(log_directory, topdown=False):
        if subdir.startswith(os.path.join(log_directory, "dag_id=")) and not os.listdir(subdir):
            os.rmdir(subdir)
            print(f"Deleted empty directory: {subdir}")

    def delete_files_in_directory(directory):
        for file in os.listdir(directory):
            file_path = os.path.join(directory, file)
            # Verifica se é um arquivo e deleta se for mais antigo que o período de retenção
            if os.path.isfile(file_path):
                file_modification_time = datetime.fromtimestamp(os.path.getmtime(file_path))
                if file_modification_time < cutoff_date:
                    os.remove(file_path)
                    print(f"Deleted log file: {file_path}")

    scheduler_log_directory = os.path.join(log_directory, "scheduler")
    if os.path.exists(scheduler_log_directory):
        for subdir, dirs, files in os.walk(scheduler_log_directory, topdown=False):
            delete_files_in_directory(subdir)
            # Remove o diretório se estiver vazio
            if not os.listdir(subdir):
                os.rmdir(subdir)
                print(f"Deleted empty directory: {subdir}")

delete_logs_task = PythonOperator(
    task_id='delete_old_logs_task',
    python_callable=delete_old_logs,
    dag=dag,
)

delete_logs_task