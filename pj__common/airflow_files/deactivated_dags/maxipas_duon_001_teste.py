from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models import Variable
from airflow.operators.email import EmailOperator
from airflow.utils.trigger_rule import TriggerRule
from airflow.operators.dummy import DummyOperator  

import pandas as pd
from airflow.providers.postgres.hooks.postgres import PostgresHook
from sqlalchemy import create_engine
import os
from ch import ClickhouseSync
from duon_ssh import ssh_tunnel

# Parâmetros padrão para todas as tasks
default_args = {
    'owner': 'admin',
    'depends_on_past': False,
    'start_date': datetime(2025, 5, 25),
    # 'retries': 1,
    # 'retry_delay': timedelta(minutes=5),
    # 'email': ['sistemas9.criciuma@maxipas.com.br'],
    # 'email_on_failure': True,
    'email_on_retry': False,
}

dag = DAG(
    dag_id='maxipas_duon_001_teste',
    default_args=default_args,
    description='Teste 01 no Duon',
    schedule_interval = None,
    catchup = False
)

folder_path = '/internal_files/teste_duon'

def func_create_folder_if_not_exists():
    if not os.path.exists(folder_path):
        os.makedirs(folder_path, exist_ok=True)
        print(f"📂 Pasta criada: {folder_path}")
    else:
        print(f"✅ Pasta já existe: {folder_path}")

task_create_folder_if_not_exists = PythonOperator(
    task_id="task_create_folder_if_not_exists",
    python_callable=func_create_folder_if_not_exists,
    dag=dag,
)

def func_teste_conex_duon_context():
    cfg = Variable.get("duon_ssh_tunnel", deserialize_json=True)
    duon_db_password = Variable.get("duon_db_password")

    DB_URL = "postgresql+psycopg2://postgres:{pwd}@127.0.0.1:{port}/postgres"

    with ssh_tunnel(
        ssh_host=cfg["SSH_HOST"],
        ssh_user=cfg["SSH_USER"],
        key_file=cfg["KEY_FILE"],
        remote_host=cfg["REMOTE_DB_HOST"],
        remote_port=cfg["REMOTE_DB_PORT"],
        ssh_port=cfg["SSH_PORT"],
    ) as local_port:

        engine = create_engine(DB_URL.format(pwd=duon_db_password, port=local_port))

        df = pd.read_sql_query("""
        select count(*) from agendamentos ag 
        where ag.dt_delete is null 
        and ag.company_id in (1, 17)
        and ag.dt_update > current_date - interval '5 day';
        """, engine)

        df.to_parquet(f'{folder_path}/teste_agendamentos_x.parquet')

        df = pd.read_sql_query("""
        with data_filtrada as (
        select ag.id, ag.dt_create, as2_min.min_dt_create
        from agendamentos ag
        left join agendamento_procedimento ap 
            on ag.id = ap.id_agendamento and ap.dt_delete is null
        left join (
            select id_agendamento, min(dt_create) as min_dt_create
            from agendamento_status
            where id_status = 8
            group by id_agendamento
        ) as2_min on ag.id = as2_min.id_agendamento
        where ag.dt_delete is null
            and ag.company_id in (1, 17)
            and ag.dt_update > current_date - interval '5 day'
        )
        select count(*) from data_filtrada;

        """, engine)

        df.to_parquet(f'{folder_path}/teste_agend_1o_cte.parquet')

        df = pd.read_sql_query("""
        with data_filtrada as (
            select 
                ag.id,
                ag.dt_create - interval '3 hours' as data_criacao,
                as2_min.min_dt_create - interval '3 hours' as data_status_agendado
            from agendamentos ag
            left join agendamento_procedimento ap 
                on ag.id = ap.id_agendamento and ap.dt_delete is null
            left join (
                select id_agendamento, min(dt_create) as min_dt_create
                from agendamento_status
                where id_status = 8
                group by id_agendamento
            ) as2_min on ag.id = as2_min.id_agendamento
            where ag.dt_delete is null
            and ag.company_id in (1, 17)
            and ag.dt_update > current_date - interval '5 day'
        ),
        minutos_validos as (
            select *,
                case 
                    when data_status_agendado is not null 
                        and data_status_agendado >= data_criacao
                    then (
                        select sum(
                            case 
                                when extract(dow from generate_series) between 1 and 5 then 1
                                else 0
                            end
                        )
                        from generate_series(data_criacao, data_status_agendado, '1 minute')
                    )
                    else null
                end as minutos_criacao_status_agendado
            from data_filtrada
        )
        select *
        from minutos_validos;


        """, engine)

        df.to_parquet(f'{folder_path}/teste_agendamentos_query_corrigida.parquet')

task_teste_conex_duon_context = PythonOperator(
    task_id='task_teste_conex_duon_context',
    python_callable=func_teste_conex_duon_context,
    dag=dag,
    # trigger_rule=TriggerRule.ALL_DONE,
)

task_create_folder_if_not_exists
