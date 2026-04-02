from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models import Variable
from airflow.operators.email import EmailOperator
from airflow.utils.trigger_rule import TriggerRule
# from airflow.operators.dummy import DummyOperator  
from airflow.operators.empty import EmptyOperator
from datetime import date, datetime
import pandas as pd
from airflow.providers.postgres.hooks.postgres import PostgresHook
from sqlalchemy import create_engine
import os
from ch import ClickhouseSync
from duon_ssh import ssh_tunnel
import numpy as np
import math
# Parâmetros padrão para todas as tasks
default_args = {
    'owner': 'admin',
    'depends_on_past': False,
    'start_date': datetime(2025, 5, 25),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    # 'email': ['sistemas9.criciuma@maxipas.com.br'],
    # 'email_on_failure': True,
    'email_on_retry': False,
}

dag = DAG(
    dag_id='maxipas_duon_002_dw',
    default_args=default_args,
    description='Sync data do Duon',
    schedule_interval = None,
    # schedule_interval = "0 9,18 * * *",
    catchup = False,
    max_active_runs=1,
)

dummy_task = EmptyOperator(
    task_id="dummy_task"
)

def func_create_datawarehouse():
    data_hora_atualizacao = pd.Timestamp.now().strftime("%Y-%m-%d %H:%M:%S")
    ch_info = Variable.get("var_clickhouse_conn", deserialize_json=True)
    ch = ClickhouseSync(
        ch_info['host'],
        ch_info['port'],
        ch_info['user'],
        ch_info['password'],
        ch_info['database'],
    )
    ch.connect()
    db_name = 'duon_datawarehouse'
    tb_name = 'agendamentos_obt'

    if ch.table_exists(db_name,tb_name):
        ch.clean_table(db_name, tb_name)
    # pega min e max corretamente (note a vírgula entre as agregações)
    agendamentos = ch.execute_query_to_df("""
        SELECT
            min( a.data_criacao ) AS min_data_criacao,
            max( a.data_criacao ) AS max_data_criacao
        FROM duon_datalake.agendamentos a
    """)

    min_data = pd.to_datetime(agendamentos.loc[0, "min_data_criacao"])
    max_data = pd.to_datetime(agendamentos.loc[0, "max_data_criacao"])

    # se a tabela estiver vazia, evita erro
    if pd.isna(min_data) or pd.isna(max_data):
        df_periodos = pd.DataFrame(columns=["ano", "mes"])
    else:
        # alinha ambos para o início do mês
        min_ms = min_data.to_period("M").to_timestamp(how="start")
        max_ms = max_data.to_period("M").to_timestamp(how="start")

        # gera 1º dia de cada mês entre min e max (inclusive)
        periodos = pd.date_range(start=min_ms, end=max_ms, freq="MS")

        df_periodos = pd.DataFrame({
            "ano": periodos.year.astype(int),
            "mes": periodos.month.astype(int),
        })
    for index,row in df_periodos.iterrows():
        print(row['ano'],row['mes'])
        q_agendamentos = f"""
            SELECT 
                --a.*,
                a.id as id_agendamento,
                a.id_funcionario as id_funcionario,
                t.id_funcionario_soc as codigo_soc_funcionario,
                t.nome as nome_funcionario,
                t.cargo as cargo_funcionario,
                t.dt_admissao as dt_admissao_funcionario,
                t.dt_demissao as dt_demissao_funcionario,
                t.dt_nascimento as dt_nascimento_funcionario,
                a.id_status_atual as id_status_atual,
                sa.descricao as nome_status_atual,
                a.id_cliente as id_cliente,
                c3.grupo as grupo_cliente,
                c3.razaosocial as razao_social_cliente,
                c3.unidade as unidade_cliente,
                c3.cidade as cidade_cliente,
                c3.uf as uf_cliente,
                a.id_prestador as id_prestador,
                c2.prestador as nome_prestador,
                c2.trade_name as trade_name_prestador,
                a.company_id as id_empresa,
                c.empresa as empresa,
                a.id_tipoexame as tipo_exame,
                te.descricao as descricao_exampe,
                te.codigo_soc as codigo_soc_exame,
                a.id_procedimento as id_procedimento,
                p.name as nome_procedimento,
                a.user_responsavel_id as id_usuario_responsavel,
                u.user_name as nome_usuario_responsavel,
                u.equipe_maxipas as equipe_maxipas_usuario_responsavel,
                a.data_agendamento as data_agendamento,
                a.data_criacao as data_criacao,
                a.data_sugestao_inicial as data_sugestao_inicial,
                a.data_sugestao_final as data_sugestao_final ,
                a.data_agendamento_exame_clinico as data_agendamento_exame_clinico ,
                a.data_delete as data_delete,
                a.usa_reserva_horario ,
                a.sequencial_ficha ,
                a.minutos_criacao_status_agendado
            FROM duon_datalake.agendamentos a
            LEFT JOIN duon_datalake.employees t 
                ON toString(t.id_funcionario) = toString(a.id_funcionario)
            LEFT JOIN duon_datalake.status_agendamentos sa 
                ON toString(sa.id) = toString(a.id_status_atual)
            LEFT JOIN duon_datalake.companies c 
                ON toString(c.company_id) = toString(a.company_id)
            LEFT JOIN (
                SELECT DISTINCT 
                    id_prestador,
                    prestador,
                    trade_name
                FROM duon_datalake.contractor
            ) c2 
                ON toString(c2.id_prestador) = toString(a.id_prestador)
            left join duon_datalake.tipo_exame te on toString(te.id) = toString(a.id_tipoexame)
            left join duon_datalake.procedures p on toString(p.id) = toString(a.id_procedimento )
            left join duon_datalake.users u on toString(u.user_responsavel_id ) = toString(a.user_responsavel_id )
            left join duon_datalake.customers c3 on toString(c3.id_cliente ) = toString(a.id_cliente )
            where toYear(toDate(a.data_criacao)) = {row['ano']} and toMonth(toDate(a.data_criacao)) = {row['mes']}
        """
        df = ch.execute_query_to_df(q_agendamentos)
        df["data_hora_atualizacao_obt"] = data_hora_atualizacao
        if not ch.table_exists(db_name,tb_name):
            ch.create_table_from_df(db_name, tb_name, df)
            ch.ensure_all_columns_nullable(db_name, tb_name)


        ch.insert_df_in_batches_v3(db_name, tb_name, df)

task_create_datawarehouse = PythonOperator(
    task_id='task_create_datawarehouse',
    python_callable=func_create_datawarehouse,
    dag=dag,
    # trigger_rule=TriggerRule.ALL_DONE,
)

def func_create_view_agendamento_status():
    data_hora_atualizacao = pd.Timestamp.now().strftime("%Y-%m-%d %H:%M:%S")
    ch_info = Variable.get("var_clickhouse_conn", deserialize_json=True)
    ch = ClickhouseSync(
        ch_info['host'],
        ch_info['port'],
        ch_info['user'],
        ch_info['password'],
        ch_info['database'],
    )
    ch.connect()
    db_name = 'duon_datawarehouse'
    vw_name = 'agendamentos_status_vw'

    query_view = """
    SELECT
        as2.id_agendamento ,
        as2.id_status ,
        sa.descricao as nome_status ,
        as2.dt_create as data_criacao ,
        as2.dt_delete as data_delete ,
        as2.dt_create_agendamento as data_criacao_agendamento
    from
        duon_datalake.agendamento_status as2 
        join duon_datalake.status_agendamentos sa 
            on toString(sa.id) = toString(as2.id_status)
    """

    ch.create_view_if_not_exists(db_name, vw_name, query_view)

task_create_view_agendamento_status = PythonOperator(
    task_id='task_create_view_agendamento_status',
    python_callable=func_create_view_agendamento_status,
    dag=dag,
    # trigger_rule=TriggerRule.ALL_DONE,
)

dummy_task >> [
    task_create_datawarehouse ,
    task_create_view_agendamento_status
]
