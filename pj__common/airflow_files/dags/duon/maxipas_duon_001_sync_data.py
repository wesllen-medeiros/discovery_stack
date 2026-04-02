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
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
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
    dag_id='maxipas_duon_001_sync_data',
    default_args=default_args,
    description='Sync data do Duon',
    # schedule_interval = None,
    schedule_interval = "0 9,17 * * *",
    catchup = False,
    max_active_runs=1,
)

### FUNCOES AUXILIARES

CH_DT32_MIN = pd.Timestamp("1970-01-01 00:00:00")
CH_DT32_MAX = pd.Timestamp("2106-02-07 06:28:15")  # limite superior do DateTime 32-bit

def fix_out_of_range_datetime(series: pd.Series) -> pd.Series:
    # 1) tenta parsear como datetime; inválidos viram NaT
    s = pd.to_datetime(series, errors="coerce", utc=False)

    # 2) remove timezone se houver (mantém tz-naive)
    try:
        if getattr(s.dt, "tz", None) is not None:
            s = s.dt.tz_localize(None)
    except Exception:
        pass

    # 3) mantém valores apenas dentro do range; fora => None
    mask_ok = s.notna() & (s >= CH_DT32_MIN) & (s <= CH_DT32_MAX)
    s = s.where(mask_ok, None).astype(object)
    return s

def sanitize_datetime_columns(df: pd.DataFrame, cols: list[str]) -> pd.DataFrame:
    for col in cols:
        if col in df.columns:
            df[col] = fix_out_of_range_datetime(df[col])
    return df

### DEFS

folder_path = '/internal_files/teste_duon'

### FUNCS DE TASKS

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

def func_sync_customers():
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

        raw_conn = engine.raw_connection()
        try:
            df = pd.read_sql_query("""
                select
                c.id as id_cliente
                , "name" as unidade
                , trade_name as razaosocial
                , code as codigo_soc
                , g.descricao as grupo
                , cd.cidade
                , c.ativo
                , e.sigla as uf
                from customers c
                left join grupos g on g.id = c.id_grupo
                left join cidades cd on cd.id = c.id_cidade
                left join estados e on e.id = cd.estado_id
                where 1 = 1
                and c.deleted_at is null
                and c.company_id in (1, 17)
            """, raw_conn)
        finally:
            raw_conn.close()

        # df.to_parquet(f'{folder_path}/teste_customers.parquet')
    ch_info = Variable.get("var_clickhouse_conn", deserialize_json=True)
    ch = ClickhouseSync(
        ch_info['host'],
        ch_info['port'],
        ch_info['user'],
        ch_info['password'],
        ch_info['database'],
    )
    ch.connect()
    db_name = 'duon_datalake'
    tb_name = 'customers'

    ### sincronizacao total - tabela dimensao
    if not ch.table_exists(db_name, tb_name):
        ch.create_table_from_df(db_name, tb_name, df)
    
    ch.clean_table(db_name, tb_name)
    ch.insert_df_in_batches_v3(db_name, tb_name, df)

task_sync_customers = PythonOperator(
    task_id='task_sync_customers',
    python_callable=func_sync_customers,
    dag=dag,
    # trigger_rule=TriggerRule.ALL_DONE,
)

def func_sync_companies():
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

        raw_conn = engine.raw_connection()
        try:
            df = pd.read_sql_query("""
                SELECT
                id as company_id
                , "name" as empresa
                FROM companies
            """, raw_conn)
        finally:
            raw_conn.close()

        # df.to_parquet(f'{folder_path}/teste_companies.parquet')
    ch_info = Variable.get("var_clickhouse_conn", deserialize_json=True)
    ch = ClickhouseSync(
        ch_info['host'],
        ch_info['port'],
        ch_info['user'],
        ch_info['password'],
        ch_info['database'],
    )
    ch.connect()
    db_name = 'duon_datalake'
    tb_name = 'companies'

    ### sincronizacao total - tabela dimensao
    if not ch.table_exists(db_name, tb_name):
        ch.create_table_from_df(db_name, tb_name, df)
    
    ch.clean_table(db_name, tb_name)
    ch.insert_df_in_batches_v3(db_name, tb_name, df)

task_sync_companies = PythonOperator(
    task_id='task_sync_companies',
    python_callable=func_sync_companies,
    dag=dag,
    # trigger_rule=TriggerRule.ALL_DONE,
)

def func_sync_employees():
    cfg = Variable.get("duon_ssh_tunnel", deserialize_json=True)
    duon_db_password = Variable.get("duon_db_password")

    DB_URL = "postgresql+psycopg2://postgres:{pwd}@127.0.0.1:{port}/postgres"

    ch_info = Variable.get("var_clickhouse_conn", deserialize_json=True)
    ch = ClickhouseSync(
        ch_info['host'],
        ch_info['port'],
        ch_info['user'],
        ch_info['password'],
        ch_info['database'],
    )
    ch.connect()
    db_name = 'duon_datalake'
    tb_name = 'employees'

    if ch.table_exists(db_name,tb_name):
        ch.clean_table(db_name, tb_name)

    with ssh_tunnel(
        ssh_host=cfg["SSH_HOST"],
        ssh_user=cfg["SSH_USER"],
        key_file=cfg["KEY_FILE"],
        remote_host=cfg["REMOTE_DB_HOST"],
        remote_port=cfg["REMOTE_DB_PORT"],
        ssh_port=cfg["SSH_PORT"],
    ) as local_port:



        engine = create_engine(DB_URL.format(pwd=duon_db_password, port=local_port))

        base_query = """
        with tb as (
            select 
                ce.id as id_funcionario
                , concat(c.code,'-',ce.codigo_soc) as id_funcionario_soc
                , ce.data_nascimento as dt_nascimento
                , cb."name" as unidade
                , upper(ce.name) as nome
                , upper(cd.name) as setor 
                , upper(cp.name) as cargo
                , ce.pcd 
                , ce.situation as situacao
                , ce.admission_date as dt_admissao
                , case 
                    when ce.situation = 'INATIVO' and ce.resignation_date is null 
                    then ce.updated_at
                    else ce.resignation_date
                end as dt_demissao
                , ce.customer_id
                , case 
                    when ce.situation = 'INATIVO' and ce.resignation_date is null 
                        then 'INATIVO (sem data demissão)'
                    when ce.situation = 'ATIVO'
                        then 'ATIVO'
                    else 'DEMITIDO (com data de demissão)'
                end as status
                , ce.cpf
            from customer_employees ce 
            left join customer_hierarchies ch on ce.customer_hierarchy_id = ch.id
            left join customer_branches cb on cb.id = ch.customer_branch_id 
            left join customer_positions cp on ch.customer_position_id = cp.id 
            left join customer_departments cd on ch.customer_department_id = cd.id 
            left join customers c on c.id = ce.customer_id 
            where c.company_id in (1, 17)
            order by ce.id
        )
        """

        # 2. Conta total
        q_contagem = f"{base_query} select count(*) as total_dados from tb"
        raw_conn = engine.raw_connection()
        try:
            contagem = pd.read_sql_query(q_contagem, raw_conn)
            total = contagem.loc[0, "total_dados"]
            print(f"Total de registros: {total}")

            # 3. Paginação
            batch_size = 50000
            num_batches = math.ceil(total / batch_size)

            # dfs = []

            for i in range(num_batches):
                offset = i * batch_size
                q_page = f"""{base_query}
                select * from tb
                limit {batch_size} offset {offset}
                """
                print(f"Buscando bloco {i+1}/{num_batches} (OFFSET {offset})...")
                df = pd.read_sql_query(q_page, raw_conn)
                # psycopg2 retorna timestamptz como datetime com timezone; remove para compatibilidade com clickhouse_driver
                for col in df.columns:
                    if hasattr(df[col].dtype, 'tz') and df[col].dtype.tz is not None:
                        df[col] = df[col].dt.tz_convert(None)
                # dfs.append(df)
                if not ch.table_exists(db_name,tb_name):
                    ch.create_table_from_df(db_name, tb_name, df, datetime_nullable_cols=['dt_nascimento', 'dt_admissao', 'dt_demissao'])

                # ch.clean_table(db_name, tb_name)
                ch.insert_df_in_batches_v3(db_name, tb_name, df)
        finally:
            raw_conn.close()

task_sync_employees = PythonOperator(
    task_id='task_sync_employees',
    python_callable=func_sync_employees,
    dag=dag,
    # trigger_rule=TriggerRule.ALL_DONE,
)

def func_sync_users():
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

        raw_conn = engine.raw_connection()
        try:
            df = pd.read_sql_query(r"""
                SELECT
                u.id as user_responsavel_id
                , u."name" as user_name
                , case
                    when u.email like '%%redenacional%%' and u.email like '%%maxipas%%' then 'maxipas'
                    when u.email like '%%periodicos.criciuma%%' and u.email like '%%maxipas%%' then 'maxipas'
                    when u.email like '%%incompany%%' and u.email like '%%maxipas%%'then 'maxipas'
                    when u.email like '%%gerenteatendimento%%' and u.email like '%%maxipas%%' then 'maxipas'
                    when u.email like '%%setup.criciuma%%' and u.email like '%%maxipas%%' then 'maxipas'
                    else 'externo'
                end as equipe_maxipas
                FROM users u
            """, raw_conn)
        finally:
            raw_conn.close()

        # df.to_parquet(f'{folder_path}/teste_users.parquet')
    ch_info = Variable.get("var_clickhouse_conn", deserialize_json=True)
    ch = ClickhouseSync(
        ch_info['host'],
        ch_info['port'],
        ch_info['user'],
        ch_info['password'],
        ch_info['database'],
    )
    ch.connect()
    db_name = 'duon_datalake'
    tb_name = 'users'

    ### sincronizacao total - tabela dimensao
    if not ch.table_exists(db_name, tb_name):
        ch.create_table_from_df(db_name, tb_name, df)
    
    ch.clean_table(db_name, tb_name)
    ch.insert_df_in_batches_v3(db_name, tb_name, df)

task_sync_users = PythonOperator(
    task_id='task_sync_users',
    python_callable=func_sync_users,
    dag=dag,
    # trigger_rule=TriggerRule.ALL_DONE,
)

def func_sync_contractor():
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

        raw_conn = engine.raw_connection()
        try:
            df = pd.read_sql_query(r"""
                SELECT
                s.id as id_prestador
                , active_contract
                , "name" as prestador
                , trade_name
                , company_id
                , c.cidade
                , e.sigla as uf
                , p.nome as pais
                , soh.service_type_am as tipo_atendimento_manha
                , soh.service_type_pm as tipo_atendimento_tarde
                FROM suppliers s
                left join cidades c on c.id = s.city
                left join estados e on e.id = c.estado_id
                left join paises p on p.id = e.pais_id
                left join supplier_opening_hours soh on soh.supplier_id = s.id
            """, raw_conn)
        finally:
            raw_conn.close()

        # df.to_parquet(f'{folder_path}/teste_contractor.parquet')
    ch_info = Variable.get("var_clickhouse_conn", deserialize_json=True)
    ch = ClickhouseSync(
        ch_info['host'],
        ch_info['port'],
        ch_info['user'],
        ch_info['password'],
        ch_info['database'],
    )
    ch.connect()
    db_name = 'duon_datalake'
    tb_name = 'contractor'

    ### sincronizacao total - tabela dimensao
    if not ch.table_exists(db_name, tb_name):
        ch.create_table_from_df(db_name, tb_name, df)
    
    ch.clean_table(db_name, tb_name)
    ch.insert_df_in_batches_v3(db_name, tb_name, df)

task_sync_contractor = PythonOperator(
    task_id='task_sync_contractor',
    python_callable=func_sync_contractor,
    dag=dag,
    # trigger_rule=TriggerRule.ALL_DONE,
)

def func_sync_status_agendamentos():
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

        raw_conn = engine.raw_connection()
        try:
            df = pd.read_sql_query(r"""
                select * from status_agendamento
            """, raw_conn)
        finally:
            raw_conn.close()

        # df.to_parquet(f'{folder_path}/teste_status_agendamentos.parquet')
    ch_info = Variable.get("var_clickhouse_conn", deserialize_json=True)
    ch = ClickhouseSync(
        ch_info['host'],
        ch_info['port'],
        ch_info['user'],
        ch_info['password'],
        ch_info['database'],
    )
    ch.connect()
    db_name = 'duon_datalake'
    tb_name = 'status_agendamentos'

    ### sincronizacao total - tabela dimensao
    if not ch.table_exists(db_name, tb_name):
        ch.create_table_from_df(db_name, tb_name, df)
    
    ch.clean_table(db_name, tb_name)
    ch.insert_df_in_batches_v3(db_name, tb_name, df)

task_sync_status_agendamentos = PythonOperator(
    task_id='task_sync_status_agendamentos',
    python_callable=func_sync_status_agendamentos,
    dag=dag,
    # trigger_rule=TriggerRule.ALL_DONE,
)

def func_sync_tipo_exame():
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

        raw_conn = engine.raw_connection()
        try:
            df = pd.read_sql_query(r"""
                select * from tipo_exames
            """, raw_conn)
        finally:
            raw_conn.close()

        # df.to_parquet(f'{folder_path}/teste_tipo_exame.parquet')
    ch_info = Variable.get("var_clickhouse_conn", deserialize_json=True)
    ch = ClickhouseSync(
        ch_info['host'],
        ch_info['port'],
        ch_info['user'],
        ch_info['password'],
        ch_info['database'],
    )
    ch.connect()
    db_name = 'duon_datalake'
    tb_name = 'tipo_exame'

    ### sincronizacao total - tabela dimensao
    if not ch.table_exists(db_name, tb_name):
        ch.create_table_from_df(db_name, tb_name, df)
    
    ch.clean_table(db_name, tb_name)
    ch.insert_df_in_batches_v3(db_name, tb_name, df)

task_sync_tipo_exame = PythonOperator(
    task_id='task_sync_tipo_exame',
    python_callable=func_sync_tipo_exame,
    dag=dag,
    # trigger_rule=TriggerRule.ALL_DONE,
)

dummy_task = EmptyOperator(
    task_id="dummy_task"
)

def func_sync_agendamentos():
    cfg = Variable.get("duon_ssh_tunnel", deserialize_json=True)
    duon_db_password = Variable.get("duon_db_password")

    DB_URL = "postgresql+psycopg2://postgres:{pwd}@127.0.0.1:{port}/postgres"

    # === Conexão ClickHouse ===
    ch_info = Variable.get("var_clickhouse_conn", deserialize_json=True)
    ch = ClickhouseSync(
        ch_info['host'],
        ch_info['port'],
        ch_info['user'],
        ch_info['password'],
        ch_info['database'],
    )
    ch.connect()
    db_name = 'duon_datalake'
    tb_name = 'agendamentos'

    # Verifica se precisa carga histórica ou incremental
    if not ch.table_exists(db_name, tb_name) or ch.get_row_count(db_name, tb_name) == 0:
        historic = True
        modo = "historico"
    else:
        historic = False
        modo = "incremental"

    print(f"Modo de sincronização: {modo}")

    # === Geração da lista de meses ===
    start = pd.Period('2020-01', freq='M')   # início histórico (ajuste se quiser)
    end = pd.Period(date.today(), freq='M')
    meses = pd.period_range(start=start, end=end, freq='M')
    df_meses = pd.DataFrame({'ano': [p.year for p in meses], 'mes': [p.month for p in meses]})

    if not historic:
        # só os 2 últimos meses
        df_meses = df_meses.tail(2)

    with ssh_tunnel(
        ssh_host=cfg["SSH_HOST"],
        ssh_user=cfg["SSH_USER"],
        key_file=cfg["KEY_FILE"],
        remote_host=cfg["REMOTE_DB_HOST"],
        remote_port=cfg["REMOTE_DB_PORT"],
        ssh_port=cfg["SSH_PORT"],
    ) as local_port:

        engine = create_engine(DB_URL.format(pwd=duon_db_password, port=local_port))

        df_final = pd.DataFrame()

        raw_conn = engine.raw_connection()
        try:
            for _, row in df_meses.iterrows():
                ano, mes = row['ano'], row['mes']
                inicio_mes = pd.Timestamp(ano, mes, 1)
                fim_mes = inicio_mes + pd.offsets.MonthEnd(0)

                print(f"Processando {ano}-{mes:02d}")

                query_mes = f"""
                with data_filtrada as (
                    select
                        ag.id,
                        ag.id_funcionario,
                        ag.id_status_atual,
                        ag.id_cliente,
                        ag.id_prestador,
                        ag.company_id,
                        ag.id_tipoexame,
                        ag.dt_create - INTERVAL '3 hours' as data_criacao,
                        as2_min.min_dt_create - INTERVAL '3 hours' as data_status_agendado,
                        ag.data_sugestao_inicial - INTERVAL '3 hours' as data_sugestao_inicial,
                        ag.data_segestao_final - INTERVAL '3 hours' as data_sugestao_final,
                        ap.data_agendamento - INTERVAL '3 hours' as data_agendamento,
                        ap2.data_agendamento - INTERVAL '3 hours' as data_agendamento_exame_clinico,
                        ag.dt_delete - INTERVAL '3 hours' as data_delete,
                        ap.id_procedimento,
                        ag.user_responsavel_id,
                        ag.usa_reserva_horario,
                        ag.sequencial_ficha
                    from agendamentos ag
                    left join agendamento_procedimento ap
                        on ag.id = ap.id_agendamento and ap.dt_delete is null
                    left join agendamento_procedimento ap2
                        on ag.id = ap2.id_agendamento and ap2.id_procedimento in (720, 13965) and ap2.dt_delete is null
                    left join (
                        select id_agendamento, min(dt_create) as min_dt_create
                        from agendamento_status
                        where id_status = 8
                        group by id_agendamento
                    ) as2_min on ag.id = as2_min.id_agendamento
                    where ag.dt_delete is null
                    and ag.company_id in (1, 17)
                and ag.dt_create >= '{inicio_mes:%Y-%m-%d} 00:00:00'
                and ag.dt_create <= '{fim_mes:%Y-%m-%d} 23:59:59'
                ),
                minutos_validos as (
                    select *,
                        case
                            when data_status_agendado is not null
                                and data_status_agendado >= data_criacao
                            then (
                                select sum(
                                    case when extract(dow from generate_series) between 1 and 5 then 1 else 0 end
                                )
                                from generate_series(data_criacao, data_status_agendado, '1 minute')
                            )
                            else null
                        end as minutos_criacao_status_agendado
                    from data_filtrada
                )
                select * from minutos_validos;
                """

                df = pd.read_sql_query(query_mes, raw_conn)

                datetime_cols = [
                    "data_criacao",
                    "data_status_agendado",
                    "data_sugestao_inicial",
                    "data_sugestao_final",
                    "data_agendamento",
                    "data_agendamento_exame_clinico",
                    "data_delete",
                ]

                # após o read_sql_query:
                df = sanitize_datetime_columns(df, datetime_cols)
                df['id_prestador'] = df['id_prestador'].astype(str)
                df['id_tipoexame'] = df['id_tipoexame'].astype(str)
                df['id_funcionario'] = df['id_funcionario'].astype(str)
                df['id_cliente'] = df['id_cliente'].astype(str)
                if not df.empty:
                    # df['data_hora_atualizacao'] = datetime.now()
                    if historic:
                    # Primeira carga
                        datetime_cols = [
                            'data_criacao','data_status_agendado','data_sugestao_inicial',
                            'data_sugestao_final','data_agendamento',
                            'data_agendamento_exame_clinico','data_delete'
                        ]
                        ch.create_table_from_df(db_name, tb_name, df, datetime_nullable_cols=datetime_cols)
                        ch.insert_df_in_batches_v3(db_name, tb_name, df)
                    else:
                        df_final = pd.concat([df_final, df], ignore_index=True)
        finally:
            raw_conn.close()

    if not historic:
        # Incremental: substitui dados dos últimos 2 meses
        min_date = pd.to_datetime(df_final['data_criacao'].min()).strftime("%Y-%m-%d %H:%M:%S")
        ch.delete_data_by_date(db_name, tb_name, 'data_criacao', '>=', min_date)
        ch.optimize_table(db_name, tb_name)
        ch.insert_df_in_batches_v3(db_name, tb_name, df_final)

    print("✅ Sincronização concluída.")

task_sync_agendamentos = PythonOperator(
    task_id='task_sync_agendamentos',
    python_callable=func_sync_agendamentos,
    dag=dag,
    # trigger_rule=TriggerRule.ALL_DONE,
)

def func_sync_contagem_agendamento_status():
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

        raw_conn = engine.raw_connection()
        try:
            df = pd.read_sql_query(r"""
                SELECT
                ast.id_agendamento,
                COUNT(CASE WHEN ast.id_status = 8 THEN 1 END) AS contagem_agendamentos,
                COUNT(CASE WHEN ast.id_status = 11 THEN 1 END) AS contagem_reagendamentos,
                COUNT(CASE WHEN ast.id_status = 12 THEN 1 END) AS contagem_aplicacao_risco,
                COUNT(CASE WHEN ast.id_status = 17 THEN 1 END) AS contagem_deposito_antecipado
                FROM agendamento_status ast
                left join agendamentos a on a.id = ast.id_agendamento
                WHERE 1 = 1
                and id_status IN (8, 11, 12, 17) AND ast.dt_delete IS NULL
                -- and a.dt_update > (current_timestamp - interval '5 days')
                GROUP BY id_agendamento
                ORDER BY contagem_agendamentos DESC, contagem_reagendamentos DESC;
            """, raw_conn)
        finally:
            raw_conn.close()

        # df.to_parquet(f'{folder_path}/teste_contagem_agendamento_status.parquet')
    ch_info = Variable.get("var_clickhouse_conn", deserialize_json=True)
    ch = ClickhouseSync(
        ch_info['host'],
        ch_info['port'],
        ch_info['user'],
        ch_info['password'],
        ch_info['database'],
    )
    ch.connect()
    db_name = 'duon_datalake'
    tb_name = 'contagem_agendamento_status'

    ### sincronizacao total - tabela dimensao
    if not ch.table_exists(db_name, tb_name):
        ch.create_table_from_df(db_name, tb_name, df)
    
    ch.clean_table(db_name, tb_name)
    ch.insert_df_in_batches_v3(db_name, tb_name, df)

task_sync_contagem_agendamento_status = PythonOperator(
    task_id='task_sync_contagem_agendamento_status',
    python_callable=func_sync_contagem_agendamento_status,
    dag=dag,
    # trigger_rule=TriggerRule.ALL_DONE,
)

def func_sync_agendamento_status():
    cfg = Variable.get("duon_ssh_tunnel", deserialize_json=True)
    duon_db_password = Variable.get("duon_db_password")

    DB_URL = "postgresql+psycopg2://postgres:{pwd}@127.0.0.1:{port}/postgres"

    # === Conexão ClickHouse ===
    ch_info = Variable.get("var_clickhouse_conn", deserialize_json=True)
    ch = ClickhouseSync(
        ch_info['host'],
        ch_info['port'],
        ch_info['user'],
        ch_info['password'],
        ch_info['database'],
    )
    ch.connect()
    db_name = 'duon_datalake'
    tb_name = 'agendamento_status'

    # Verifica se precisa carga histórica ou incremental
    if not ch.table_exists(db_name, tb_name) or ch.get_row_count(db_name, tb_name) == 0:
        historic = True
        modo = "historico"
    else:
        historic = False
        modo = "incremental"

    print(f"Modo de sincronização: {modo}")

    # === Geração da lista de meses ===
    start = pd.Period('2020-01', freq='M')   # início histórico (ajuste se quiser)
    end = pd.Period(date.today(), freq='M')
    meses = pd.period_range(start=start, end=end, freq='M')
    df_meses = pd.DataFrame({'ano': [p.year for p in meses], 'mes': [p.month for p in meses]})

    if not historic:
        # só os 2 últimos meses
        df_meses = df_meses.tail(2)

    with ssh_tunnel(
        ssh_host=cfg["SSH_HOST"],
        ssh_user=cfg["SSH_USER"],
        key_file=cfg["KEY_FILE"],
        remote_host=cfg["REMOTE_DB_HOST"],
        remote_port=cfg["REMOTE_DB_PORT"],
        ssh_port=cfg["SSH_PORT"],
    ) as local_port:

        engine = create_engine(DB_URL.format(pwd=duon_db_password, port=local_port))

        df_final = pd.DataFrame()

        raw_conn = engine.raw_connection()
        try:
            for _, row in df_meses.iterrows():
                ano, mes = row['ano'], row['mes']
                inicio_mes = pd.Timestamp(ano, mes, 1)
                fim_mes = inicio_mes + pd.offsets.MonthEnd(0)

                print(f"Processando {ano}-{mes:02d}")

                query_mes = f"""
                    SELECT
                    a.id_agendamento,
                    a.id_status,
                    TO_CHAR(a.dt_create, 'YYYY/MM/DD HH24:MI:SS') || '.000000000' AS dt_create,
                    TO_CHAR(a.dt_delete, 'YYYY/MM/DD HH24:MI:SS') || '.000000000' AS dt_delete,
                    TO_CHAR(ag.dt_create, 'YYYY/MM/DD HH24:MI:SS') || '.000000000' AS dt_create_agendamento
                    FROM agendamento_status a
                    LEFT JOIN agendamentos ag ON ag.id = a.id_agendamento
                    where 1 = 1
                    and ag.dt_create >= '{inicio_mes:%Y-%m-%d} 00:00:00'
                    and ag.dt_create <= '{fim_mes:%Y-%m-%d} 23:59:59'
                """

                df = pd.read_sql_query(query_mes, raw_conn)
                # df['id_agendamento'] = df['id_agendamento'].astype(str)
                df['id_status'] = df['id_status'].astype(str)

                if not df.empty:
                    # df['data_hora_atualizacao'] = datetime.now()
                    if historic:
                    # Primeira carga
                        ch.create_table_from_df(db_name, tb_name, df)
                        ch.insert_df_in_batches_v3(db_name, tb_name, df)
                    else:
                        df_final = pd.concat([df_final, df], ignore_index=True)
        finally:
            raw_conn.close()

    if not historic:
        # Incremental: substitui dados dos últimos 2 meses
        min_date = pd.to_datetime(df_final['dt_create_agendamento'].min()).strftime("%Y-%m-%d %H:%M:%S")
        ch.delete_data_by_date(db_name, tb_name, 'dt_create_agendamento', '>=', min_date)
        ch.optimize_table(db_name, tb_name)
        ch.insert_df_in_batches_v3(db_name, tb_name, df_final)

    print("✅ Sincronização concluída.")

task_sync_agendamento_status = PythonOperator(
    task_id='task_sync_agendamento_status',
    python_callable=func_sync_agendamento_status,
    dag=dag,
    # trigger_rule=TriggerRule.ALL_DONE,
)

def func_sync_contagem_agendado_status():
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

        raw_conn = engine.raw_connection()
        try:
            df = pd.read_sql_query(r"""
                SELECT
                id_agendamento,
                TO_CHAR(MIN(dt_create), 'YYYY/MM/DD HH24:MI:SS') || '.000000000'  AS dt_status_agendado
                FROM agendamento_status
                WHERE id_status = 8
                AND dt_delete IS NULL
                -- and id_agendamento = 771343
                GROUP BY id_agendamento;
            """, raw_conn)
        finally:
            raw_conn.close()

        # df.to_parquet(f'{folder_path}/teste_agendado_status.parquet')
    ch_info = Variable.get("var_clickhouse_conn", deserialize_json=True)
    ch = ClickhouseSync(
        ch_info['host'],
        ch_info['port'],
        ch_info['user'],
        ch_info['password'],
        ch_info['database'],
    )
    ch.connect()
    db_name = 'duon_datalake'
    tb_name = 'agendado_status'

    ### sincronizacao total - tabela dimensao
    if not ch.table_exists(db_name, tb_name):
        ch.create_table_from_df(db_name, tb_name, df)
    
    ch.clean_table(db_name, tb_name)
    ch.insert_df_in_batches_v3(db_name, tb_name, df)

task_sync_contagem_agendado_status = PythonOperator(
    task_id='task_sync_contagem_agendado_status',
    python_callable=func_sync_contagem_agendado_status,
    dag=dag,
    # trigger_rule=TriggerRule.ALL_DONE,
)

def func_sync_contagem_agendamento_status_atual():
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

        raw_conn = engine.raw_connection()
        try:
            df = pd.read_sql_query(r"""
                SELECT
                t1.id_agendamento
                , t1.dt_create as data_inicio_status
                , t1.descricao
                , t1.id_status
                , a.id_funcionario
                , a.id_cliente
                , a.id_prestador
                FROM agendamento_status t1
                JOIN (
                    SELECT id_agendamento, MAX(dt_create) AS max_dt_create
                    FROM agendamento_status
                    GROUP BY id_agendamento
                ) t2
                ON t1.id_agendamento = t2.id_agendamento AND t1.dt_create = t2.max_dt_create
                left join agendamentos a on a.id = t1.id_agendamento
                where a.company_id in (1, 17)
            """, raw_conn)
        finally:
            raw_conn.close()

        # df.to_parquet(f'{folder_path}/teste_agendamento_status_atual.parquet')
    ch_info = Variable.get("var_clickhouse_conn", deserialize_json=True)
    ch = ClickhouseSync(
        ch_info['host'],
        ch_info['port'],
        ch_info['user'],
        ch_info['password'],
        ch_info['database'],
    )
    ch.connect()
    db_name = 'duon_datalake'
    tb_name = 'agendamento_status_atual'

    ### sincronizacao total - tabela dimensao
    if not ch.table_exists(db_name, tb_name):
        ch.create_table_from_df(db_name, tb_name, df)
    
    ch.clean_table(db_name, tb_name)
    ch.insert_df_in_batches_v3(db_name, tb_name, df)

task_sync_contagem_agendamento_status_atual = PythonOperator(
    task_id='task_sync_contagem_agendamento_status_atual',
    python_callable=func_sync_contagem_agendamento_status_atual,
    dag=dag,
    # trigger_rule=TriggerRule.ALL_DONE,
)

def func_sync_procedimentos():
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

        raw_conn = engine.raw_connection()
        try:
            df = pd.read_sql_query(r"""
                select * from "procedures" p
            """, raw_conn)
        finally:
            raw_conn.close()

        # df.to_parquet(f'{folder_path}/teste_procedures.parquet')
    ch_info = Variable.get("var_clickhouse_conn", deserialize_json=True)
    ch = ClickhouseSync(
        ch_info['host'],
        ch_info['port'],
        ch_info['user'],
        ch_info['password'],
        ch_info['database'],
    )
    ch.connect()
    db_name = 'duon_datalake'
    tb_name = 'procedures'

    ### sincronizacao total - tabela dimensao
    if not ch.table_exists(db_name, tb_name):
        ch.create_table_from_df(db_name, tb_name, df)
    
    ch.clean_table(db_name, tb_name)
    ch.insert_df_in_batches_v3(db_name, tb_name, df)

task_sync_procedimentos = PythonOperator(
    task_id='task_sync_procedimentos',
    python_callable=func_sync_procedimentos,
    dag=dag,
    # trigger_rule=TriggerRule.ALL_DONE,
)

task_trigger_outra_dag = TriggerDagRunOperator(
    task_id="task_trigger_outra_dag",
    trigger_dag_id="maxipas_duon_002_dw",  # coloque aqui o dag_id da outra DAG
    # conf={"param1": "valor1", "param2": "valor2"},  # opcional, envia parâmetros
    wait_for_completion=False,  # True se quiser esperar a outra DAG terminar
    # poke_interval=60,           # usado se wait_for_completion=True
    dag=dag,
)

task_create_folder_if_not_exists >> [
    task_sync_customers,
    task_sync_companies,
    task_sync_employees,
    task_sync_users,
    task_sync_contractor,
    task_sync_status_agendamentos,
    task_sync_tipo_exame,
] >> dummy_task >> [
    task_sync_agendamentos,
    task_sync_contagem_agendamento_status,
    task_sync_agendamento_status,
    task_sync_contagem_agendado_status,
    task_sync_contagem_agendamento_status_atual,
    task_sync_procedimentos,
] >> task_trigger_outra_dag
