from datetime import datetime
import pandas as pd
import numpy as np
import math
from ch import ClickhouseSync
from duon_ssh import ssh_tunnel
from sqlalchemy import create_engine, text

from utils.normalizar_colunas import sanitize_datetime_columns
from utils.normalizar_colunas import sanitize_boolean_columns

# Airflow
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models import Variable
from airflow.operators.empty import EmptyOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator


dag = DAG(
    dag_id='sincronizacao_maxipas_duon',
    description='Dag responsável pelas sincronizações do banco Duon',
    schedule_interval = "0 9,17 * * *",
    start_date=datetime(2025, 6, 25), 
    catchup = False,
    max_active_runs=1,
)

db_name = 'duon_datalake_2'

def read_sql(query, engine):
    with engine.connect() as conn:
        result = conn.execute(text(query))
        return pd.DataFrame(result.fetchall(), columns=result.keys())

# Função auxiliar
def get_clickhouse_conn():
    ch_info = Variable.get("var_clickhouse_conn", deserialize_json=True)
    ch = ClickhouseSync(
        ch_info['host'],
        ch_info['port'],
        ch_info['user'],
        ch_info['password'],
        ch_info['database'],
    )
    ch.connect()
    return ch

def func_sincronizacao_companias():
    ch = get_clickhouse_conn()
    tb_name = 'companias'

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
        query = """
            select * from companies c 
        """
        df = read_sql(query,engine)
    if not ch.table_exists(db_name,tb_name):
        ch.create_table_from_df(db_name,tb_name,df)
        ch.ensure_all_columns_nullable(db_name,tb_name)
    ch.clean_table(db_name,tb_name)
    ch.insert_df_in_batches_v3(db_name,tb_name,df)

task_sincronizacao_companias = PythonOperator(
    task_id='task_sincronizacao_companias',
    python_callable=func_sincronizacao_companias,
    dag=dag,
)

def func_sincronizacao_clientes():
    ch = get_clickhouse_conn()
    tb_name = 'clientes'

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
        query = """
            SELECT
                c.id,
                c.name,
                c.trade_name,
                c.company_id,
                c.code,
                c.user_id_create,
                c.user_id_update,
                c.created_at,
                c.updated_at,
                c.deleted_at,
                c.financial_outstanding,
                c.aso_retido,
                c.integracao_terceiros,
                c.quem_agenda,
                c.quem_avisa,
                c.particularidades,
                c.tipo_inscricao,
                c.inscricao,
                c.ativo,
                c.inscricao_estadual,
                c.inscricao_municipal,
                c.numero_contrato,
                c.data_assinatura_contrato,
                c.id_cnae,
                c.nome_responsavel_interno_comercial,
                c.cargo_responsavel_interno_comercial,
                c.telefone_responsavel_interno_comercial,
                c.email_responsavel_interno_comercial,
                c.nome_responsavel_interno_financeiro,
                c.cargo_responsavel_interno_financeiro,
                c.telefone_responsavel_interno_financeiro,
                c.email_responsavel_interno_financeiro,
                c."nome_responsavel_interno_eSocial",
                c."cargo_responsavel_interno_eSocial" ,
                c."telefone_responsavel_interno_eSocial",
                c."email_responsavel_interno_eSocial",
                c.id_medico,
                c.codigo_externo,
                c.integracao_soc,
                c.id_grupo,
                c.apelido,
                c.grau_risco,
                c.cep,
                c.logradouro,
                c.numero,
                c.complemento,
                c.bairro,
                c.id_cidade,
                c.usuario_define_quem_agenda_avisa,
                c.situacao,
                c.classificacao,
                c.desabilitar_questionario_risco,
                c.esocial_certificado_id,
                c.esocial_ativo,
                c.esocial_certificado_proprio,
                c.reagendar_falta_consulta,
                c.limite_reagendamento,
                c.enviar_anexo_manipulacao_alimentos,
                c.url_logo,
                c.usa_reserva_horario,
                c.agenda_utilizada,
                c.permite_alterar_metodo_reserva_horario,
                c.envia_email_funcionario_sem_hierarquia,
                c.apenas_funcionarios_inativos_exame_demissional,
                c.id_estado,
                c.integra_funcionario_senior,
                c.email_integra_funcionario_senior,
                c.retroativo,
                c.status_gro,
                c.company_name_gupy,
                c.permite_convocacao_exames,
                c.tempo_convocacao_exames,
                c.permite_buscar_procedimentos_nao_realizados,
                c.validacao_automatica_gro,
                c.kit_atendimento,
                c.nao_alterar_situacao_no_demissional,
                c.mensagem_promocional_mavi,
                -- campos das tabelas auxiliares
                g.descricao AS grupo,
                cd.cidade,
                e.sigla AS uf
            FROM customers c
            LEFT JOIN grupos g ON g.id = c.id_grupo
            LEFT JOIN cidades cd ON cd.id = c.id_cidade
            LEFT JOIN estados e ON e.id = cd.estado_id
            WHERE 1 = 1
            AND c.deleted_at IS NULL;
        """
        df = read_sql(query,engine)
    if not ch.table_exists(db_name,tb_name):
        ch.create_table_from_df(db_name,tb_name,df)
        ch.ensure_all_columns_nullable(db_name,tb_name)
    ch.clean_table(db_name,tb_name)
    ch.insert_df_in_batches_v3(db_name,tb_name,df)

task_sincronizacao_clientes = PythonOperator(
    task_id='task_sincronizacao_clientes',
    python_callable=func_sincronizacao_clientes,
    dag=dag,
)

def func_sincronizacao_usuarios():
    ch = get_clickhouse_conn()
    tb_name = 'usuarios'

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
        query = r"""
            select 
                *,
                case
                when u.email like '%%redenacional%%' and u.email like '%%maxipas%%' then 'maxipas'
                when u.email like '%%periodicos.criciuma%%' and u.email like '%%maxipas%%' then 'maxipas'
                when u.email like '%%incompany%%' and u.email like '%%maxipas%%'then 'maxipas'
                when u.email like '%%gerenteatendimento%%' and u.email like '%%maxipas%%' then 'maxipas'
                when u.email like '%%setup.criciuma%%' and u.email like '%%maxipas%%' then 'maxipas'
                else 'externo'
            end as equipe_maxipas
            from users u 
        """
        df = read_sql(query,engine)
    if not ch.table_exists(db_name,tb_name):
        ch.create_table_from_df(db_name,tb_name,df)
        ch.ensure_all_columns_nullable(db_name,tb_name)
    ch.clean_table(db_name,tb_name)
    ch.insert_df_in_batches_v3(db_name,tb_name,df)

task_sincronizacao_usuarios = PythonOperator(
    task_id='task_sincronizacao_usuarios',
    python_callable=func_sincronizacao_usuarios,
    dag=dag,

)

def func_sincronizacao_fornecedores():
    ch = get_clickhouse_conn()
    tb_name = 'fornecedores'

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
        query = """
            SELECT
                s.id,
                s.active_contract,
                s.name,
                s.trade_name,
                s.company_id,
                s.code,
                s.type,
                s.zip_code,
                s.street,
                s.number,
                s.address_complement,
                s.neighborhood,
                s.city,
                s.created_at,
                s.updated_at,
                s.deleted_at,
                s.address_reference,
                s.days_in_advance,
                s.cnpj,
                s.systems_and_technologies_id,
                s.advance_deposit,
                s.nina_api_key,
                s.email,
                s.phone,
                s.commercial_phone,
                s.nome_titular_conta,
                s.cpf_titular_conta,
                s.cnpj_titular_conta,
                s.nome_banco,
                s.codigo_agencia,
                s.conta_corrente,
                s.codigo_banco,
                s.id_agenda,
                s.status_integracao_soc,
                s.atende_todas_cidades,
                s.codigo_empresa_principal,
                s.chave_acesso,
                s.codigo_responsavel,
                s.codigo_usuario_soc,
                s.codigo_exporta_dados,
                s.chave_acesso_exporta_dados,
                s.metodo_pagamento,
                s.chave_pix,
                s.gerar_aso_com_data,
                s.nao_permitido_realizar_agendamento,
                s.saldo,
                s.data_atualizacao_valor_procedimentos,
                s.atende_aso_retido,
                s.permite_confirmacao_prestador,
                s.prioridade,
                s.username,
                s.politica_reembolso,
                s.gerar_credito,
                s.contato_whatsapp,
                s.atendimento_digital,
                s.prestador_principal,
                -- Campos das tabelas auxiliares
                c.cidade,
                e.sigla AS uf,
                p.nome AS pais,
                soh.service_type_am AS tipo_atendimento_manha,
                soh.service_type_pm AS tipo_atendimento_tarde
            FROM suppliers s
            LEFT JOIN cidades c ON c.id = s.city
            LEFT JOIN estados e ON e.id = c.estado_id
            LEFT JOIN paises p ON p.id = e.pais_id
            LEFT JOIN supplier_opening_hours soh ON soh.supplier_id = s.id
        """
        df = read_sql(query,engine)
    if not ch.table_exists(db_name,tb_name):
        ch.create_table_from_df(db_name,tb_name,df)
        ch.ensure_all_columns_nullable(db_name,tb_name)
    ch.clean_table(db_name,tb_name)
    ch.insert_df_in_batches_v3(db_name,tb_name,df)

task_sincronizacao_fornecedores = PythonOperator(
    task_id='task_sincronizacao_fornecedores',
    python_callable=func_sincronizacao_fornecedores,
    dag=dag,
)

def func_sincronizacao_tipo_exame():
    ch = get_clickhouse_conn()
    tb_name = 'tipo_exames'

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
        query = """
            SELECT
                te.id,
                te.descricao,
                te.dt_create,
                te.dt_update,
                te.dt_delete,
                te.user_id,
                te.codigo_soc,
                te.esocial_codigo
            FROM tipo_exames te;
        """
        df = read_sql(query,engine)
    if not ch.table_exists(db_name,tb_name):
        ch.create_table_from_df(db_name,tb_name,df)
        ch.ensure_all_columns_nullable(db_name,tb_name)
    ch.clean_table(db_name,tb_name)
    ch.insert_df_in_batches_v3(db_name,tb_name,df)

task_sincronizacao_tipo_exame = PythonOperator(
    task_id='task_sincronizacao_tipo_exame',
    python_callable=func_sincronizacao_tipo_exame,
    dag=dag,
)

def func_sincronizacao_procedimentos():
    ch = get_clickhouse_conn()
    tb_name = 'procedimentos'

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
        query = """
            SELECT
                p.id,
                p.company_id,
                p.name,
                p.code,
                p.rh_code,
                p.created_at,
                p.updated_at,
                p.deleted_at,
                p.duration,
                p.clinical,
                p.recommendation,
                p.id_exame_nina,
                p.dias_antecedencia,
                p.user_id_create,
                p.user_id_update,
                p.envia_esocial,
                p.procedimento_diagnostico_id,
                p.observacao_diagnostico_procedimento,
                p.sexo,
                p.conduta_profissional,
                p.clinico_obrigatorio,
                p.ativo,
                p.hora_marcada,
                p.ocupacional,
                p.agendamento_automatico,
                p.pcd,
                p.id_sugestao,
                p.observacao_agendamento_consulta,
                p.procedimentos_reserva_horario_id
            FROM procedures p;
        """
        df = read_sql(query,engine)
    if not ch.table_exists(db_name,tb_name):
        ch.create_table_from_df(db_name,tb_name,df)
        ch.ensure_all_columns_nullable(db_name,tb_name)
    ch.clean_table(db_name,tb_name)
    ch.insert_df_in_batches_v3(db_name,tb_name,df)

taks_sincronizacao_procedimentos = PythonOperator(
    task_id='taks_sincronizacao_procedimentos',
    python_callable=func_sincronizacao_procedimentos,
    dag=dag,
)

def func_sincronizacao_status_agendamentos():
    ch = get_clickhouse_conn()
    tb_name = 'status_agendamento'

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
        query = """
            SELECT
                id,
                descricao,
                primevue_color,
                dt_create,
                dt_update,
                dt_delete,
                user_id,
                icon_name,
                hex_color,
                hex_color_indicadores
            FROM
                status_agendamento;
        """
        df = read_sql(query,engine)
    if not ch.table_exists(db_name,tb_name):
        ch.create_table_from_df(db_name,tb_name,df)
        ch.ensure_all_columns_nullable(db_name,tb_name)
    ch.clean_table(db_name,tb_name)
    ch.insert_df_in_batches_v3(db_name,tb_name,df)

task_sincronizacao_status_agendamentos = PythonOperator(
    task_id='task_sincronizacao_status_agendamentos',
    python_callable=func_sincronizacao_status_agendamentos,
    dag=dag,
)

def func_sincronizacao_colaboradores():
    base_query = """
    with tb as (
    SELECT
        ce.id,
        ce.customer_id,
        ce.name,
        ce.registration,
        ce.code,
        ce.sex,
        ce.admission_date,
        ce.resignation_date,
        ce.civil_state,
        ce.pis_pasep,
        ce.rg,
        ce.rg_state,
        ce.rg_dispatcher,
        ce.rg_date,
        ce.cpf,
        ce.ctps,
        ce.ctps_state,
        ce.zip_code,
        ce.address,
        ce.address_complement,
        ce.neighborhood,
        ce.city,
        ce.state,
        ce.email,
        ce.deficiency,
        ce.last_movementation_date,
        ce.commercial_phone,
        ce.phone,
        ce.origin_detail,
        ce.created_at,
        ce.updated_at,
        ce.deleted_at,
        ce.customer_hierarchy_id,
        ce.multiple_links,
        ce.effective,
        ce.change_date,
        ce.codigo_soc,
        ce.situation,
        ce.categoria_trabalhador_id,
        ce.pcd,
        ce.data_nascimento,
        ce.mudou_risco,
        ce.status_integracao_soc,
        ce.matricula_cliente,
        ce.nome_social,
        ce.matricula_esocial,
        -- colunas derivadas e dos joins
        CONCAT(c.code, '-', ce.codigo_soc) AS id_funcionario_soc,
        cb.name AS unidade,
        UPPER(cd.name) AS setor,
        UPPER(cp.name) AS cargo,
        CASE 
            WHEN ce.situation = 'INATIVO' AND ce.resignation_date IS NULL THEN ce.updated_at
            ELSE ce.resignation_date
        END AS dt_demissao,
        CASE 
            WHEN ce.situation = 'INATIVO' AND ce.resignation_date IS NULL THEN 'INATIVO (sem data demissão)'
            WHEN ce.situation = 'ATIVO' THEN 'ATIVO'
            ELSE 'DEMITIDO (com data de demissão)'
        END AS status
    FROM
        customer_employees ce
    LEFT JOIN customer_hierarchies ch ON ce.customer_hierarchy_id = ch.id
    LEFT JOIN customer_branches cb ON cb.id = ch.customer_branch_id
    LEFT JOIN customer_positions cp ON ch.customer_position_id = cp.id
    LEFT JOIN customer_departments cd ON ch.customer_department_id = cd.id
    LEFT JOIN customers c ON c.id = ce.customer_id
    order by ce.id
    )
    """

    ch = get_clickhouse_conn()
    tb_name = 'colaboradores'
    if ch.table_exists(db_name,tb_name):
        ch.clean_table(db_name, tb_name)
  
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
        
        q_contagem = f"{base_query} select count(*) as total_dados from tb"
        contagem = read_sql(q_contagem, engine)
        total = contagem.loc[0, "total_dados"]
        print(f"Total de registros: {total}")
        
        batch_size = 100000
        num_batches = math.ceil(total / batch_size)

        for i in range(num_batches):
            offset = i * batch_size
            q_page = f"""{base_query}
            select * from tb
            limit {batch_size} offset {offset}
            """
            print(f"Buscando bloco {i+1}/{num_batches} (OFFSET {offset})...")
            df = read_sql(q_page, engine)

            treat_cols = ['dt_demissao', 'data_nascimento']

            df = sanitize_datetime_columns(df, treat_cols)
            if not ch.table_exists(db_name,tb_name):
                ch.create_table_from_df(db_name, tb_name, df)
                ch.ensure_all_columns_nullable(db_name,tb_name)
                
            ch.insert_df_in_batches_v3(db_name, tb_name, df)

task_sincronizacao_colaboradores = PythonOperator(
    task_id='task_sincronizacao_colaboradores',
    python_callable=func_sincronizacao_colaboradores,
    dag=dag,
)

def func_sincronizacao_agendamentos():
    ch = get_clickhouse_conn()
    tb_name = 'agendamentos'

    force_historic = True
    if force_historic and ch.table_exists(db_name,tb_name):
        ch.clean_table(db_name,tb_name)

    if not ch.table_exists(db_name,tb_name) or ch.get_row_count(db_name,tb_name) == 0:
        historic = True
        print('modo historico')
    else:
        historic = False
        print('modo incremental')
    
    meses_modo_incremental = 3
    df_incremental = pd.DataFrame()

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
        query_datas = """
            select
                min(dt_create) as minimo_data_criacao,
                max(dt_create) as maximo_data_criacao
            from
                agendamentos
        """
        datas_minima_maxima = read_sql(query_datas,engine)
        min_data = pd.to_datetime(datas_minima_maxima.loc[0, "minimo_data_criacao"])
        max_data = pd.to_datetime(datas_minima_maxima.loc[0, "maximo_data_criacao"])

       
        if pd.isna(min_data) or pd.isna(max_data):
            df_periodos = pd.DataFrame(columns=["ano", "mes"])
        else:
            min_ms = min_data.to_period("M").to_timestamp(how="start")
            max_ms = pd.Timestamp.now().to_period("M").to_timestamp(how="start")

            periodos = pd.date_range(start=min_ms, end=max_ms, freq="MS")
            df_periodos = pd.DataFrame({
                "ano": periodos.year.astype(int),
                "mes": periodos.month.astype(int),
            })
        if not historic:
            df_periodos = df_periodos[-meses_modo_incremental:]
        for index,row in df_periodos.iterrows():
            print(row['ano'],row['mes'])
            query = f"""
                SELECT
                    ag.id,
                    ag.nome_solicitante,
                    ag.email_solicitante,
                    ag.telefone_solicitante,
                    ag.data_sugestao_inicial,
                    ag.data_segestao_final,
                    ag.periodo,
                    ag.observacao,
                    ag.telefone_funcionario,
                    ag.reside_fora_do_pais,
                    ag.tipo_retorno,
                    ag.data_liberacao,
                    ag.anexo_consulta,
                    ag.motivo_consulta,
                    ag.detalhe_consulta,
                    ag.dt_create,
                    ag.dt_update,
                    ag.dt_delete,
                    ag.id_funcionario,
                    ag.id_prestador,
                    ag.id_cliente,
                    ag.id_status_atual,
                    ag.id_status_atual_atendimento,
                    ag.id_cidade,
                    ag.id_tipoexame,
                    ag.user_id,
                    ag.tipo,
                    ag.sequencial_ficha,
                    ag.quem_agenda,
                    ag.quem_avisa,
                    ag.alteracoes_realizar,
                    ag.situacao,
                    ag.status_comparecimento,
                    ag.sequencial_resultado,
                    ag.pcd,
                    ag.erro_processamento,
                    ag.msg_erro_processamento,
                    ag.etapa_processamento,
                    ag.usa_reserva_horario,
                    ag.aso_em_dia,
                    ag.telemedicina,
                    ag.company_id,
                    ag.pode_processar,
                    ag.user_responsavel_id,
                    ag.horario_marcado_prestador,
                    ag.deposito_antecipado,
                    ag.link_telemedicina,
                    ag.quantidade_falta_consulta,
                    ag.id_pre_solicitacao,
                    ag.aso_responsavel_id,
                    ag.aso_examinador_id,
                    ag.aso_data_emissao,
                    ag.parecer_aso,
                    ag.motivo_exames_em_dia,
                    ag.status_agrupamento,
                    ag.data_homologacao,
                    ag.informacoes_pcd,
                    ag.justificativa,
                    ag.id_solicitante,
                    ag.pre_admissao,
                    ag.aso_localizado_soc,
                    ag.processando_kit_atendimento,
                    ag.resposta_comparecimento_nina,
                    ag.reprocessar_kit,
                    ag.email_retorno_trabalho_enviado,
                    ag.observacao_prestador,
                    ag.aceitar_observacao,
                    ag.tipo_atendimento,
                    ag.tipo_agendamento,
                    ag.autoagendamento,
                    ag.convocacao_periodico,
                    ag.envio_fluxo_confirmacao,
                    ag.fluxo_confirmacao,
                    ag.envio_fluxo_agendamento,
                    ag.fluxo_agendamento,
                    ag.observacao_prestador_laudo_pcd,
                    -- campos calculados e derivados dos joins
                    as2_min.min_dt_create - INTERVAL '3 hours' AS data_status_agendado
                FROM agendamentos ag
                LEFT JOIN (
                    SELECT 	
                        id_agendamento, 
                        MIN(dt_create) AS min_dt_create
                    FROM agendamento_status
                    WHERE id_status = 8
                    GROUP BY id_agendamento
                ) AS as2_min ON ag.id = as2_min.id_agendamento
                WHERE ag.dt_delete IS NULL
                AND EXTRACT(YEAR FROM ag.dt_create) = {row['ano']}
                AND EXTRACT(MONTH FROM ag.dt_create) = {row['mes']};
            """
            df = read_sql(query,engine)

            treat_cols = [
                'id_prestador',
                'parecer_aso',
                'id_tipoexame',
                'id_funcionario',
                'id_cliente',
                'id_cidade',
                'user_responsavel_id'
            ]
            for col in treat_cols:
                df[col] = (
                    df[col]
                    .replace([np.inf, -np.inf, ""], np.nan)  # remove inválidos
                    .fillna(-1)                              # substitui nulos se você quiser um default
                    .astype(int)
                )

            treat_cols = [
                'data_agendamento_exame_clinico',
                'data_agendamento'
            ]

            df = sanitize_datetime_columns(df, treat_cols)

            bool_cols = [
                "pre_admissao"
            ]

            df = sanitize_boolean_columns(df, bool_cols)

            if historic and not ch.table_exists(db_name,tb_name):
                ch.create_table_from_df(db_name,tb_name,df)
                ch.ensure_all_columns_nullable(db_name,tb_name)
            if historic:
                ch.insert_df_in_batches_v3(db_name,tb_name,df)
            else:
                df_incremental = pd.concat([df_incremental,df],axis = 0)
        
        if not historic:
            min_dt = pd.to_datetime(df_incremental['dt_create'].min()).strftime("%Y-%m-%d %H:%M:%S")
            ch.delete_data_by_date(db_name,tb_name,'dt_create','>=',min_dt)
            ch.insert_df_in_batches_v3(db_name,tb_name,df_incremental)

task_sincronizacao_agendamentos = PythonOperator(
    task_id='task_sincronizacao_agendamentos',
    python_callable=func_sincronizacao_agendamentos,
    dag=dag,
)

def func_sincronizacao_agendamentos_status():
    ch = get_clickhouse_conn()
    tb_name = 'agendamento_status'

    force_historic = False
    if force_historic and ch.table_exists(db_name,tb_name):
        ch.clean_table(db_name,tb_name)

    if not ch.table_exists(db_name,tb_name) or ch.get_row_count(db_name,tb_name) == 0:
        historic = True
        print('modo historico')
    else:
        historic = False
        print('modo incremental')
    meses_modo_incremental = 3
    df_incremental = pd.DataFrame()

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
        query_datas = """
            select
                min(dt_create) as minimo_data_criacao,
                max(dt_create) as maximo_data_criacao
            from
                agendamento_status
        """
        datas_minima_maxima = read_sql(query_datas,engine)
        min_data = pd.to_datetime(datas_minima_maxima.loc[0, "minimo_data_criacao"])
        max_data = pd.to_datetime(datas_minima_maxima.loc[0, "maximo_data_criacao"])

        if pd.isna(min_data) or pd.isna(max_data):
            df_periodos = pd.DataFrame(columns=["ano", "mes"])
        else:
            min_ms = min_data.to_period("M").to_timestamp(how="start")
            max_ms = pd.Timestamp.now().to_period("M").to_timestamp(how="start")
            
            periodos = pd.date_range(start=min_ms, end=max_ms, freq="MS")
            df_periodos = pd.DataFrame({
                "ano": periodos.year.astype(int),
                "mes": periodos.month.astype(int),
            })
        if not historic:
            df_periodos = df_periodos[-meses_modo_incremental:]
        for index,row in df_periodos.iterrows():
            print(row['ano'],row['mes'])
            ano = row['ano']
            mes = row['mes']
            query = f"""
                SELECT
                    a.id,
                    a.sequencial,
                    a.descricao,
                    a.dt_create,
                    a.dt_update,
                    a.dt_delete,
                    a.user_id,
                    a.id_agendamento,
                    a.id_status,
                    a.observacao,
                    a.sla,
                    a.descricao_motivo_outros,
                    ag.dt_create AS dt_create_agendamento
                FROM
                    agendamento_status a
                LEFT JOIN
                    agendamentos ag ON ag.id = a.id_agendamento
                WHERE
                    a.dt_delete IS NULL
                    AND EXTRACT(YEAR FROM ag.dt_create) = {ano}
                    AND EXTRACT(MONTH FROM ag.dt_create) = {mes};
            """
            df = read_sql(query,engine)

            treat_cols = [
                'user_id',
                'id_status',
            ]
            for col in treat_cols:
                df[col] = (
                    df[col]
                    .replace([np.inf, -np.inf, ""], np.nan)  # remove inválidos
                    .fillna(-1)                              # substitui nulos se você quiser um default
                    .astype(int)
                )

            if historic and not ch.table_exists(db_name,tb_name):
                ch.create_table_from_df(db_name,tb_name,df)
                ch.ensure_all_columns_nullable(db_name,tb_name)
            if historic:
                ch.insert_df_in_batches_v3(db_name,tb_name,df)
            else:
                df_incremental = pd.concat([df_incremental,df],axis = 0)
        
        if not historic:
            min_dt = pd.to_datetime(df_incremental['dt_create_agendamento'].min()).strftime("%Y-%m-%d %H:%M:%S")
            ch.delete_data_by_date(db_name,tb_name,'dt_create_agendamento','>=',min_dt)
            ch.insert_df_in_batches_v3(db_name,tb_name,df_incremental)

task_sincronizacao_agendamentos_status = PythonOperator(
    task_id='task_sincronizacao_agendamentos_status',
    python_callable=func_sincronizacao_agendamentos_status,
    dag=dag,
)

def func_sincronizacao_agendamento_procedimento():
    ch = get_clickhouse_conn()
    tb_name = 'agendamento_procedimento'

    force_historic = True
    if force_historic and ch.table_exists(db_name, tb_name):
        ch.clean_table(db_name, tb_name)

    if not ch.table_exists(db_name, tb_name) or ch.get_row_count(db_name, tb_name) == 0:
        historic = True
        print('[agendamento_procedimento] modo histórico')
    else:
        historic = False
        print('[agendamento_procedimento] modo incremental')

    meses_modo_incremental = 3
    df_incremental = pd.DataFrame()

    # Conexão DUON via túnel SSH 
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
        query_datas = """
            SELECT
                MIN(dt_create) AS minimo_data_criacao,
                MAX(dt_create) AS maximo_data_criacao
            FROM agendamento_procedimento
        """
        datas_minima_maxima = read_sql(query_datas, engine)

        min_data = pd.to_datetime(datas_minima_maxima.loc[0, "minimo_data_criacao"])
        max_data = pd.to_datetime(datas_minima_maxima.loc[0, "maximo_data_criacao"])

        if pd.isna(min_data) or pd.isna(max_data):
            df_periodos = pd.DataFrame(columns=["ano", "mes"])
        else:
            min_ms = min_data.to_period("M").to_timestamp(how="start")
            max_ms = pd.Timestamp.now().to_period("M").to_timestamp(how="start")
            periodos = pd.date_range(start=min_ms, end=max_ms, freq="MS")
            df_periodos = pd.DataFrame({
                "ano": periodos.year.astype(int),
                "mes": periodos.month.astype(int),
            })

        if not historic:
            df_periodos = df_periodos[-meses_modo_incremental:]

        for _, row in df_periodos.iterrows():
            ano = int(row['ano']); mes = int(row['mes'])
            print(f"[agendamento_procedimento] período {ano}-{mes:02d}")

            query = f"""
                SELECT
                    id,
                    data_resultado,
                    ind_resultado,
                    ref_resultado,
                    desc_resultado,
                    data_agendamento,
                    recommendation,
                    id_prestador,
                    dt_create,
                    dt_update,
                    dt_delete,
                    id_agendamento,
                    id_procedimento,
                    id_profissional,
                    user_id,
                    id_ambiente,
                    nina_schedule_id,
                    data_ultimo_exame,
                    aso,
                    cobrar_exame,
                    exame_particular,
                    codigo_soc_agendamento,
                    exames_em_dia,
                    agenda_utilizada,
                    agenda_reserva_id,
                    nao_envia_mensagem_nina,
                    array_nina_schedule_id,
                    id_prestador_anterior,
                    "horarioMarcado"  as horario_marcado
                FROM agendamento_procedimento
                WHERE
                    dt_delete IS NULL
                    AND EXTRACT(YEAR  FROM dt_create) = {ano}
                    AND EXTRACT(MONTH FROM dt_create) = {mes};
            """

            df = read_sql(query, engine)

            date_cols = [
                'data_resultado','data_agendamento','dt_create','dt_update',
                'dt_delete','data_ultimo_exame'
            ]
            for col in [c for c in date_cols if c in df.columns]:
                df[col] = pd.to_datetime(df[col], errors='coerce')

            if df.empty:
                continue
            int_cols = [
                'id_prestador','id_agendamento','id_procedimento','id_profissional',
                'user_id','id_ambiente','agenda_reserva_id','id_prestador_anterior'
            ]
           
            for col in [c for c in int_cols if c in df.columns]:
                df[col] = (
                    df[col]
                    .replace([np.inf, -np.inf, ""], np.nan)
                    .fillna(-1)
                    .astype(int)
                )
            treat_cols = ['data_agendamento']

            df = sanitize_datetime_columns(df, treat_cols)
            if historic and not ch.table_exists(db_name, tb_name):
                ch.create_table_from_df(db_name, tb_name, df)
                ch.ensure_all_columns_nullable(db_name, tb_name)

            if historic:
                ch.insert_df_in_batches_v3(db_name, tb_name, df)
            else:
                df_incremental = pd.concat([df_incremental, df], axis=0, ignore_index=True)
                
        if not historic and not df_incremental.empty:
            min_dt = pd.to_datetime(df_incremental['dt_create'].min()).strftime("%Y-%m-%d %H:%M:%S")
            ch.delete_data_by_date(db_name, tb_name, 'dt_create', '>=', min_dt)
            ch.insert_df_in_batches_v3(db_name, tb_name, df_incremental)


task_sincronizacao_agendamento_procedimento = PythonOperator(
    task_id='task_sincronizacao_agendamento_procedimento',
    python_callable=func_sincronizacao_agendamento_procedimento,
    dag=dag,
)

task_trigger_agendamentos = TriggerDagRunOperator(
    task_id="task_trigger_agendamentos",
    trigger_dag_id="atlas_agendamento",
)

def func_sincronizacao_config_sla():
    ch = get_clickhouse_conn()
    tb_name = 'configuracoes_sla'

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
        query = "SELECT * FROM configuracoes_sla cs"
        df = read_sql(query,engine)
    
    if not ch.table_exists(db_name,tb_name):
        ch.create_table_from_df(db_name,tb_name,df)
        ch.ensure_all_columns_nullable(db_name,tb_name)
    ch.clean_table(db_name,tb_name)
    ch.insert_df_in_batches_v3(db_name,tb_name,df)

task_sincronizacao_config_sla = PythonOperator(
    task_id='task_sincronizacao_config_sla',
    python_callable=func_sincronizacao_config_sla,
    dag=dag,
)

start = EmptyOperator(
    task_id="start",
    dag=dag,
)

dummy = EmptyOperator(
    task_id="dummy",
    dag=dag,
)

start >> [
    task_sincronizacao_companias,
    task_sincronizacao_clientes,
    task_sincronizacao_usuarios,
    task_sincronizacao_fornecedores,
    task_sincronizacao_tipo_exame,
    taks_sincronizacao_procedimentos,
    task_sincronizacao_status_agendamentos, 
    task_sincronizacao_colaboradores,
] >> dummy >> [
    task_sincronizacao_agendamentos,
    task_sincronizacao_agendamentos_status,
    task_sincronizacao_agendamento_procedimento,
    task_sincronizacao_config_sla
] >> task_trigger_agendamentos

task_sincronizacao_agendamentos