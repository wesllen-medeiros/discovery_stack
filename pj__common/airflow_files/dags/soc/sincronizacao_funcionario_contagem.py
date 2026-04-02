from datetime import date, datetime
import pandas as pd
from ch import ClickhouseSync
from airflow.models import Variable

# Airflow
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dagrun_operator import TriggerDagRunOperator

dag = DAG(
    dag_id="soc_funcionario_contagem",
    description='Dag responsável pela sincronização dos funcionários da contagem de ativos da empresa',
    schedule_interval=None, 
    start_date=datetime(2025, 6, 25), 
    catchup=False,
    max_active_runs=1
) 

def func_sincronizacao_contagem():
    from utils.soc_exporta_dados import exporta_dados
    from utils.normalizar_colunas import normalize_columns

    ch_info = Variable.get("var_clickhouse_conn", deserialize_json=True)
    ch = ClickhouseSync(
        ch_info['host'],
        ch_info['port'],
        ch_info['user'],
        ch_info['password'],
        ch_info['database'],
    )
    ch.connect()
    db_name = 'soc_datalake'
    tb_name = 'funcionario_status'
    
    empresas = ch.execute_query_to_df("SELECT * FROM soc_datalake.empresa")
    
    if not ch.table_exists(db_name, tb_name):
        for empresa_codigo in empresas['codigo']:
            response = exporta_dados({
                'empresa': str(empresa_codigo),
                'codigo': '7758',
                'chave': '27ff4105cee47e7df5ba',
                'tipoSaida': 'json',
                'ativo': 'sim',
                'inativo': 'sim',
                'afastado': 'sim',
                'pendente': 'sim',
                'ferias': 'sim'
            }, "get")

            if response:
                df = pd.DataFrame(response)
                df.columns = normalize_columns(df.columns)
                ch.create_table_safe_from_df(db_name, tb_name, df)
                ch.ensure_all_columns_nullable(db_name, tb_name)
  
    ch.clean_table(db_name, tb_name)
    for empresa_codigo in empresas['codigo']:
        empresa_codigo = str(empresa_codigo)

        parametros = {
            'empresa': empresa_codigo,
            'codigo': '7758',
            'chave': '27ff4105cee47e7df5ba',
            'tipoSaida': 'json',
            'ativo': 'sim',
            'inativo': 'sim',
            'afastado': 'sim',
            'pendente': 'sim',
            'ferias': 'sim'
        }

        response = exporta_dados(parametros, "get")

        if response:
            df = pd.DataFrame(response)
            df.columns = normalize_columns(df.columns)
            ch.optimize_table(db_name, tb_name)
            ch.insert_df_in_batches_v3(db_name, tb_name, df)
        
task_sincronizacao_funcionario_contagem = PythonOperator(
    task_id="task_sincronizacao_funcionario_contagem",
    python_callable=func_sincronizacao_contagem,
    dag=dag,
)

# task_trigger_tratatmento_painel_admnistrativo = TriggerDagRunOperator(
#     task_id="task_trigger_tratatmento_painel_admnistrativo",
#     trigger_dag_id="atlas_painel_admistrativo_tratamento",
#     reset_dag_run=True,
#     conf={"message": "Chamando atlas_painel_admistrativo_tratamento via TriggerDagRunOperator"},
#     trigger_rule="all_success",
#     dag=dag
# )

task_sincronizacao_funcionario_contagem
# task_sincronizacao_funcionario_contagem >> task_trigger_tratatmento_painel_admnistrativo



        

     

     
