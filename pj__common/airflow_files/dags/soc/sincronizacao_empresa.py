from datetime import date, datetime, timedelta
import pandas as pd
import numpy as np

# Airflow
from airflow import DAG
from airflow.operators.python import PythonOperator

dag = DAG(
    dag_id="soc_empresa",
    description='Dag responsável por pegar as empresas atualizadas da API do SOC',
    schedule_interval="0 */2 * * *", 
    start_date=datetime(2025, 6, 25), 
    catchup=False
)      
   
# Sincronizar os dados da ficha clinica no clickhouse
def func_sincronizacao_empresa_banco():
    from ch import ClickhouseSync
    from airflow.models import Variable
    from utils.soc_exporta_dados import exporta_dados
    from utils.normalizar_colunas import normalize_columns
    empresa_principal = Variable.get("var_soc_empresa_principal", deserialize_json=True)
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
    table_name = 'empresa'
    
    parametros = {
        "empresa":empresa_principal,
        "codigo":"137921",        
        "chave":"f61820f061f285aeac45",
        "tipoSaida":"json"
    }
    metodo = "get"
    empresas = exporta_dados(parametros,metodo)
    df = pd.DataFrame(empresas)
    df.columns = normalize_columns(df)
    
    print(df)
     
    if not ch.table_exists(db_name, table_name):
        ch.create_table_safe_from_df(db_name, table_name, df)
        ch.ensure_all_columns_nullable(db_name, table_name)
        
    ch.clean_table(db_name, table_name)
    ch.optimize_table(db_name, table_name)
    ch.insert_df_in_batches_v3(db_name, table_name, df)
        
task_sincronizacao_empresa_banco = PythonOperator(
    task_id="task_sincronizacao_empresa_banco",
    python_callable=func_sincronizacao_empresa_banco,
    dag=dag,
)

task_sincronizacao_empresa_banco


        

     

     
