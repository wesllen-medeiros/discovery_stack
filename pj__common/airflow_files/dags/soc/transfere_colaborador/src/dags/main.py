from datetime import datetime

# Airflow
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule
from airflow.models import Variable

dag = DAG(
    dag_id="rpa_transfere_colaborador_soc",
    schedule=None, 
    start_date=datetime(2025, 7, 1), 
    catchup=False
) 

def func_buscar_planilha_servidor():
    from airflow.models import Variable
    from transfere_colaborador.src.services.service_planilha import buscar_planilha_servidor
    
    smb = Variable.get("var_smb_conn", deserialize_json=True)
    share_name="Arquivos"
    remote_directory="Nova Pasta"
    local_download_path="/opt/airflow/dags/transfere_colaborador/src/docs/"
    local_filename = "Transferir Colaboradores.xlsx"
    
    buscar_planilha_servidor(smb,share_name,remote_directory,local_filename,local_download_path)
    
task_buscar_planilha_servidor = PythonOperator(
    task_id="task_buscar_planilha_servidor",
    python_callable=func_buscar_planilha_servidor,
    dag=dag,
)
    
# def func_buscar_dados_planilha():  
#     from  transfere_colaborador.src.services.service_planilha import buscar_dados_planilha
#     df = buscar_dados_planilha()
#     return df

# task_buscar_dados_planilha = PythonOperator(
#     task_id="task_buscar_dados_planilha",
#     python_callable=func_buscar_dados_planilha,
#     dag=dag,
#     trigger_rule=TriggerRule.ALL_DONE
# )       

# def transferir_funcionario(ti):
#     from ch import ClickhouseSync
#     from airflow.models import Variable
#     from transfere_colaborador.src.services.service_soc import transferir_funcionario
#     from utils.soc_exporta_dados import exporta_dados
    
#     login_info = Variable.get("var_soc_login", deserialize_json=True)
#     empresa_principal = Variable.get("var_soc_empresa_principal", deserialize_json=True)
#     parametros = {
#         "empresa":empresa_principal,
#         "codigo":"28606",
#         "chave":"ef7daba1e4da3fdb632a",
#         "tipoSaida":"json",
#         "ativo":""
#     }

#     metodo = "get"
#     empresa_unidade = exporta_dados(parametros, metodo)
#     df = ti.xcom_pull(task_ids="task_buscar_dados_planilha")
    
#     for item in df:
#         transferir_funcionario(login_info,empresa_principal,item,empresa_unidade)
    
# task_transferir_funcionario = PythonOperator(
#     task_id="task_transferir_funcionario",
#     python_callable=transferir_funcionario,
#     dag=dag,
#     trigger_rule=TriggerRule.ALL_DONE
# )

# task_buscar_planilha_servidor >> task_buscar_dados_planilha >> task_transferir_funcionario
task_buscar_planilha_servidor

