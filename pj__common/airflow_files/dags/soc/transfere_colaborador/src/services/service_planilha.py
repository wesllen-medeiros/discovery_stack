import pandas as pd
from smb_serv import smb_operations

def buscar_planilha_servidor(smb,share_name,remote_directory,local_filename,local_download_path):
   smb_operations(smb,share_name,remote_directory,local_filename,local_download_path)

def buscar_dados_planilha():
   original_path = "/opt/airflow/dags/transfere_colaborador/src/docs/Transferir Colaboradores.xlsx"
   df = pd.read_excel(original_path)
   df = df.values.tolist()[1:]
   return df


  
