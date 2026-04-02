from clickhouse_driver import Client
import pandas as pd

# Se não houver airflow instalado, AirflowException vira Exception comum
try:
    from airflow.exceptions import AirflowException
except ImportError:
    AirflowException = Exception
pd.set_option('display.max_columns', 50)
class ClickhouseSync:
    def __init__(self,host,port,user,password,database):
        ...
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.database = database
        self.client = None

    def connect(self):
        """Estabelece a conexão com o banco de dados ClickHouse."""
        try:
            self.client = Client(
                host=self.host,
                port=self.port,
                user=self.user,
                password=self.password,
                database=self.database
            )
            df = self.execute_query_to_df("show databases")
            print("Conexão estabelecida com sucesso!")
        except Exception as e:
            print(f"Erro ao conectar ao banco de dados: {e}")
            raise AirflowException(e)

    def test_connection(self):
        """Realiza uma consulta simples para testar a conexão."""
        if self.client:
            try:
                query = "SELECT version()"
                result = self.client.execute(query)
                print(f"Versão do ClickHouse: {result[0][0]}")
            except Exception as e:
                print(f"Erro ao realizar a consulta: {e}")
                raise AirflowException(e)
        else:
            print("Cliente não conectado ao banco de dados.")

    def create_database_if_not_exists(self, database_name):
        """Cria uma database caso não exista."""
        if self.client:
            try:
                query = f"CREATE DATABASE IF NOT EXISTS {database_name}"
                self.client.execute(query)
                print(f"Database '{database_name}' criado ou já existe.")
            except Exception as e:
                print(f"Erro ao criar a database '{database_name}': {e}")
                raise AirflowException(e)
        else:
            print("Cliente não conectado ao banco de dados.")

    def drop_database(self, db_name):
        """Remove um banco de dados, exceto o banco de dados principal definido no __init__."""
        if self.client:
            if db_name != self.database:
                try:
                    query = f"DROP DATABASE IF EXISTS {db_name}"
                    self.client.execute(query)
                    print(f"Banco de dados '{db_name}' removido com sucesso.")
                except Exception as e:
                    print(f"Erro ao remover o banco de dados '{db_name}': {e}")
                    raise AirflowException(e)
            else:
                print(f"O banco de dados '{db_name}' não pode ser removido, pois é o banco de dados principal.")
        else:
            print("Cliente não conectado ao banco de dados.")

    def df_to_clickhouse_type(self, dtype):
        """Converte tipos de dados pandas para tipos de dados ClickHouse."""
        if pd.api.types.is_integer_dtype(dtype):
            return 'Int32'
        elif pd.api.types.is_float_dtype(dtype):
            return 'Float64'
        elif pd.api.types.is_bool_dtype(dtype):
            return 'UInt8'
        elif pd.api.types.is_datetime64_any_dtype(dtype):
            return 'DateTime'
        else:
            return 'String'
        
    def create_table_from_df(
            self,
            db_name: str,
            table_name: str,
            df: pd.DataFrame,
            datetime_nullable_cols: list[str] | None = None,
        ):
        """
        Cria uma tabela a partir de um DataFrame.
        - Colunas passadas em `datetime_nullable_cols` são forçadas a `Nullable(DateTime)`,
        mesmo que no DataFrame venham como string/objeto.
        - Demais colunas seguem a inferência de tipos, com `Nullable(...)`
        se o DF contiver valores nulos.

        Args
        ----
        db_name : str
            Banco de destino.
        table_name : str
            Nome da tabela a ser criada.
        df : pd.DataFrame
            DataFrame de referência.
        datetime_nullable_cols : list[str] | None
            Colunas que devem ser salvas como `Nullable(DateTime)`.
        """
        datetime_nullable_cols = set(datetime_nullable_cols or [])

        if not self.client:
            print("Cliente não conectado ao banco de dados.")
            return

        try:
            self.create_database_if_not_exists(db_name)

            columns = []
            for col_name, dtype in df.dtypes.items():
                # --- tipo base inferido ---
                if col_name in datetime_nullable_cols:
                    click_type = "DateTime"  # força DateTime
                    is_nullable = True        # sempre Nullable
                else:
                    click_type = self.df_to_clickhouse_type(dtype)
                    is_nullable = df[col_name].isnull().any()

                if is_nullable:
                    click_type = f"Nullable({click_type})"

                columns.append(f"`{col_name}` {click_type}")

            columns_str = ",\n    ".join(columns)

            query = f"""
            CREATE TABLE IF NOT EXISTS {db_name}.{table_name} (
                {columns_str}
            )
            ENGINE = MergeTree()
            ORDER BY tuple()
            """
            self.client.execute(query)
            print(f"Tabela '{table_name}' criada no banco '{db_name}' com sucesso.")
        except Exception as e:
            print(f"Erro ao criar a tabela '{table_name}': {e}")
            raise AirflowException(e)

    def insert_df_in_batches(self, db_name, table_name, df, batch_size=200000):
        """Insere dados de um DataFrame em uma tabela no ClickHouse em lotes de batch_size, garantindo tipos de dados compatíveis."""
        if self.client:
            try:
                # Passo 1: Obter os tipos de dados das colunas da tabela no banco
                query_get_types = f"DESCRIBE TABLE {db_name}.{table_name}"
                table_schema = self.client.execute(query_get_types)
                
                # Criar um dicionário com os nomes das colunas e seus respectivos tipos de dados
                column_types = {column[0]: column[1] for column in table_schema}
                
                # Passo 2: Verificar os tipos de dados e transformar conforme necessário
                for col in df.columns:
                    expected_type = column_types.get(col)
                    
                    if expected_type:
                        # Mapear o tipo do ClickHouse para um tipo Python equivalente (exemplo básico)
                        if 'Int' in expected_type:
                            df[col] = df[col].astype(int)
                        elif 'Float' in expected_type:
                            df[col] = df[col].astype(float)
                        elif 'String' in expected_type or 'FixedString' in expected_type:
                            df[col] = df[col].astype(str)
                        elif 'Date' in expected_type or 'DateTime' in expected_type:
                            df[col] = pd.to_datetime(df[col])
                        # Aqui, você pode adicionar outros tipos conforme necessário

                # Passo 3: Dividir o DataFrame em lotes de tamanho batch_size e inserir no banco
                for i in range(0, len(df), batch_size):
                    batch_df = df.iloc[i:i+batch_size]

                    # Converter o DataFrame para uma lista de tuplas (formato esperado pelo ClickHouse)
                    data = [tuple(x) for x in batch_df.to_numpy()]
                    
                    # Gerar a lista de colunas para o INSERT
                    columns_str = ', '.join([f"`{col}`" for col in df.columns])
                    
                    # Query de inserção
                    query = f"INSERT INTO {db_name}.{table_name} ({columns_str}) VALUES"
                    
                    # Executar a inserção dos dados
                    self.client.execute(query, data)
                    
                    print(f"Lote {i//batch_size + 1} inserido com sucesso.")
            except Exception as e:
                print(f"Erro ao inserir dados na tabela '{table_name}': {e}")
                raise AirflowException(e)
        else:
            print("Cliente não conectado ao banco de dados.")

    def clean_table(self,db_name,table_name):
        if self.client:
            try:
                query = f"DELETE FROM {db_name}.{table_name} WHERE 1 = 1"
                self.client.execute(query)
                print(f"Dados da tabela {db_name}.{table_name} deletados com sucesso")
            except Exception as e:
                print(f"Erro ao inserir dados na tabela '{table_name}': {e}")
                raise AirflowException(e)
        else:
            print("Cliente não conectado ao banco de dados.")

    def drop_table(self, db_name, table_name):
        """Remove uma tabela de um banco de dados."""
        if self.client:
            try:
                query = f"DROP TABLE IF EXISTS {db_name}.{table_name}"
                self.client.execute(query)
                print(f"Tabela '{table_name}' no banco de dados '{db_name}' removida com sucesso.")
            except Exception as e:
                print(f"Erro ao remover a tabela '{table_name}': {e}")
                raise AirflowException(e)
        else:
            print("Cliente não conectado ao banco de dados.")

    def delete_data_by_date(self, db_name, table_name, date_column, comparator, date_value):
        """
        Apaga dados de uma tabela com base em uma comparação de datas.
        
        Args:
        db_name (str): Nome do banco de dados.
        table_name (str): Nome da tabela.
        date_column (str): Nome da coluna de data para comparação.
        comparator (str): Tipo de comparador ('>', '>=', '<', '<=', '=').
        date_value (str): Valor da data para comparação (formato 'YYYY-MM-DD').
        """
        if self.client:
            valid_comparators = ['>', '>=', '<', '<=', '=']
            if comparator not in valid_comparators:
                print(f"Comparador '{comparator}' inválido. Use um dos seguintes: {valid_comparators}")
                return
            
            try:
                query = f"""
                DELETE FROM {db_name}.{table_name}
                WHERE `{date_column}` {comparator} '{date_value}'
                """
                self.client.execute(query)
                print(f"Dados da tabela '{table_name}' no banco '{db_name}' com '{date_column} {comparator} {date_value}' deletados com sucesso.")
            except Exception as e:
                print(f"Erro ao deletar dados: {e}")
                raise AirflowException(e)
        else:
            print("Cliente não conectado ao banco de dados.")

    def get_row_count(self, db_name, table_name):
        """
        Retorna o número de registros em uma tabela específica de um banco de dados.
        
        Args:
        db_name (str): Nome do banco de dados.
        table_name (str): Nome da tabela.
        
        Returns:
        int: Contagem de registros na tabela.
        """
        if self.client:
            try:
                query = f"SELECT count(*) FROM {db_name}.{table_name}"
                result = self.client.execute(query)
                row_count = result[0][0]
                print(f"A tabela '{table_name}' no banco '{db_name}' contém {row_count} registros.")
                return row_count
            except Exception as e:
                print(f"Erro ao obter a contagem de registros da tabela '{table_name}': {e}")
                raise AirflowException(e)
        else:
            print("Cliente não conectado ao banco de dados.")
            return None

    def table_exists(self, db_name, table_name):
        """
        Verifica se uma tabela existe em um banco de dados específico.
        
        Args:
        db_name (str): Nome do banco de dados.
        table_name (str): Nome da tabela.
        
        Returns:
        bool: True se a tabela existir, False caso contrário.
        """
        if self.client:
            try:
                query = f"EXISTS TABLE {db_name}.{table_name}"
                result = self.client.execute(query)
                exists = result[0][0] == 1
                print(f"A tabela '{table_name}' no banco '{db_name}' {'existe' if exists else 'não existe'}.")
                return exists
            except Exception as e:
                print(f"Erro ao verificar a existência da tabela '{table_name}': {e}")
                raise AirflowException(e)
        else:
            print("Cliente não conectado ao banco de dados.")
            return False
        
    def execute_query_to_df(self, query):
        """
        Executa uma query e retorna o resultado como um DataFrame do Pandas.
        
        Args:
        query (str): A query SQL a ser executada.
        
        Returns:
        pd.DataFrame: DataFrame contendo os resultados da query.
        """
        if self.client:
            try:
                # Executa a query e obtém os resultados
                result = self.client.execute(query, with_column_types=True)
                
                # A função execute retorna duas coisas quando with_column_types=True:
                # 1. A lista de resultados
                # 2. A lista de colunas com seus tipos [(coluna, tipo), ...]
                data, columns_info = result
                
                # Extrai os nomes das colunas a partir da descrição retornada
                column_names = [col[0] for col in columns_info]
                
                # Retorna os resultados como um DataFrame
                df = pd.DataFrame(data, columns=column_names)
                return df
            
            except Exception as e:
                print(f"Erro ao executar a query: {e}")
                raise AirflowException(e)
        else:
            print("Cliente não conectado ao banco de dados.")
            return None

    # Novos métodos para gerenciamento de views
    def create_view(self, db_name, view_name, select_query):
        """
        Cria uma view no ClickHouse.

        Args:
            db_name (str): Nome do banco de dados.
            view_name (str): Nome da view a ser criada.
            select_query (str): Consulta SQL que define a view.
        """
        if self.client:
            try:
                # Assegura que o banco de dados existe
                self.create_database_if_not_exists(db_name)

                # Define a consulta para criar a view
                query = f"""
                CREATE OR REPLACE VIEW {db_name}.{view_name} AS
                {select_query}
                """
                self.client.execute(query)
                print(f"View '{view_name}' criada no banco de dados '{db_name}' com sucesso.")
            except Exception as e:
                print(f"Erro ao criar a view '{view_name}': {e}")
                raise AirflowException(e)
        else:
            print("Cliente não conectado ao banco de dados.")

    def drop_view(self, db_name, view_name):
        """
        Remove uma view do ClickHouse.

        Args:
            db_name (str): Nome do banco de dados.
            view_name (str): Nome da view a ser removida.
        """
        if self.client:
            try:
                query = f"DROP VIEW IF EXISTS {db_name}.{view_name}"
                self.client.execute(query)
                print(f"View '{view_name}' no banco de dados '{db_name}' removida com sucesso.")
            except Exception as e:
                print(f"Erro ao remover a view '{view_name}': {e}")
                raise AirflowException(e)
        else:
            print("Cliente não conectado ao banco de dados.")

    def export_view_to_parquet(self, db_name, view_name, output_file_path):
        """
        Exporta o resultado de uma view para um arquivo Parquet.

        Args:
            db_name (str): Nome do banco de dados.
            view_name (str): Nome da view a ser exportada.
            output_file_path (str): Caminho para o arquivo Parquet de destino.
        """
        if self.client:
            try:
                query = f"COPY {db_name}.{view_name} TO '{output_file_path}' (FORMAT Parquet, COMPRESSION 'SNAPPY')"
                self.client.execute(query)
                print(f"View '{view_name}' exportada para o arquivo Parquet '{output_file_path}' com sucesso.")
            except Exception as e:
                print(f"Erro ao exportar a view '{view_name}' para Parquet: {e}")
                raise AirflowException(e)
        else:
            print("Cliente não conectado ao banco de dados.")

    def optimize_table(self, db_name, table_name):
        if self.client:
            try:
                query = f"OPTIMIZE TABLE {db_name}.{table_name} FINAL"
                self.client.execute(query)
                print(f"Tabela '{table_name}' otimizada com sucesso.")
            except Exception as e:
                print(f"Erro ao otimizar a tabela '{table_name}': {e}")
                raise AirflowException(e)
        else:
            print("Cliente não conectado ao banco de dados.")

    def execute_command(self, command):
        """Executa um comando no banco de dados fornecido por uma string via argumento.

        Args:
            command (str): O comando SQL a ser executado.

        Returns:
            list: Resultado da execução do comando.
        """
        if self.client:
            try:
                result = self.client.execute(command)
                print("Comando executado com sucesso!")
                return result
            except Exception as e:
                print(f"Erro ao executar o comando: {e}")
                raise AirflowException(e)
        else:
            print("Cliente não conectado ao banco de dados.")
        return None
    
    def create_view_if_not_exists(self, db_name, view_name, select_query):
        """Cria uma view no banco de dados caso ela não exista.

        Args:
            view_name (str): Nome da view a ser criada.
            select_query (str): Query SELECT para definir o conteúdo da view.

        Returns:
            None
        """
        if self.client:
            try:
                check_query = f"EXISTS VIEW {db_name}.{view_name}"
                exists = self.client.execute(check_query)
                if exists[0][0] == 0:
                    create_query = f"CREATE VIEW {db_name}.{view_name} AS {select_query}"
                    self.client.execute(create_query)
                    print(f"View '{db_name}.{view_name}' criada com sucesso!")
                else:
                    print(f"View '{db_name}.{view_name}' já existe.")
            except Exception as e:
                print(f"Erro ao criar a view: {e}")
                raise AirflowException(e)
        else:
            print("Cliente não conectado ao banco de dados.")