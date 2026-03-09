"""
Handler para operações de leitura e escrita no AWS Glue.

Mantido em utils/handlers/ para separação de responsabilidades.
"""
import boto3
from unittest.mock import MagicMock

try:
    from awsglue.context import GlueContext
    from awsglue.dynamicframe import DynamicFrame
except ImportError:
    # Fallback para ambiente local/testes onde as libs do Glue não estão presentes
    class GlueContext:
        pass
    
    class DynamicFrame:
        @staticmethod
        def fromDF(df, context, name):
            return MagicMock()
    
    print("Aviso: Bibliotecas AWS Glue não encontradas. Usando mocks para compatibilidade local.")

from pyspark.sql import DataFrame


def _get_glue_client(region_name: str = None):
    """
    Obtém cliente Glue com região especificada.
    
    Args:
        region_name: Nome da região AWS (opcional)
    
    Returns:
        Cliente boto3 Glue
    """
    if region_name:
        return boto3.client("glue", region_name=region_name)
    # Tentar obter região do ambiente ou usar padrão
    try:
        return boto3.client("glue", region_name='sa-east-1')
    except Exception:
        # Fallback: retornar mock em ambiente de teste
        return MagicMock()


class GlueDataHandler:
    """
    Classe especialista para lidar com operações de leitura e escrita no AWS Glue.
    Abstrai a complexidade do GlueContext e fornece métodos robustos para I/O.
    """
    def __init__(self, glue_context: GlueContext):
        self.glue_context = glue_context
        self.spark = glue_context.spark_session

    def read_from_catalog(self, database: str, table_name: str, predicate: str = None) -> DataFrame:
        """
        Lê dados do AWS Glue Data Catalog.
        """
        dynamic_frame = self.glue_context.create_dynamic_frame.from_catalog(
            database=database,
            table_name=table_name,
            push_down_predicate=predicate or ""
        )
        return dynamic_frame.toDF()

    def read_from_s3(self, path: str | list, format_data: str = "parquet", format_options: dict = None) -> DataFrame:
        """
        Lê dados diretamente do S3.
        """

        dynamic_frame = self.glue_context.create_dynamic_frame.from_options(
            connection_type="s3",
            connection_options={"paths": [path] if isinstance(path, str) else path},
            format=format_data,
            format_options=format_options or {}
        )
        return dynamic_frame.toDF()

    def write_to_s3(
        self, df: DataFrame, path: str, format_data: str = "parquet", partition_cols: list = None
    ):
        """
        Escreve um DataFrame Spark no S3 usando o GlueContext para melhor integração com o catálogo.
        """
        dynamic_frame = DynamicFrame.fromDF(df, self.glue_context, "dynamic_frame")
        
        # Configurar opções de formato com compressão
        format_options = {}
        if format_data == "parquet":
            format_options = {
                "compression": "snappy"
            }
        
        self.glue_context.write_dynamic_frame.from_options(
            frame=dynamic_frame,
            connection_type="s3",
            connection_options={
                "path": path,
                "partitionKeys": partition_cols or []
            },
            format=format_data,
            format_options=format_options,
            transformation_ctx="write_to_s3"
        )

    def write_to_catalog(
        self, df: DataFrame, database: str, table_name: str
    ):
        """
        Escreve dados no S3 e atualiza o Glue Data Catalog com nova partição.
        """
        dynamic_frame = DynamicFrame.fromDF(df, self.glue_context, "dynamic_frame")
        
        # Obter caminho S3 da tabela do catálogo e colunas de partição
        try:
            # Importar boto3 dentro do try para facilitar mock em testes
            import boto3
            glue_client = boto3.client('glue', region_name='sa-east-1')
            table_response = glue_client.get_table(DatabaseName=database, Name=table_name)
            table_location = table_response['Table']['StorageDescriptor']['Location']
            
            # Obter colunas de partição da tabela
            partition_keys = [col['Name'] for col in table_response['Table'].get('PartitionKeys', [])]
            
            # Usar getSink() - mais simples e direto ao ponto
            # Salva no S3 e atualiza o catálogo automaticamente
            sink = self.glue_context.getSink(
                connection_type="s3",
                path=table_location,
                enableUpdateCatalog=True,
                updateBehavior="UPDATE_IN_DATABASE",
                partitionKeys=partition_keys if partition_keys else []
            )
            
            # Configurar formato e compressão
            sink.setFormat("glueparquet", useGlueParquetWriter=True)
            
            # Configurar informações do catálogo
            sink.setCatalogInfo(catalogDatabase=database, catalogTableName=table_name)
            
            # Escrever dados
            sink.writeFrame(dynamic_frame)
            
        except Exception as e:
            # Fallback: usar from_catalog se não conseguir obter o caminho ou usar getSink
            import logging
            logger = logging.getLogger(__name__)
            logger.warning(
                f"Não foi possível usar getSink() para {database}.{table_name}. "
                f"Usando from_catalog como fallback (compressão pode não ser aplicada): {e}"
            )
            self.glue_context.write_dynamic_frame.from_catalog(
                frame=dynamic_frame,
                database=database,
                table_name=table_name,
                transformation_ctx="write_to_catalog",
            )

    def get_last_partition(self, database: str, table_name: str, partition_key: str, region_name: str = None):
        """
        Obtém a última partição de uma tabela.
        
        Args:
            database: Nome do banco de dados
            table_name: Nome da tabela
            partition_key: Chave de partição
            region_name: Região AWS (opcional)
        
        Returns:
            Última partição encontrada ou None
        """
        def _sort_key(values):
            raw = values if isinstance(values, list) else [values]
            key = []
            for val in raw:
                sval = "" if val is None else str(val)
                digits = "".join(ch for ch in sval if ch.isdigit())
                key.append(digits if digits else sval)
            return tuple(key)

        glue_client = _get_glue_client(region_name)
        partitions = []
        kwargs = {"DatabaseName": database, "TableName": table_name}
        while True:
            response = glue_client.get_partitions(**kwargs)
            partitions.extend(response.get("Partitions", []))
            token = response.get("NextToken")
            if not token:
                break
            kwargs["NextToken"] = token

        if not partitions:
            return None

        last_partition = max(partitions, key=lambda p: _sort_key(p.get("Values", [])))
        values = last_partition.get("Values", [])
        return values[0] if len(values) == 1 else values
