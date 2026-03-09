"""
Handler para operações de leitura e escrita no AWS Glue.

Mantido em utils/handlers/ para separação de responsabilidades.
"""
from typing import Tuple, List

import logging
import boto3

from datetime import datetime
from unittest.mock import MagicMock

try:
    from awsglue.context import GlueContext
    from awsglue.dynamicframe import DynamicFrame
except ImportError:
    # Fallback para ambiente local/testes onde as libs do Glue não estão presentes
    class GlueContext: pass

    class DynamicFrame:
        @staticmethod
        def fromDF(df, context, name):
            return MagicMock()

    print("Aviso: Bibliotecas AWS Glue não encontradas. Usando mocks para compatibilidade local.")

from pyspark.sql import DataFrame


logger = logging.getLogger(__name__)


class GlueDataHandler:
    """
    Classe especialista para lidar com operações de leitura e escrita no AWS Glue.
    Abstrai a complexidade do GlueContext e fornece métodos robustos para I/O.
    """

    def __init__(self, glue_context: GlueContext):
        self.glue_context = glue_context
        self.spark = glue_context.spark_session

    @staticmethod
    def _glue_client(region_name: str = None):
        """Obtém cliente Glue com região especificada."""
        if region_name:
            return boto3.client("glue", region_name=region_name)
        try:
            return boto3.client("glue")
        except Exception:
            # Fallback: retornar mock em ambiente de teste
            return MagicMock()

    def read_from_catalog(self, database: str, table_name: str, predicate: str = None) -> DataFrame:
        """Lê dados do AWS Glue Data Catalog."""
        dynamic_frame = self.glue_context.create_dynamic_frame.from_catalog(
            database=database, table_name=table_name, push_down_predicate=predicate or ""
        )

        return dynamic_frame.toDF()

    def read_from_s3(self, path: str | list, format: str = "parquet", format_options: dict = None) -> DataFrame:
        """Lê dados diretamente do S3."""

        dynamic_frame = self.glue_context.create_dynamic_frame.from_options(
            connection_type="s3",
            connection_options={"paths": [path] if isinstance(path, str) else path},
            format=format,
            format_options=format_options or {}
        )
        return dynamic_frame.toDF()

    def write_to_s3(
            self,
            df: DataFrame,
            path: str,
            format: str = "parquet",
            partition_cols: list = None,
            compression: str = "snappy"
    ) -> None:
        """
        Escreve um DataFrame Spark no S3 usando o GlueContext para melhor integração com o catálogo.

        Args:
            df: DataFrame Spark
            path: Caminho S3 (ex: s3://bucket/path/)
            format: Formato de arquivo (padrão: parquet)
            partition_cols: Lista de colunas para particionamento
            compression: Tipo de compressão (padrão: snappy)
        """
        dynamic_frame = DynamicFrame.fromDF(df, self.glue_context, "dynamic_frame")

        # Configurar opções de formato com compressão
        format_options = {}
        if format == "parquet":
            format_options = {
                "compression": compression
            }

        self.glue_context.write_dynamic_frame.from_options(
            frame=dynamic_frame,
            connection_type="s3",
            connection_options={
                "path": path,
                "partitionKeys": partition_cols or []
            },
            format=format,
            format_options=format_options,
            transformation_ctx="write_to_s3"
        )

    def write_s3_and_update_catalog(
            self, df: DataFrame, database: str, table_name: str
    ) -> None:
        """Escreve dados no S3 e atualiza o Glue Data Catalog com nova partição."""

        dynamic_frames =  df
        if not isinstance(dynamic_frames, DynamicFrame):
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
            sink.setFormat("glueparquet", format_options={"compression": compression})

            # Configurar informações do catálogo
            sink.setCatalogInfo(
                catalogDatabase=database,
                catalogTableName=table_name
            )

            # Escrever dados
            sink.writeFrame(dynamic_frame)

        except Exception as e:
            logger.error(f'Erro ao salvar as informações: {e}')

    def _delete_infos_table(self, database: str, table_name: str, partition_data) -> None:

        location = self._get_location_table(database=database, table_name=table_name)
        partition_keys= self._get_partition_key(database=database, table_name=table_name)[-1][0]
        partition_path = location + partition_keys + f'={partition_data}/'

        self.glue_context.purge_s3_path(partition_path, {"retentionPeriod": 0})

    def _get_infos_table(self, database: str, table_name: str):
        """Obtém informações da tabela (schema, localizacao, chaves de particao)."""
        table_details = self._glue_client.get_table(
            DatabaseName=database, Name=table_name
        )
        return table_details['Table']

    def _get_partition_key(self, database: str, table_name: str) -> List[tuple]:
        """Retorna a chave de partição e tipo da partição [(coluna, tipo)]."""
        dict_value_metadata = self._get_infos_table(database=database, table_name=table_name)['PartitionKey']
        partition_keys_and_type = [(col['Name'], col['Type']) for col in dict_value_metadata]

        return partition_keys_and_type

    def _get_schema_table(self, database: str, table_name: str) -> List[tuple]:
        """Obtém o schema de um table [(nome_coluna, tipo_coluna)]."""
        dict_value_metadata = self._get_infos_table(database=database, table_name=table_name)['StorageDescriptor']['Columns']
        columns_keys_and_type = [(col['Name'], col['Type']) for col in dict_value_metadata]

        return columns_keys_and_type


    def _get_location_table(self, database: str, table_name: str):
        """Retorna o caminho físico dos arquivos (S3://bucket/path/)."""
        location = self._get_infos_table(database=database, table_name=table_name)['StorageDescriptor']['Location']
        return location
