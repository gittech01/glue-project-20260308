"""Testes unitários para utils/handlers/glue_handler.py"""
import unittest
from unittest.mock import MagicMock, Mock, patch, call
from datetime import datetime, timedelta

from utils.handlers.glue_handler import GlueDataHandler, _get_glue_client


class TestGlueDataHandler(unittest.TestCase):
    """Testes para GlueDataHandler."""
    
    def setUp(self):
        """Setup para cada teste."""
        self.mock_glue_context = MagicMock()
        self.mock_spark_session = MagicMock()
        self.mock_glue_context.spark_session = self.mock_spark_session
        
        self.handler = GlueDataHandler(self.mock_glue_context)
    
    def test_init(self):
        """Testa inicialização do handler."""
        self.assertEqual(self.handler.glue_context, self.mock_glue_context)
        self.assertEqual(self.handler.spark, self.mock_spark_session)
    
    def test_read_from_catalog(self):
        """Testa leitura do catálogo."""
        mock_dynamic_frame = MagicMock()
        mock_df = MagicMock()
        mock_dynamic_frame.toDF.return_value = mock_df
        self.mock_glue_context.create_dynamic_frame.from_catalog.return_value = mock_dynamic_frame
        
        result = self.handler.read_from_catalog(
            database='test_db',
            table_name='test_table',
            filter='anomesdia = "20240101"'
        )
        
        self.assertEqual(result, mock_df)
        self.mock_glue_context.create_dynamic_frame.from_catalog.assert_called_once_with(
            database='test_db',
            table_name='test_table',
            push_down_predicate='anomesdia = "20240101"'
        )
    
    def test_read_from_catalog_no_filter(self):
        """Testa leitura do catálogo sem filtro."""
        mock_dynamic_frame = MagicMock()
        mock_df = MagicMock()
        mock_dynamic_frame.toDF.return_value = mock_df
        self.mock_glue_context.create_dynamic_frame.from_catalog.return_value = mock_dynamic_frame
        
        result = self.handler.read_from_catalog(
            database='test_db',
            table_name='test_table'
        )
        
        self.assertEqual(result, mock_df)
        self.mock_glue_context.create_dynamic_frame.from_catalog.assert_called_once_with(
            database='test_db',
            table_name='test_table',
            push_down_predicate=''
        )
    
    def test_read_from_s3_string_path(self):
        """Testa leitura do S3 com caminho string."""
        mock_dynamic_frame = MagicMock()
        mock_df = MagicMock()
        mock_dynamic_frame.toDF.return_value = mock_df
        self.mock_glue_context.create_dynamic_frame.from_options.return_value = mock_dynamic_frame
        
        result = self.handler.read_from_s3(
            path='s3://bucket/path',
            format='parquet'
        )
        
        self.assertEqual(result, mock_df)
        self.mock_glue_context.create_dynamic_frame.from_options.assert_called_once_with(
            connection_type='s3',
            connection_options={'paths': ['s3://bucket/path']},
            format='parquet',
            format_options={}
        )
    
    def test_read_from_s3_list_path(self):
        """Testa leitura do S3 com caminho lista."""
        mock_dynamic_frame = MagicMock()
        mock_df = MagicMock()
        mock_dynamic_frame.toDF.return_value = mock_df
        self.mock_glue_context.create_dynamic_frame.from_options.return_value = mock_dynamic_frame
        
        result = self.handler.read_from_s3(
            path=['s3://bucket/path1', 's3://bucket/path2'],
            format='parquet'
        )
        
        self.assertEqual(result, mock_df)
        self.mock_glue_context.create_dynamic_frame.from_options.assert_called_once_with(
            connection_type='s3',
            connection_options={'paths': ['s3://bucket/path1', 's3://bucket/path2']},
            format='parquet',
            format_options={}
        )
    
    def test_write_to_s3(self):
        """Testa escrita no S3."""
        mock_df = MagicMock()
        mock_dynamic_frame = MagicMock()
        
        with patch('utils.handlers.glue_handler.DynamicFrame') as mock_dynamic_frame_class:
            mock_dynamic_frame_class.fromDF.return_value = mock_dynamic_frame
            
            self.handler.write_to_s3(
                df=mock_df,
                path='s3://bucket/path',
                format='parquet',
                partition_cols=['anomesdia'],
                compression='snappy'
            )
            
            mock_dynamic_frame_class.fromDF.assert_called_once_with(
                mock_df, self.mock_glue_context, 'dynamic_frame'
            )
            self.mock_glue_context.write_dynamic_frame.from_options.assert_called_once()
    
    def test_write_to_catalog_success(self):
        """Testa escrita no catálogo com sucesso."""
        mock_df = MagicMock()
        mock_dynamic_frame = MagicMock()
        mock_sink = MagicMock()
        
        mock_glue_client = MagicMock()
        mock_glue_client.get_table.return_value = {
            'Table': {
                'StorageDescriptor': {
                    'Location': 's3://bucket/path'
                },
                'PartitionKeys': [{'Name': 'anomesdia'}]
            }
        }
        
        with patch('utils.handlers.glue_handler.DynamicFrame') as mock_dynamic_frame_class, \
             patch('boto3.client', return_value=mock_glue_client):
            
            mock_dynamic_frame_class.fromDF.return_value = mock_dynamic_frame
            self.mock_glue_context.getSink.return_value = mock_sink
            
            self.handler.write_to_catalog(
                df=mock_df,
                database='test_db',
                table_name='test_table',
                compression='snappy'
            )
            
            mock_glue_client.get_table.assert_called_once_with(
                DatabaseName='test_db',
                Name='test_table'
            )
            self.mock_glue_context.getSink.assert_called_once()
            mock_sink.setFormat.assert_called_once()
            mock_sink.setCatalogInfo.assert_called_once()
            mock_sink.writeFrame.assert_called_once_with(mock_dynamic_frame)
    
    def test_write_to_catalog_fallback(self):
        """Testa fallback em write_to_catalog."""
        mock_df = MagicMock()
        mock_dynamic_frame = MagicMock()
        
        mock_glue_client = MagicMock()
        mock_glue_client.get_table.side_effect = Exception("Test error")
        
        with patch('utils.handlers.glue_handler.DynamicFrame') as mock_dynamic_frame_class, \
             patch('boto3.client', return_value=mock_glue_client):
            
            mock_dynamic_frame_class.fromDF.return_value = mock_dynamic_frame
            
            self.handler.write_to_catalog(
                df=mock_df,
                database='test_db',
                table_name='test_table'
            )
            
            self.mock_glue_context.write_dynamic_frame.from_catalog.assert_called_once_with(
                frame=mock_dynamic_frame,
                database='test_db',
                table_name='test_table',
                transformation_ctx='write_to_catalog'
            )
    
    def test_get_last_partition_success(self):
        """Testa obtenção da última partição com sucesso."""
        mock_glue_client = MagicMock()
        mock_glue_client.get_partitions.return_value = {
            'Partitions': [
                {'Values': ['20240115']},
                {'Values': ['20240116']},
                {'Values': ['20240114']}
            ]
        }
        
        with patch('utils.handlers.glue_handler._get_glue_client', return_value=mock_glue_client):
            result = self.handler.get_last_partition(
                database='test_db',
                table_name='test_table',
                partition_key='anomesdia'
            )
        
        self.assertEqual(result, '20240116')
        mock_glue_client.get_partitions.assert_called_once()
    
    def test_get_last_partition_no_partitions(self):
        """Testa obtenção da última partição quando não há partições."""
        mock_glue_client = MagicMock()
        mock_glue_client.get_partitions.return_value = {'Partitions': []}
        
        with patch('utils.handlers.glue_handler._get_glue_client', return_value=mock_glue_client):
            result = self.handler.get_last_partition(
                database='test_db',
                table_name='test_table',
                partition_key='anomesdia'
            )
        
        self.assertIsNone(result)
    


# class TestGetGlueClient(unittest.TestCase):
#     """Testes para _get_glue_client."""
    
    @patch('utils.handlers.glue_handler.boto3')
    def test_get_glue_client_with_region(self, mock_boto3):
        """Testa obtenção de cliente Glue com região."""
        mock_client = MagicMock()
        mock_boto3.client.return_value = mock_client
        
        result = _get_glue_client(region_name='us-east-1')
        
        self.assertEqual(result, mock_client)
        mock_boto3.client.assert_called_once_with('glue', region_name='us-east-1')
    
    @patch('utils.handlers.glue_handler.boto3')
    def test_get_glue_client_without_region(self, mock_boto3):
        """Testa obtenção de cliente Glue sem região."""
        mock_client = MagicMock()
        mock_boto3.client.return_value = mock_client
        
        result = _get_glue_client()
        
        self.assertEqual(result, mock_client)
        mock_boto3.client.assert_called_once_with('glue', region_name='sa-east-1')
    
    @patch('utils.handlers.glue_handler.boto3')
    def test_get_glue_client_exception(self, mock_boto3):
        """Testa fallback em caso de exceção."""
        mock_boto3.client.side_effect = Exception("Test error")
        
        result = _get_glue_client()
        
        # Deve retornar um MagicMock em caso de erro
        self.assertIsNotNone(result)


if __name__ == '__main__':
    unittest.main()
