"""Testes unitários para utils/core/base_processor.py"""
import unittest
from unittest.mock import MagicMock, Mock, patch
from pyspark.sql import DataFrame

from utils.core.base_processor import BaseBusinessProcessor
from utils.handlers.glue_handler import GlueDataHandler
from utils.journey_controller import JourneyController
from utils.config.settings import AppConfig


class ConcreteProcessor(BaseBusinessProcessor):
    """Implementação concreta para testes."""
    
    def _read_data(self, **kwargs) -> DataFrame:
        """Implementação de teste."""
        mock_df = MagicMock(spec=DataFrame)
        mock_df.count.return_value = 10
        return mock_df
    
    def _transform_data(self, df: DataFrame, **kwargs) -> dict:
        """Implementação de teste."""
        return {'transformed': True, 'count': 10}


class TestBaseBusinessProcessor(unittest.TestCase):
    """Testes para BaseBusinessProcessor."""
    
    def setUp(self):
        """Setup para cada teste."""
        self.mock_glue_handler = MagicMock(spec=GlueDataHandler)
        self.mock_journey_controller = MagicMock(spec=JourneyController)
        self.mock_config = MagicMock(spec=AppConfig)
        self.mock_config.default_output_format = 'parquet'
        
        self.processor = ConcreteProcessor(
            glue_handler=self.mock_glue_handler,
            journey_controller=self.mock_journey_controller,
            config=self.mock_config
        )
    
    def test_init(self):
        """Testa inicialização do processador."""
        self.assertEqual(self.processor.glue_handler, self.mock_glue_handler)
        self.assertEqual(self.processor.journey_controller, self.mock_journey_controller)
        self.assertEqual(self.processor.config, self.mock_config)
    
    def test_process_success(self):
        """Testa processamento bem-sucedido."""
        result = self.processor.process(database='test_db', tabela_consolidada='test_table')
        
        self.assertEqual(result['status'], 'success')
        self.assertEqual(result['record_count'], 10)
        self.assertIn('transformed_data', result)
        self.assertEqual(result['processor_type'], 'ConcreteProcessor')
    
    def test_process_with_write_output(self):
        """Testa processamento com escrita de output."""
        # Mock _should_write_output para retornar True
        self.processor._should_write_output = Mock(return_value=True)
        
        result = self.processor.process(
            database='test_db',
            tabela_consolidada='test_table',
            output_path='s3://bucket/path'
        )
        
        self.assertEqual(result['status'], 'success')
        self.mock_glue_handler.write_to_s3.assert_called_once()
    
    def test_process_without_write_output(self):
        """Testa processamento sem escrita de output."""
        # Mock _should_write_output para retornar False
        self.processor._should_write_output = Mock(return_value=False)
        
        result = self.processor.process(database='test_db', tabela_consolidada='test_table')
        
        self.assertEqual(result['status'], 'success')
        self.mock_glue_handler.write_to_s3.assert_not_called()
    
    def test_process_exception(self):
        """Testa tratamento de exceção no processamento."""
        # Fazer _read_data lançar exceção
        self.processor._read_data = Mock(side_effect=Exception("Test error"))
        
        with self.assertRaises(Exception):
            self.processor.process(database='test_db', tabela_consolidada='test_table')
    
    def test_get_processor_name(self):
        """Testa obtenção do nome do processador."""
        name = self.processor.get_processor_name()
        self.assertEqual(name, 'ConcreteProcessor')
    
    def test_should_write_output_default(self):
        """Testa _should_write_output padrão."""
        result = self.processor._should_write_output()
        self.assertTrue(result)
    
    def test_write_output_default(self):
        """Testa _write_output padrão."""
        mock_df = MagicMock(spec=DataFrame)
        transformed_data = {'data': 'test'}
        
        self.processor._write_output(
            df=mock_df,
            transformed_data=transformed_data,
            output_path='s3://bucket/path'
        )
        
        self.mock_glue_handler.write_to_s3.assert_called_once_with(
            df=mock_df,
            path='s3://bucket/path',
            format='parquet'
        )


if __name__ == '__main__':
    unittest.main()
