"""Testes unitários para utils/journey_controller.py"""
import unittest
from unittest.mock import MagicMock, Mock, patch, call
from datetime import datetime, timedelta
import json

from utils.journey_controller import JourneyController, JourneyStatus


class TestJourneyController(unittest.TestCase):
    """Testes para JourneyController."""
    
    def setUp(self):
        """Setup para cada teste."""
        self.table_name = 'test_table'
        self.region_name = 'us-east-1'
    
    def test_init_with_dynamodb_client(self):
        """Testa inicialização com cliente DynamoDB fornecido."""
        mock_dynamodb = MagicMock()
        mock_table = MagicMock()
        mock_dynamodb.Table.return_value = mock_table
        mock_table.meta.client.describe_table.return_value = {}
        
        controller = JourneyController(
            table_name=self.table_name,
            region_name=self.region_name,
            dynamodb_client=mock_dynamodb
        )
        
        self.assertEqual(controller.table_name, self.table_name)
        self.assertEqual(controller.region_name, self.region_name)
        self.assertEqual(controller.dynamodb, mock_dynamodb)
    
    @patch('utils.journey_controller.boto3')
    def test_init_without_dynamodb_client(self, mock_boto3):
        """Testa inicialização sem cliente DynamoDB."""
        mock_resource = MagicMock()
        mock_table = MagicMock()
        mock_resource.Table.return_value = mock_table
        mock_table.meta.client.describe_table.return_value = {}
        mock_boto3.resource.return_value = mock_resource
        
        controller = JourneyController(
            table_name=self.table_name,
            region_name=self.region_name
        )
        
        self.assertEqual(controller.table_name, self.table_name)
        mock_boto3.resource.assert_called_once_with('dynamodb', region_name=self.region_name)
    
    @patch('utils.journey_controller.boto3', None)
    def test_init_without_boto3(self):
        """Testa inicialização sem boto3 disponível."""
        controller = JourneyController(
            table_name=self.table_name,
            region_name=self.region_name
        )
        
        self.assertIsNone(controller.dynamodb)
        self.assertIsNotNone(controller._in_memory_store)
    
    def test_ensure_table_exists_with_dynamodb(self):
        """Testa _ensure_table_exists com DynamoDB disponível."""
        mock_dynamodb = MagicMock()
        mock_table = MagicMock()
        mock_dynamodb.Table.return_value = mock_table
        mock_table.meta.client.describe_table.return_value = {}
        
        controller = JourneyController(
            table_name=self.table_name,
            dynamodb_client=mock_dynamodb
        )
        
        self.assertIsNotNone(controller.table)
        mock_table.meta.client.describe_table.assert_called_once_with(TableName=self.table_name)
    
    def test_ensure_table_exists_resource_not_found(self):
        """Testa _ensure_table_exists com ResourceNotFoundException."""
        from botocore.exceptions import ClientError
        
        mock_dynamodb = MagicMock()
        mock_table = MagicMock()
        mock_dynamodb.Table.return_value = mock_table
        
        error_response = {'Error': {'Code': 'ResourceNotFoundException'}}
        mock_table.meta.client.describe_table.side_effect = ClientError(error_response, 'DescribeTable')
        
        controller = JourneyController(
            table_name=self.table_name,
            dynamodb_client=mock_dynamodb
        )
        
        self.assertIsNone(controller.dynamodb)
        self.assertIsNotNone(controller._in_memory_store)
    
    def test_get_item_in_memory(self):
        """Testa _get_item em modo memória."""
        controller = JourneyController(
            table_name=self.table_name,
            dynamodb_client=None
        )
        
        journey_id = 'test_journey'
        journey_data = {'journey_id': journey_id, 'status': 'PENDING'}
        controller._in_memory_store[journey_id] = journey_data
        
        result = controller._get_item(journey_id)
        
        self.assertEqual(result, journey_data)
    
    def test_get_item_dynamodb(self):
        """Testa _get_item com DynamoDB."""
        mock_dynamodb = MagicMock()
        mock_table = MagicMock()
        mock_dynamodb.Table.return_value = mock_table
        mock_table.meta.client.describe_table.return_value = {}
        
        journey_id = 'test_journey'
        journey_data = {'journey_id': journey_id, 'status': 'PENDING'}
        mock_table.get_item.return_value = {'Item': journey_data}
        
        controller = JourneyController(
            table_name=self.table_name,
            dynamodb_client=mock_dynamodb
        )
        
        result = controller._get_item(journey_id)
        
        self.assertEqual(result, journey_data)
        mock_table.get_item.assert_called_once_with(Key={'journey_id': journey_id})
    
    def test_put_item_in_memory(self):
        """Testa _put_item em modo memória."""
        controller = JourneyController(
            table_name=self.table_name,
            dynamodb_client=None
        )
        
        journey_data = {'journey_id': 'test_journey', 'status': 'PENDING'}
        controller._put_item(journey_data)
        
        self.assertEqual(controller._in_memory_store['test_journey'], journey_data)
    
    def test_put_item_dynamodb(self):
        """Testa _put_item com DynamoDB."""
        mock_dynamodb = MagicMock()
        mock_table = MagicMock()
        mock_dynamodb.Table.return_value = mock_table
        mock_table.meta.client.describe_table.return_value = {}
        
        journey_data = {'journey_id': 'test_journey', 'status': 'PENDING'}
        
        controller = JourneyController(
            table_name=self.table_name,
            dynamodb_client=mock_dynamodb
        )
        
        controller._put_item(journey_data)
        
        mock_table.put_item.assert_called_once_with(Item=journey_data)
    
    def test_update_item_in_memory(self):
        """Testa _update_item em modo memória."""
        controller = JourneyController(
            table_name=self.table_name,
            dynamodb_client=None
        )
        
        journey_id = 'test_journey'
        controller._in_memory_store[journey_id] = {'journey_id': journey_id, 'retry_count': 0}
        
        update_expr = "SET #status = :status ADD retry_count :inc"
        expr_values = {':status': 'IN_PROGRESS', ':inc': 1}
        expr_names = {'#status': 'status'}
        
        controller._update_item(journey_id, update_expr, expr_values, expr_names)
        
        updated = controller._in_memory_store[journey_id]
        self.assertEqual(updated['status'], 'IN_PROGRESS')
        self.assertEqual(updated['retry_count'], 1)
    
    def test_start_journey_new(self):
        """Testa início de nova jornada."""
        controller = JourneyController(
            table_name=self.table_name,
            dynamodb_client=None
        )
        
        journey_id = controller.start_journey(
            journey_id=None,
            metadata={'test': 'data'},
            idempotency_key='test_key'
        )
        
        self.assertIsNotNone(journey_id)
        journey = controller._get_item(journey_id)
        self.assertIsNotNone(journey)
        self.assertEqual(journey['status'], JourneyStatus.PENDING.value)
        self.assertEqual(journey['idempotency_key'], 'test_key')
    
    def test_start_journey_existing(self):
        """Testa início de jornada existente (idempotência)."""
        controller = JourneyController(
            table_name=self.table_name,
            dynamodb_client=None
        )
        
        journey_id = controller.start_journey(
            idempotency_key='test_key',
            metadata={'test': 'data'}
        )
        
        # Tentar iniciar novamente com mesma idempotency_key
        journey_id2 = controller.start_journey(
            idempotency_key='test_key',
            metadata={'test': 'data2'}
        )
        
        self.assertEqual(journey_id, journey_id2)
    
    def test_start_journey_completed(self):
        """Testa início de jornada já completada."""
        controller = JourneyController(
            table_name=self.table_name,
            dynamodb_client=None
        )
        
        journey_id = controller.start_journey(idempotency_key='test_key')
        journey = controller._get_item(journey_id)
        journey['status'] = JourneyStatus.COMPLETED.value
        controller._put_item(journey)
        
        # Tentar iniciar novamente
        journey_id2 = controller.start_journey(idempotency_key='test_key')
        
        self.assertEqual(journey_id, journey_id2)
    
    def test_update_status(self):
        """Testa atualização de status."""
        controller = JourneyController(
            table_name=self.table_name,
            dynamodb_client=None
        )
        
        journey_id = controller.start_journey()
        controller.update_status(journey_id, JourneyStatus.IN_PROGRESS)
        
        journey = controller._get_item(journey_id)
        self.assertEqual(journey['status'], JourneyStatus.IN_PROGRESS.value)
    
    def test_update_status_with_error(self):
        """Testa atualização de status com erro."""
        controller = JourneyController(
            table_name=self.table_name,
            dynamodb_client=None
        )
        
        journey_id = controller.start_journey()
        controller.update_status(journey_id, JourneyStatus.FAILED, error='Test error')
        
        journey = controller._get_item(journey_id)
        self.assertEqual(journey['status'], JourneyStatus.FAILED.value)
        self.assertEqual(journey['error_message'], 'Test error')
    
    def test_add_step(self):
        """Testa adição de etapa."""
        controller = JourneyController(
            table_name=self.table_name,
            dynamodb_client=None
        )
        
        journey_id = controller.start_journey()
        controller.add_step(journey_id, 'test_step', {'data': 'test'})
        
        journey = controller._get_item(journey_id)
        self.assertEqual(len(journey['steps']), 1)
        self.assertEqual(journey['steps'][0]['name'], 'test_step')
    
    def test_get_journey(self):
        """Testa obtenção de jornada."""
        controller = JourneyController(
            table_name=self.table_name,
            dynamodb_client=None
        )
        
        journey_id = controller.start_journey(metadata={'test': 'data'})
        journey = controller.get_journey(journey_id)
        
        self.assertIsNotNone(journey)
        self.assertEqual(journey['journey_id'], journey_id)
    
    def test_execute_with_journey_success(self):
        """Testa execução bem-sucedida com jornada."""
        controller = JourneyController(
            table_name=self.table_name,
            dynamodb_client=None,
            max_retries=3
        )
        
        def test_func():
            return {'result': 'success'}
        
        result = controller.execute_with_journey(
            func=test_func,
            idempotency_key='test_key',
            metadata={'test': 'data'}
        )
        
        self.assertEqual(result['result'], 'success')
        journey = controller.get_journey(controller.start_journey(idempotency_key='test_key'))
        self.assertEqual(journey['status'], JourneyStatus.COMPLETED.value)
    
    def test_execute_with_journey_idempotency(self):
        """Testa idempotência em execute_with_journey."""
        controller = JourneyController(
            table_name=self.table_name,
            dynamodb_client=None
        )
        
        def test_func():
            return {'result': 'success'}
        
        # Primeira execução
        result1 = controller.execute_with_journey(
            func=test_func,
            idempotency_key='test_key'
        )
        
        # Segunda execução (deve retornar resultado armazenado)
        result2 = controller.execute_with_journey(
            func=test_func,
            idempotency_key='test_key'
        )
        
        self.assertEqual(result1, result2)
    
    def test_execute_with_journey_retry_success(self):
        """Testa retry bem-sucedido."""
        controller = JourneyController(
            table_name=self.table_name,
            dynamodb_client=None,
            max_retries=3,
            retry_delay=0.1
        )
        
        attempt = [0]
        def test_func():
            attempt[0] += 1
            if attempt[0] < 2:
                raise Exception("Test error")
            return {'result': 'success'}
        
        result = controller.execute_with_journey(
            func=test_func,
            idempotency_key='test_key'
        )
        
        self.assertEqual(result['result'], 'success')
        self.assertEqual(attempt[0], 2)
    
    def test_execute_with_journey_retry_failure(self):
        """Testa falha após todas as tentativas."""
        controller = JourneyController(
            table_name=self.table_name,
            dynamodb_client=None,
            max_retries=2,
            retry_delay=0.1
        )
        
        def test_func():
            raise Exception("Test error")
        
        with self.assertRaises(Exception) as context:
            controller.execute_with_journey(
                func=test_func,
                idempotency_key='test_key'
            )
        
        self.assertIn('falhou após', str(context.exception))
        journey = controller.get_journey(controller.start_journey(idempotency_key='test_key'))
        self.assertEqual(journey['status'], JourneyStatus.FAILED.value)
    
    def test_cleanup_old_journeys_in_memory(self):
        """Testa limpeza de jornadas antigas em memória."""
        controller = JourneyController(
            table_name=self.table_name,
            dynamodb_client=None
        )
        
        # Criar jornada antiga
        old_date = (datetime.utcnow() - timedelta(days=31)).isoformat()
        controller._in_memory_store['old_journey'] = {
            'journey_id': 'old_journey',
            'created_at': old_date
        }
        
        # Criar jornada recente
        journey_id = controller.start_journey(idempotency_key='new_journey')
        
        controller.cleanup_old_journeys(days_old=30)
        
        self.assertNotIn('old_journey', controller._in_memory_store)
        # Verificar que a jornada recente ainda existe (usando o journey_id retornado)
        self.assertIn(journey_id, controller._in_memory_store)


if __name__ == '__main__':
    unittest.main()
