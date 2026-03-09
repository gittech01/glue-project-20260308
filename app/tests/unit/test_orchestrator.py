"""Testes unitários para utils/core/orchestrator.py"""
import unittest
from unittest.mock import MagicMock, Mock, patch

from utils.core.orchestrator import BusinessRuleOrchestrator, ExecutionResult
from utils.journey_controller import JourneyController, JourneyStatus
from utils.core.base_processor import BaseBusinessProcessor


class TestBusinessRuleOrchestrator(unittest.TestCase):
    """Testes para BusinessRuleOrchestrator."""
    
    def setUp(self):
        """Setup para cada teste."""
        self.mock_journey_controller = MagicMock(spec=JourneyController)
        self.orchestrator = BusinessRuleOrchestrator(
            journey_controller=self.mock_journey_controller,
            continue_on_error=True,
            max_concurrent_failures=3
        )
        
        self.mock_processor = MagicMock(spec=BaseBusinessProcessor)
        self.mock_processor.get_processor_name.return_value = 'TestProcessor'
        self.mock_processor.process.return_value = {'status': 'success', 'record_count': 10}
    
    def test_init(self):
        """Testa inicialização do orquestrador."""
        self.assertEqual(self.orchestrator.journey_controller, self.mock_journey_controller)
        self.assertTrue(self.orchestrator.continue_on_error)
        self.assertEqual(self.orchestrator.max_concurrent_failures, 3)
        self.assertEqual(self.orchestrator.consecutive_failures, 0)
    
    def test_execute_rule_success(self):
        """Testa execução bem-sucedida de uma regra."""
        self.mock_journey_controller.execute_with_journey.return_value = {
            'status': 'success',
            'record_count': 10
        }
        
        result = self.orchestrator.execute_rule(
            processor=self.mock_processor,
            idempotency_key='test_key',
            metadata={'test': 'data'},
            database='test_db'
        )
        
        self.assertEqual(result['status'], 'success')
        self.assertEqual(result['execution_status'], ExecutionResult.SUCCESS.value)
        self.assertEqual(self.orchestrator.consecutive_failures, 0)
        self.mock_journey_controller.execute_with_journey.assert_called_once()
    
    def test_execute_rule_failure_with_continue_on_error(self):
        """Testa falha de execução com continue_on_error=True."""
        self.mock_journey_controller.execute_with_journey.side_effect = Exception("Test error")
        
        result = self.orchestrator.execute_rule(
            processor=self.mock_processor,
            idempotency_key='test_key'
        )
        
        self.assertEqual(result['status'], 'failed')
        self.assertEqual(result['execution_status'], ExecutionResult.FAILED.value)
        self.assertEqual(self.orchestrator.consecutive_failures, 1)
        self.assertIn('error', result)
    
    def test_execute_rule_failure_without_continue_on_error(self):
        """Testa falha de execução com continue_on_error=False."""
        self.orchestrator.continue_on_error = False
        self.mock_journey_controller.execute_with_journey.side_effect = Exception("Test error")
        
        with self.assertRaises(Exception):
            self.orchestrator.execute_rule(
                processor=self.mock_processor,
                idempotency_key='test_key'
            )
    
    def test_execute_rule_max_concurrent_failures(self):
        """Testa interrupção após max_concurrent_failures."""
        self.orchestrator.max_concurrent_failures = 2
        self.mock_journey_controller.execute_with_journey.side_effect = Exception("Test error")
        
        # Primeira falha
        result1 = self.orchestrator.execute_rule(
            processor=self.mock_processor,
            idempotency_key='test_key1'
        )
        self.assertEqual(result1['status'], 'failed')
        self.assertEqual(self.orchestrator.consecutive_failures, 1)
        
        # Segunda falha - deve interromper
        with self.assertRaises(Exception):
            self.orchestrator.execute_rule(
                processor=self.mock_processor,
                idempotency_key='test_key2'
            )
    
    def test_execute_multiple_rules_success(self):
        """Testa execução de múltiplas regras com sucesso."""
        self.mock_journey_controller.execute_with_journey.return_value = {
            'status': 'success'
        }
        
        rules = [
            {
                'processor': self.mock_processor,
                'idempotency_key': 'key1',
                'metadata': {'test': 'data1'}
            },
            {
                'processor': self.mock_processor,
                'idempotency_key': 'key2',
                'metadata': {'test': 'data2'}
            }
        ]
        
        result = self.orchestrator.execute_multiple_rules(rules)
        
        self.assertEqual(result['total'], 2)
        self.assertEqual(result['successful'], 2)
        self.assertEqual(result['failed'], 0)
        self.assertEqual(result['skipped'], 0)
    
    def test_execute_multiple_rules_partial_failure(self):
        """Testa execução de múltiplas regras com falha parcial."""
        def side_effect(*args, **kwargs):
            if kwargs.get('idempotency_key') == 'key1':
                return {'status': 'success'}
            else:
                raise Exception("Test error")
        
        self.mock_journey_controller.execute_with_journey.side_effect = side_effect
        
        rules = [
            {
                'processor': self.mock_processor,
                'idempotency_key': 'key1'
            },
            {
                'processor': self.mock_processor,
                'idempotency_key': 'key2'
            }
        ]
        
        result = self.orchestrator.execute_multiple_rules(rules)
        
        self.assertEqual(result['total'], 2)
        self.assertEqual(result['successful'], 1)
        self.assertEqual(result['failed'], 1)
    
    def test_execute_multiple_rules_invalid_config(self):
        """Testa execução com configuração inválida."""
        rules = [
            {
                'processor': None,  # Processador ausente
                'idempotency_key': 'key1'
            },
            {
                'processor': self.mock_processor,
                # idempotency_key ausente
            }
        ]
        
        result = self.orchestrator.execute_multiple_rules(rules)
        
        self.assertEqual(result['total'], 2)
        self.assertEqual(result['successful'], 0)
    
    def test_reset_failure_counter(self):
        """Testa reset do contador de falhas."""
        self.orchestrator.consecutive_failures = 5
        self.orchestrator.reset_failure_counter()
        
        self.assertEqual(self.orchestrator.consecutive_failures, 0)


if __name__ == '__main__':
    unittest.main()
