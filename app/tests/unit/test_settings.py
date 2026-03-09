"""Testes unitários para utils/config/settings.py"""
import unittest
from utils.config.settings import AppConfig


class TestAppConfig(unittest.TestCase):
    """Testes para AppConfig."""
    
    def setUp(self):
        """Setup para cada teste."""
        self.config = AppConfig()
    
    def test_init_default_values(self):
        """Testa inicialização com valores padrão."""
        self.assertEqual(self.config.aws_region, 'sa-east-1')
        self.assertEqual(self.config.journey_table_name, 'tbl_jornada_processo')
        self.assertEqual(self.config.default_output_format, 'parquet')
        self.assertEqual(self.config.db_online, 'db_online')
        self.assertEqual(self.config.db_batch, 'db_batch')
        self.assertEqual(self.config.db_consolidada, self.config.db_batch)
    
    def test_tables_online(self):
        """Testa configuração de tabelas online."""
        self.assertIsNotNone(self.config.tbu2895_amor_parc_oper)
        self.assertIsNotNone(self.config.tbu2902_ctrl_iof_parc_amor)
        self.assertIsNotNone(self.config.tbu2966_ctrl_oper)
        self.assertIsNotNone(self.config.tbu2921_oper)
    
    def test_tables_batch(self):
        """Testa configuração de tabelas batch."""
        self.assertIsNotNone(self.config.tbu2_operacao_apropriada)
        self.assertIsNotNone(self.config.tbu2_evento_processado_operacao_apropriada)
        self.assertIsNotNone(self.config.tbu2_parcela_operacao_apropriada)
    
    def test_tables_consolidadas(self):
        """Testa configuração de tabelas consolidadas."""
        self.assertIsNotNone(self.config.tbu2_amortizacao_parcela_operacao_consolidada)
        self.assertIsNotNone(self.config.tbu2_controle_operacao_consolidada)
        self.assertIsNotNone(self.config.tbu2_parcela_operacao_consolidada)
    
    def test_key_cols_cruzamento(self):
        """Testa configuração de chaves de cruzamento."""
        self.assertIsNotNone(self.config.key_cols_cruzamento_oper)
        self.assertIsNotNone(self.config.key_cols_cruzamento_even)
        self.assertEqual(len(self.config.key_cols_cruzamento_oper), 2)
        self.assertEqual(len(self.config.key_cols_cruzamento_even), 2)
    
    def test_key_principal(self):
        """Testa configuração de chaves principais."""
        self.assertIsNotNone(self.config.key_principal_vers)
        self.assertIsNotNone(self.config.key_principal_even)
        self.assertIn('num_oper', self.config.key_principal_vers)
        self.assertIn('num_oper', self.config.key_principal_even)
    
    def test_key_roles_negocio(self):
        """Testa configuração de campos de decisão."""
        self.assertIsNotNone(self.config.key_roles_negocio)
        self.assertIn('dat_vlr_even_oper', self.config.key_roles_negocio)
        self.assertIn('num_prio_even_oper', self.config.key_roles_negocio)
        self.assertIn('dat_recm_even_oper', self.config.key_roles_negocio)
    
    def test_reforco_tabelas_operacao(self):
        """Testa configuração de reforço de tabelas."""
        self.assertIsNotNone(self.config.reforco_tabelas_operacao)
        self.assertIn('auxiliares', self.config.reforco_tabelas_operacao)
        self.assertIn('joins_auxiliares', self.config.reforco_tabelas_operacao)
        self.assertIn('chaves_principais', self.config.reforco_tabelas_operacao)
        self.assertIn('campos_decisao', self.config.reforco_tabelas_operacao)
        self.assertIn('col_select_aux', self.config.reforco_tabelas_operacao)
        self.assertIn('preferencia_empate', self.config.reforco_tabelas_operacao)
    
    def test_consolidacoes_tabelas(self):
        """Testa configuração de consolidações."""
        self.assertIsNotNone(self.config.consolidacoes_tabelas)
        self.assertIsInstance(self.config.consolidacoes_tabelas, dict)
        self.assertGreater(len(self.config.consolidacoes_tabelas), 0)
        
        # Verificar estrutura de uma consolidação
        for tabela, config_consolidacao in self.config.consolidacoes_tabelas.items():
            self.assertIn('principais', config_consolidacao)
            self.assertIn('chaves_principais', config_consolidacao)
            self.assertIn('campos_decisao', config_consolidacao)
    
    def test_consolidacoes_tabelas_structure(self):
        """Testa estrutura detalhada de consolidações."""
        for tabela, config_consolidacao in self.config.consolidacoes_tabelas.items():
            principais = config_consolidacao.get('principais', {})
            self.assertIsInstance(principais, dict)
            
            # Verificar que principais tem pelo menos uma origem
            self.assertGreater(len(principais), 0)
            
            # Verificar estrutura de cada origem
            for origem, origem_cfg in principais.items():
                self.assertIn('database', origem_cfg)
                self.assertIn('table', origem_cfg)


if __name__ == '__main__':
    unittest.main()
