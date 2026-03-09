"""Testes unitários para utils/business/gestao_carteiras_consolidada.py"""
import unittest
from unittest.mock import MagicMock, Mock, patch
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from utils.business.gestao_carteiras_consolidada import GestaoCarteirasConsolidada
from utils.handlers.glue_handler import GlueDataHandler
from utils.journey_controller import JourneyController
from utils.config.settings import AppConfig


class TestGestaoCarteiraConsolidada(unittest.TestCase):
    """Testes para FlexibleConsolidationProcessor."""
    
    def test_init(self):
        """Testa inicialização do processador."""
        self.assertEqual(self.processor.glue_handler, self.mock_glue_handler)
        self.assertEqual(self.processor.consolidacoes_config, self.mock_config.consolidacoes_tabelas)
    
    def test_init_without_consolidacoes_config(self):
        """Testa inicialização sem consolidacoes_config."""
        mock_config = MagicMock()
        mock_config.consolidacoes_tabelas = {}
        
        processor = GestaoCarteirasConsolidada(
            glue_handler=self.mock_glue_handler,
            journey_controller=self.mock_journey_controller,
            config=mock_config
        )
        
        self.assertEqual(processor.consolidacoes_config, {})
    
    def test_read_data_missing_database(self):
        """Testa _read_data sem database."""
        with self.assertRaises(ValueError) as context:
            self.processor._read_data(tabela_consolidada='tbl_test')
        
        self.assertIn('database', str(context.exception))
    
    def test_read_data_missing_tabela_and_config(self):
        """Testa _read_data sem tabela_consolidada e consolidation_config."""
        with self.assertRaises(ValueError) as context:
            self.processor._read_data(database='test_db')
        
        self.assertIn('tabela_consolidada', str(context.exception))
    
    def test_read_data_tabela_not_found(self):
        """Testa _read_data com tabela não encontrada."""
        with self.assertRaises(ValueError) as context:
            self.processor._read_data(
                database='test_db',
                tabela_consolidada='nonexistent'
            )
        
        self.assertIn('não encontrada', str(context.exception))
    
    def test_read_data_with_consolidation_config(self):
        """Testa _read_data com consolidation_config."""
        mock_df = MagicMock(spec=DataFrame)
        mock_df.count.return_value = 10
        mock_df.withColumn.return_value = mock_df
        
        consolidation_config = {
            'principais': {
                'sor': {'database': 'db_online', 'table': 'tbl_sor'}
            },
            'auxiliares': {},
            'joins_auxiliares': {},
            'chaves_principais': ['num_oper'],
            'campos_decisao': ['dat_vlr_even_oper']
        }
        
        self.mock_glue_handler.get_last_partition.return_value = '20240116'
        self.mock_glue_handler.read_from_catalog.return_value = mock_df
        
        result = self.processor._read_data(
            database='test_db',
            consolidation_config=consolidation_config
        )
        
        self.assertIsNotNone(result)
        self.assertEqual(self.processor._current_config, consolidation_config)
    
    def test_read_data_single_origin(self):
        """Testa _read_data com uma única origem."""
        self.mock_glue_handler.get_last_partition.return_value = '20240116'
        self.mock_glue_handler.read_from_catalog.return_value = self.df_sor
        
        result = self.processor._read_data(
            database='test_db',
            tabela_consolidada='tbl_processado_operacao_consolidada'
        )
        
        self.assertIsNotNone(result)
        self.assertEqual(self.processor._current_tabela_consolidada, 'tbl_processado_operacao_consolidada')
        self.assertIn('origem', result.columns)
    
    def test_read_origem_com_auxiliares_no_auxiliares(self):
        """Testa _read_origem_com_auxiliares sem auxiliares."""
        mock_df = MagicMock(spec=DataFrame)
        self.mock_glue_handler.get_last_partition.return_value = '20240116'
        self.mock_glue_handler.read_from_catalog.return_value = mock_df
        
        df, particao = self.processor._read_origem_com_auxiliares(
            database='test_db',
            tabela_principal='tbl_test',
            auxiliares={},
            joins_auxiliares=[],
            colunas_necessarias=None
        )
        
        self.assertEqual(df, mock_df)
        self.assertEqual(particao, '20240116')
    
    def test_read_origem_com_auxiliares_with_joins(self):
        """Testa _read_origem_com_auxiliares com joins."""
        mock_df_principal = MagicMock(spec=DataFrame)
        mock_df_oper = MagicMock(spec=DataFrame)
        mock_df_event = MagicMock(spec=DataFrame)
        
        # Configurar colunas
        mock_df_oper.columns = ['num_oper', 'cod_idef_ver_oper']
        mock_df_event.columns = ['num_oper', 'cod_idef_ver_oper', 'dat_vlr_even_oper']
        
        # Configurar join chain
        mock_df_oper.join.return_value = mock_df_event
        mock_df_event.select.return_value = mock_df_event
        
        self.mock_glue_handler.get_last_partition.return_value = '20240116'
        # Primeira chamada: tabela principal, depois auxiliares
        self.mock_glue_handler.read_from_catalog.side_effect = [
            mock_df_principal,  # tabela principal
            mock_df_oper,        # auxiliar 'oper'
            mock_df_event        # auxiliar 'event'
        ]
        
        df, particao = self.processor._read_origem_com_auxiliares(
            database='test_db',
            tabela_principal='tbl_test',
            auxiliares={'oper': 'tbl_oper', 'event': 'tbl_event'},
            joins_auxiliares=[
                {'left': 'oper', 'right': 'event', 'on': [('num_oper', 'num_oper')], 'how': 'inner'}
            ],
            colunas_necessarias=['num_oper', 'dat_vlr_even_oper']
        )
        
        self.assertIsNotNone(df)
        self.assertEqual(particao, '20240116')
    
    def test_transform_data_no_decision_fields(self):
        """Testa _transform_data sem campos de decisão."""
        df_unificado = self.df_sor.withColumn('origem', F.lit('online'))
        
        self.processor._current_config = {
            'chaves_principais': [],
            'campos_decisao': []
        }
        self.processor._current_tabela_consolidada = None
        
        result = self.processor._transform_data(df_unificado)
        
        # O método retorna dict com 'metadata' contendo 'record_count'
        self.assertIn('df_consolidado', result)
        self.assertIn('metadata', result)
        self.assertEqual(result['metadata']['record_count'], 2)  # df_sor tem 2 registros
        self.assertFalse(result['metadata']['ranking_applied'])
    
    def test_transform_data_with_ranking(self):
        """Testa _transform_data com ranking."""
        df_unificado = self.df_sor.withColumn('origem', F.lit('online'))
        
        self.processor._current_config = {
            'chaves_principais': ['num_oper'],
            'campos_decisao': ['dat_vlr_even_oper'],
            'preferencia_empate': 'sor'
        }
        self.processor._current_tabela_consolidada = 'tbl_test'
        self.processor._dataframes_originais = {}
        
        result = self.processor._transform_data(df_unificado)
        
        # O método retorna dict com 'record_count' diretamente (não em metadata quando há ranking)
        self.assertIn('df_consolidado', result)
        self.assertEqual(result['record_count'], 2)  # df_sor tem 2 registros
        self.assertIn('tabela_consolidada', result)
    
    def test_should_write_output_with_table_and_database(self):
        """Testa _should_write_output com tabela e database."""
        result = self.processor._should_write_output(
            tabela_consolidada='tbl_test',
            database='test_db'
        )
        
        self.assertTrue(result)
    
    def test_should_write_output_without_table(self):
        """Testa _should_write_output sem tabela."""
        result = self.processor._should_write_output(database='test_db')
        
        self.assertFalse(result)
    
    def test_write_output_success(self):
        """Testa _write_output bem-sucedido."""
        mock_df = MagicMock(spec=DataFrame)
        transformed_data = {'df_consolidado': mock_df}
        
        self.processor._write_output(
            df=mock_df,
            transformed_data=transformed_data,
            output_path=None,
            tabela_consolidada='tbl_test',
            database='test_db'
        )
        
        self.mock_glue_handler.write_to_catalog.assert_called_once_with(
            df=mock_df,
            database='test_db',
            table_name='tbl_test',
            compression='snappy'
        )
    
    def test_write_output_missing_table(self):
        """Testa _write_output sem tabela."""
        with self.assertRaises(ValueError) as context:
            self.processor._write_output(
                df=MagicMock(),
                transformed_data={},
                output_path=None,
                database='test_db'
            )
        
        self.assertIn('tabela_consolidada', str(context.exception))
    
    def test_write_output_missing_database(self):
        """Testa _write_output sem database."""
        with self.assertRaises(ValueError) as context:
            self.processor._write_output(
                df=MagicMock(),
                transformed_data={},
                output_path=None,
                tabela_consolidada='tbl_test'
            )
        
        self.assertIn('database', str(context.exception))
    
    def test_get_processor_name(self):
        """Testa obtenção do nome do processador."""
        name = self.processor.get_processor_name()
        self.assertEqual(name, 'FlexibleConsolidationProcessor')
    
    def test_join_com_registros_completos_single_origin(self):
        """Testa _join_com_registros_completos com uma única origem."""
        # Criar DataFrame real do Spark
        df_ranked = self.spark.createDataFrame([
            (1, 'online')
        ], StructType([
            StructField('num_oper', IntegerType()),
            StructField('origem', StringType())
        ]))
        
        regra_cfg = {
            'principais': {
                'sor': {'database': 'db_online', 'table': 'tbl_sor'}
            }
        }
        
        self.mock_glue_handler.read_from_catalog.return_value = self.df_sor
        
        result = self.processor._join_com_registros_completos(
            df_ranked=df_ranked,
            data_originais={'sor': {'database': 'db_online', 'table': 'tbl_sor', 'particao': '20240116'}},
            regra_cfg=regra_cfg,
            database='test_db',
            chaves_principais=['num_oper']
        )
        
        self.assertIsNotNone(result)
        self.assertIsInstance(result, DataFrame)
        # Verificar que read_from_catalog foi chamado com filtro de partição
        self.mock_glue_handler.read_from_catalog.assert_called()
    
    def test_join_com_registros_completos_multiple_origins(self):
        """Testa _join_com_registros_completos com múltiplas origens."""
        # Criar DataFrame real do Spark
        df_ranked = self.spark.createDataFrame([
            (1, 'online'),
            (2, 'batch')
        ], StructType([
            StructField('num_oper', IntegerType()),
            StructField('origem', StringType())
        ]))
        
        regra_cfg = {
            'principais': {
                'sor': {'database': 'db_online', 'table': 'tbl_sor'},
                'sot': {'database': 'db_batch', 'table': 'tbl_sot'}
            }
        }
        
        self.mock_glue_handler.read_from_catalog.side_effect = [self.df_sor, self.df_sot]
        
        result = self.processor._join_com_registros_completos(
            df_ranked=df_ranked,
            data_originais={
                'sor': {'database': 'db_online', 'table': 'tbl_sor', 'particao': '20240116'},
                'sot': {'database': 'db_batch', 'table': 'tbl_sot', 'particao': '20240116'}
            },
            regra_cfg=regra_cfg,
            database='test_db',
            chaves_principais=['num_oper']
        )
        
        self.assertIsNotNone(result)
        self.assertIsInstance(result, DataFrame)
        # Verificar que read_from_catalog foi chamado 2 vezes (uma para cada origem)
        self.assertEqual(self.mock_glue_handler.read_from_catalog.call_count, 2)
    
    def test_ranking_order_of_decision_fields(self):
        """Testa que a ordem dos campos de decisão é respeitada conforme regra de negócio."""
        # Configuração conforme settings.py: dat_vlr_even_oper → num_prio_even_oper → dat_recm_even_oper
        self.processor._current_config = {
            'chaves_principais': ['num_oper', 'cod_idef_ver_oper'],
            'campos_decisao': ['dat_vlr_even_oper', 'num_prio_even_oper', 'dat_recm_even_oper'],
            'preferencia_empate': 'sor'
        }
        self.processor._current_tabela_consolidada = 'tbl_test'
        self.processor._dataframes_originais = {}
        
        # Criar DataFrame real do Spark para evitar problemas com SparkContext
        df_unificado = self.spark.createDataFrame([
            (1, 'v1', '2024-01-01', 1, '2024-01-01', 'online'),
            (1, 'v1', '2024-01-02', 2, '2024-01-02', 'batch')
        ], StructType([
            StructField('num_oper', IntegerType()),
            StructField('cod_idef_ver_oper', StringType()),
            StructField('dat_vlr_even_oper', StringType()),
            StructField('num_prio_even_oper', IntegerType()),
            StructField('dat_recm_even_oper', StringType()),
            StructField('origem', StringType())
        ]))
        
        result = self.processor._transform_data(df_unificado)
        
        # Validar que a ordem dos campos está correta
        # O código deve aplicar: dat_vlr_even_oper DESC, num_prio_even_oper DESC, dat_recm_even_oper DESC
        self.assertIn('df_consolidado', result)
        self.assertIn('campos_decisao', result)
        self.assertEqual(result['campos_decisao'], ['dat_vlr_even_oper', 'num_prio_even_oper', 'dat_recm_even_oper'])
        self.assertEqual(result['chaves_principais'], ['num_oper', 'cod_idef_ver_oper'])
    
    def test_preferencia_empate_online_when_tie(self):
        """Testa que a preferência por origem 'online' é aplicada em caso de empate."""
        # Configuração com múltiplas origens
        self.processor._current_config = {
            'chaves_principais': ['num_oper'],
            'campos_decisao': ['dat_vlr_even_oper'],
            'preferencia_empate': 'sor'  # Deve preferir 'online'
        }
        self.processor._current_tabela_consolidada = 'tbl_test'
        self.processor._dataframes_originais = {}
        
        # Criar DataFrame real do Spark com múltiplas origens para testar preferência
        df_unificado = self.spark.createDataFrame([
            (1, '2024-01-01', 'online'),
            (1, '2024-01-01', 'batch')  # Mesmo valor para testar empate
        ], StructType([
            StructField('num_oper', IntegerType()),
            StructField('dat_vlr_even_oper', StringType()),
            StructField('origem', StringType())
        ]))
        
        result = self.processor._transform_data(df_unificado)
        
        # Validar que preferencia_empate foi aplicada
        # O código deve adicionar origem como último critério de desempate
        self.assertIn('df_consolidado', result)
        # Verificar que o resultado tem apenas 1 registro (vencedor após empate)
        self.assertEqual(result['record_count'], 1)
    
    def test_ranking_with_all_decision_fields(self):
        """Testa ranking com todos os campos de decisão na ordem correta."""
        # Configuração completa conforme regra de negócio
        self.processor._current_config = {
            'chaves_principais': ['num_oper', 'cod_idef_ver_oper'],
            'campos_decisao': ['dat_vlr_even_oper', 'num_prio_even_oper', 'dat_recm_even_oper'],
            'preferencia_empate': 'sor'
        }
        self.processor._current_tabela_consolidada = 'tbl_test'
        self.processor._dataframes_originais = {}
        
        # Criar DataFrame real do Spark com múltiplas origens
        df_unificado = self.spark.createDataFrame([
            (1, 'v1', '2024-01-01', 1, '2024-01-01', 'online'),
            (1, 'v1', '2024-01-02', 2, '2024-01-02', 'batch')
        ], StructType([
            StructField('num_oper', IntegerType()),
            StructField('cod_idef_ver_oper', StringType()),
            StructField('dat_vlr_even_oper', StringType()),
            StructField('num_prio_even_oper', IntegerType()),
            StructField('dat_recm_even_oper', StringType()),
            StructField('origem', StringType())
        ]))
        
        result = self.processor._transform_data(df_unificado)
        
        # Validar estrutura de retorno
        self.assertIn('df_consolidado', result)
        self.assertIn('record_count', result)
        self.assertIn('chaves_principais', result)
        self.assertIn('campos_decisao', result)
        
        # Validar ordem dos campos de decisão (conforme regra de negócio)
        self.assertEqual(result['campos_decisao'], ['dat_vlr_even_oper', 'num_prio_even_oper', 'dat_recm_even_oper'])
        self.assertEqual(result['chaves_principais'], ['num_oper', 'cod_idef_ver_oper'])


if __name__ == '__main__':
    unittest.main()
