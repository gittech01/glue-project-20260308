# """Testes unitários para utils/core/processor_factory.py"""
# import unittest
# from unittest.mock import MagicMock, patch
#
# from utils.core.processor_factory import ProcessorFactory
# from utils.core.base_processor import BaseBusinessProcessor
# from utils.handlers.glue_handler import GlueDataHandler
# from utils.journey_controller import JourneyController
# from utils.config.settings import AppConfig
#
#
# class TestProcessor(BaseBusinessProcessor):
#     """Processador de teste."""
#
#     def _read_data(self, **kwargs):
#         return MagicMock()
#
#     def _transform_data(self, df, **kwargs):
#         return {}
#
#
# class TestProcessorFactory(unittest.TestCase):
#     """Testes para ProcessorFactory."""
#
#     def setUp(self):
#         """Setup para cada teste."""
#         # Limpar registry antes de cada teste
#         ProcessorFactory._processors.clear()
#
#         self.mock_glue_handler = MagicMock(spec=GlueDataHandler)
#         self.mock_journey_controller = MagicMock(spec=JourneyController)
#         self.mock_config = MagicMock(spec=AppConfig)
#
#     def test_register(self):
#         """Testa registro de processador."""
#         ProcessorFactory.register('test_processor', TestProcessor)
#
#         self.assertIn('test_processor', ProcessorFactory._processors)
#         self.assertEqual(ProcessorFactory._processors['test_processor'], TestProcessor)
#
#     def test_register_invalid_class(self):
#         """Testa registro de classe inválida."""
#         class InvalidClass:
#             pass
#
#         with self.assertRaises(ValueError):
#             ProcessorFactory.register('invalid', InvalidClass)
#
#     def test_register_case_insensitive(self):
#         """Testa que registro é case-insensitive."""
#         ProcessorFactory.register('TestProcessor', TestProcessor)
#
#         self.assertIn('testprocessor', ProcessorFactory._processors)
#
#     def test_create_success(self):
#         """Testa criação bem-sucedida de processador."""
#         ProcessorFactory.register('test_processor', TestProcessor)
#
#         processor = ProcessorFactory.create(
#             processor_type='test_processor',
#             glue_handler=self.mock_glue_handler,
#             journey_controller=self.mock_journey_controller,
#             config=self.mock_config
#         )
#
#         self.assertIsInstance(processor, TestProcessor)
#         self.assertEqual(processor.glue_handler, self.mock_glue_handler)
#         self.assertEqual(processor.journey_controller, self.mock_journey_controller)
#         self.assertEqual(processor.config, self.mock_config)
#
#     def test_create_not_found(self):
#         """Testa criação de processador não encontrado."""
#         with self.assertRaises(ValueError) as context:
#             ProcessorFactory.create(
#                 processor_type='nonexistent',
#                 glue_handler=self.mock_glue_handler,
#                 journey_controller=self.mock_journey_controller,
#                 config=self.mock_config
#             )
#
#         self.assertIn('não encontrado', str(context.exception))
#
#     def test_create_case_insensitive(self):
#         """Testa criação case-insensitive."""
#         ProcessorFactory.register('test_processor', TestProcessor)
#
#         processor = ProcessorFactory.create(
#             processor_type='TEST_PROCESSOR',
#             glue_handler=self.mock_glue_handler,
#             journey_controller=self.mock_journey_controller,
#             config=self.mock_config
#         )
#
#         self.assertIsInstance(processor, TestProcessor)
#
#     def test_list_available(self):
#         """Testa listagem de processadores disponíveis."""
#         ProcessorFactory.register('processor1', TestProcessor)
#         ProcessorFactory.register('processor2', TestProcessor)
#
#         available = ProcessorFactory.list_available()
#
#         self.assertIn('processor1', available)
#         self.assertIn('processor2', available)
#
#     def test_is_registered(self):
#         """Testa verificação de registro."""
#         ProcessorFactory.register('test_processor', TestProcessor)
#
#         self.assertTrue(ProcessorFactory.is_registered('test_processor'))
#         self.assertTrue(ProcessorFactory.is_registered('TEST_PROCESSOR'))
#         self.assertFalse(ProcessorFactory.is_registered('nonexistent'))
#
#
# if __name__ == '__main__':
#     unittest.main()

import pytest
from unittest.mock import MagicMock, patch
from pyspark.sql import SparkSession
from pyspark.sql import Row

from utils.business.gestao_carteiras_consolidada import GestaoCarteirasConsolidada


@pytest.fixture
def spark():
    return SparkSession.builder.master("local[1]").appName("test").getOrCreate()


@pytest.fixture
def processor(mocker):
    proc = GestaoCarteirasConsolidada()

    proc.config = MagicMock()
    proc.config.db_consolidada = "db_consolidada"
    proc.config.db_online = "db_online"
    proc.config.db_batch = "db_batch"
    proc.config.aws_region = "us-east-1"

    proc.glue_handler = MagicMock()

    return proc


@pytest.fixture
def sample_cfg():
    return {
        "principais": {
            "sor": {"database": "db_online", "table": "tbl_sor"},
            "sot": {"database": "db_batch", "table": "tbl_sot"},
        },
        "auxiliares": {
            "sor": {"a": "aux1"},
            "sot": {"b": "aux2"},
        },
        "joins_auxiliares": {
            "sor": [{"left": "a", "right": "a", "on": [("id", "id")], "how": "inner"}],
            "sot": [{"left": "b", "right": "b", "on": [("id", "id")], "how": "inner"}],
        },
        "col_select_aux": ["id", "valor"],
        "chaves_principais": ["id"],
        "campos_decisao": ["valor"],
        "preferencia_empate": "sor",
    }


@pytest.fixture
def df_sample(spark):
    return spark.createDataFrame(
        [
            Row(id=1, valor=10),
            Row(id=2, valor=20),
        ]
    )


def test_pode_rankear(processor, sample_cfg):
    assert processor._pode_rankear(sample_cfg)


def test_get_partition_filter_sor(processor):
    result = processor._get_partition_filter("sor", "20250101")
    assert "anomesdia" in result


def test_get_partition_filter_sot(processor):
    result = processor._get_partition_filter("sot", "20250102")
    assert "ano_mes_dia" in result


def test_resolve_join_keys_same_columns(processor, df_sample):
    result = processor._resolve_join_keys(df_sample, df_sample, [("id", "id")])
    assert result == ["id"]


def test_resolve_join_keys_different_columns(processor, df_sample):
    result = processor._resolve_join_keys(df_sample, df_sample, [("id", "valor")])
    assert len(result) == 1


def test_apply_ranking(processor, spark):
    df1 = spark.createDataFrame([(1, 10)], ["id", "valor"]).withColumn("origem", spark.sql("select 'sor'").first()[0])
    df2 = spark.createDataFrame([(1, 20)], ["id", "valor"]).withColumn("origem", spark.sql("select 'sot'").first()[0])

    cfg = {
        "chaves_principais": ["id"],
        "campos_decisao": ["valor"],
    }

    df_rank = processor._apply_ranking(df1, df2, cfg)
    assert df_rank.count() == 1


def test_load_aux_tables(processor, sample_cfg, df_sample):
    processor.glue_handler.read_from_catalog.return_value = df_sample

    result = processor._load_aux_tables(sample_cfg, "sor", "20250101")

    assert "a" in result
    processor.glue_handler.read_from_catalog.assert_called()


def test_build_auxiliary_base(processor, sample_cfg, df_sample):
    processor._load_aux_tables = MagicMock(return_value={"a": df_sample})
    processor._apply_joins = MagicMock(return_value=df_sample)

    result = processor._build_auxiliary_base(sample_cfg, "sor", "20250101")

    assert result is not None


def test_read_main_table(processor, sample_cfg, df_sample):
    processor.glue_handler.read_from_catalog.return_value = df_sample

    result = processor._read_main_table(sample_cfg, "sor", "20250101")

    assert result.count() == 2


def test_extract_from_main(processor, sample_cfg, df_sample):
    processor._read_main_table = MagicMock(return_value=df_sample)

    df_ranked = df_sample.withColumn("origem", df_sample.id)

    result = processor._extract_from_main(df_ranked, sample_cfg, "sor", ["id"], "20250101")

    assert result is None or hasattr(result, "count")


def test_build_consolidated(processor, sample_cfg, df_sample):
    processor._extract_from_main = MagicMock(side_effect=[df_sample, df_sample])

    result = processor._build_consolidated(df_sample, sample_cfg, "20250101")

    assert result.count() >= 1


def test_consolidar_fallback(processor, sample_cfg, df_sample):
    processor._pode_rankear = MagicMock(return_value=False)
    processor._read_main_table = MagicMock(return_value=df_sample)

    result = processor._consolidar(sample_cfg, "20250101")

    assert result.count() == 2


def test_transform_data(processor, sample_cfg, df_sample):
    processor.config.consolidacoes_tabelas = {"tbl": sample_cfg}
    processor._consolidar = MagicMock(return_value=df_sample)

    result = processor._transform_data(None, tabela_consolidada="tbl", execution_date="20250101")

    assert "df_final" in result


def test_write_output(processor, df_sample):
    data = {"df_final": df_sample, "database": "db", "tabela": "tbl"}

    processor._write_output(None, data, None)

    processor.glue_handler.write_to_catalog.assert_called()


def test_resolve_execution_date(processor, sample_cfg):
    result = processor._resolve_execution_date("20250101", sample_cfg, "sor")
    assert result == "20250101"


def test_get_latest_partition(processor):
    processor.glue_handler.get_last_partition.return_value = "20250101"

    result = processor._get_latest_partition("db", "tbl", "part")

    assert result == "20250101"
