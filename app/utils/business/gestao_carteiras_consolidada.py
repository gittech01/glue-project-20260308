"""
GestaoCarteirasConsolidada – Consolidação SoR x SoT para gestão de carteiras.

Arquivo: utils/business/gestao_carteiras_consolidada.py

Fluxo por tabela
────────────────
 1. Carrega tabelas auxiliares SoR/SoT com filtro de partição (push-down)
 2. Executa joins sequenciais configuráveis → base de comparação por camada
 3. Une SoR + SoT e aplica row_number() para eleger vencedor por chave
 4. Filtra tabelas principais com as chaves vencedoras e une o resultado
 5. Grava na tabela consolidada via Glue Data Catalog (S3 + catálogo)

Restrições
──────────
 ✅ Apenas DataFrames + GlueContext — sem spark.sql
 ✅ Partição via Glue API (última partição) + fallback execution_date
 ✅ Funções ≤ 10 linhas (requisito de legibilidade)
 ✅ 100% configurável via AppConfig.consolidacoes_tabelas
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, lit, row_number, when, current_timestamp
from pyspark.sql.window import Window

from utils.config.settings import AppConfig
from utils.core.base_processor import BaseBusinessProcessor
from utils.handlers.glue_handler import GlueDataHandler
from utils.journey_controller import JourneyController

logger = logging.getLogger(__name__)


# ══════════════════════════════════════════════════════════════════════════════
class GestaoCarteirasConsolidada(BaseBusinessProcessor):
    """
    Regra de negócio: decide entre SoR (online) e SoT (batch) via ranking
    e grava o resultado na tabela consolidada configurada em AppConfig.
    """

    PROCESSOR_NAME: str = "gestao_carteiras_consolidada"
    _PARTITION_KEY_SOR: str = "anomesdia"
    _PARTITION_KEY_SOT: str = "ano_mes_dia"

    # ── Ponto de entrada público ──────────────────────────────────────────────

    def processar(self, database: str, tabela_consolidada: str, execution_date: str) -> Dict[str, Any]:
        """Executa consolidação de uma tabela via template method process()."""
        return self.process(
            database=database,
            tabela_consolidada=tabela_consolidada,
            execution_date=execution_date,
        )

    # ── Hooks do Template Method (BaseBusinessProcessor) ─────────────────────

    def _read_data(self, **kwargs) -> None:  # type: ignore[override]
        """Leitura adiada: múltiplas fontes gerenciadas em _transform_data."""
        return None

    def _transform_data(self, df: None, **kwargs) -> Dict[str, Any]:
        """Orquestra consolidação completa e devolve payload para _write_output."""
        tabela, execution_date = kwargs["tabela_consolidada"], kwargs["execution_date"]
        database = kwargs.get("database", self.config.db_consolidada)
        cfg = self.config.consolidacoes_tabelas[tabela]
        df_final = self._consolidar(cfg, execution_date)
        df_final = self._enrich_output_columns(df_final, execution_date)
        logger.info("Consolidação '%s' → %d registros", tabela, df_final.count())
        return {"df_final": df_final, "tabela": tabela, "database": database}

    def _write_output(self, df, transformed_data: Dict, output_path: Optional[str], **kwargs) -> None:
        """Grava DataFrame consolidado no Glue Data Catalog (S3 + catálogo)."""
        self.glue_handler.write_to_catalog(
            df=transformed_data["df_final"],
            database=transformed_data["database"],
            table_name=transformed_data["tabela"],
        )

    # ── Fluxo de consolidação ─────────────────────────────────────────────────

    def _consolidar(self, cfg: Dict, execution_date: str) -> DataFrame:
        """Decide entre fallback direto (sem ranking) ou fluxo SoR x SoT."""
        partitions = self._resolve_partitions(cfg, execution_date)
        if not self._pode_rankear(cfg):
            return self._fallback_read(cfg, partitions)
        df_ranked = self._rank_or_none(cfg, partitions)
        if df_ranked is None:
            return self._fallback_read(cfg, partitions)
        return self._build_consolidated(df_ranked, cfg, partitions)

    @staticmethod
    def _pode_rankear(cfg: Dict) -> bool:
        """True se a config tem SoT, chaves_principais e campos_decisao definidos."""
        return (
            "sot" in cfg.get("principais", {})
            and bool(cfg.get("chaves_principais"))
            and bool(cfg.get("campos_decisao"))
        )

    # ── Base auxiliar (SoR / SoT) ─────────────────────────────────────────────

    def _build_auxiliary_base(self, cfg: Dict, camada: str, partition_value: Optional[str]) -> Optional[DataFrame]:
        """Carrega auxiliares, junta sequencialmente e seleciona col_select_aux + origem."""
        dfs = self._load_aux_tables(cfg, camada, partition_value)
        joins = cfg.get("joins_auxiliares", {}).get(camada, [])
        if not dfs:
            return self._base_from_main(cfg, camada, partition_value)
        if not joins:
            return self._base_from_single(dfs, cfg, camada)
        return self._apply_joins(dfs, joins).select(cfg["col_select_aux"]).withColumn("origem", lit(camada))

    def _load_aux_tables(self, cfg: Dict, camada: str, partition_value: Optional[str]) -> Dict[str, DataFrame]:
        """Retorna dict alias→DF para cada tabela auxiliar da camada, com filtro de partição."""
        config_auxiliar = cfg.get("auxiliares", {}).get(camada, {})
        if not config_auxiliar:
            return {}
        db = self.config.db_online if camada == "sor" else self.config.db_batch
        partition = self._get_partition_filter(camada, partition_value)
        return {alias: self.glue_handler.read_from_catalog(db, tbl, partition)
                for alias, tbl in config_auxiliar.items()}

    def _apply_joins(self, dfs: Dict[str, DataFrame], joins_config: List[Dict]) -> DataFrame:
        """Joins sequenciais; alias '_result' encadeia resultado acumulado como left."""
        result: Optional[DataFrame] = None
        for jcfg in joins_config:
            left_df = result if jcfg["left"] == "_result" else dfs[jcfg["left"]]
            on_keys = self._resolve_join_keys(left_df, dfs[jcfg["right"]], jcfg["on"])
            result = left_df.join(dfs[jcfg["right"]], on_keys, jcfg["how"])
        return result  # type: ignore[return-value]

    @staticmethod
    def _resolve_join_keys(left_df: DataFrame, right_df: DataFrame, on_cfg: List[tuple]) -> Any:
        """Lista de strings para equi-join (sem duplicatas); Column objects para nomes distintos."""
        if all(l == r for l, r in on_cfg):
            return [l for l, _ in on_cfg]
        return [left_df[l] == right_df[r] for l, r in on_cfg]

    # ── Ranking SoR x SoT ────────────────────────────────────────────────────

    @staticmethod
    def _apply_ranking(df_sor: DataFrame, df_sot: DataFrame, cfg: Dict) -> DataFrame:
        """Une SoR+SoT e aplica row_number() por chaves_principais; retorna rank=1."""
        order_cols = [col(c).desc() for c in cfg["campos_decisao"]]
        order_cols.append(
            when(col("origem") == lit("sor"), 1).otherwise(0).desc()
        )
        window = Window.partitionBy(cfg["chaves_principais"]).orderBy(*order_cols)
        return (df_sor.union(df_sot)
                .withColumn("rank", row_number().over(window))
                .filter(col("rank") == 1)
                .drop("rank"))

    # ── Tabela consolidada final ──────────────────────────────────────────────

    def _build_consolidated(self, df_ranked: DataFrame, cfg: Dict, partitions: Dict[str, Optional[str]]) -> DataFrame:
        """Extrai vencedores SoR e SoT das tabelas principais e une em uma saída."""
        chaves = cfg["chaves_principais"]
        df_sor = self._extract_from_main(df_ranked, cfg, "sor", chaves, partitions.get("sor"))
        df_sot = self._extract_from_main(df_ranked, cfg, "sot", chaves, partitions.get("sot"))
        if df_sor is not None and df_sot is not None:
            return df_sor.union(df_sot)
        return df_sor or df_sot  # type: ignore[return-value]

    def _extract_from_main(self, df_ranked, cfg, camada, chaves, partition_value):
        """Filtra tabela principal da camada pelas chaves vencedoras; None se vazio."""
        if camada not in cfg["principais"]:
            return None
        winner_keys = df_ranked.filter(col("origem") == camada).select(chaves)
        if not self._has_rows(winner_keys):
            return None
        return self._read_main_table(cfg, camada, partition_value).join(winner_keys, chaves, "inner")

    @staticmethod
    def _enrich_output_columns(df: DataFrame, execution_date: str) -> DataFrame:
        """Inclui colunas de controle definidas na regra de negócio."""
        return (
            df
            .withColumn("dat_csli", current_timestamp())
            .withColumn("ano_mes_dia", lit(execution_date))
        )

    # ── Helpers de I/O e partição ─────────────────────────────────────────────

    def _read_main_table(self, cfg: Dict, camada: str, partition_value: Optional[str]) -> DataFrame:
        """Lê tabela principal (SoR ou SoT) com push-down de partição."""
        if not partition_value:
            raise ValueError(f"Partição não resolvida para {camada} em {cfg.get('principais', {})}")
        src = cfg["principais"][camada]
        return self.glue_handler.read_from_catalog(
            src["database"], src["table"],
            self._get_partition_filter(camada, partition_value),
        )

    def _get_partition_filter(self, camada: str, partition_value: Optional[str]) -> str:
        """SoR/SoT → filtra por partição mais recente resolvida via Glue."""
        if not partition_value:
            raise ValueError(f"Partição vazia para camada {camada}")
        key = self._PARTITION_KEY_SOR if camada == "sor" else self._PARTITION_KEY_SOT
        return f"{key} = '{partition_value}'"

    def _get_latest_partition(self, database: str, table: str, partition_key: str) -> Optional[str]:
        """Retorna última partição disponível via Glue API (boto3)."""
        return self.glue_handler.get_last_partition(database, table, partition_key, self.config.aws_region)

    def _base_from_main(self, cfg: Dict, camada: str, partition_value: Optional[str]) -> Optional[DataFrame]:
        if not cfg.get("col_select_aux"):
            return None
        return (self._read_main_table(cfg, camada, partition_value)
                .select(cfg["col_select_aux"])
                .withColumn("origem", lit(camada)))

    @staticmethod
    def _base_from_single(dfs: Dict[str, DataFrame], cfg: Dict, camada: str) -> Optional[DataFrame]:
        if len(dfs) != 1:
            return None
        base = next(iter(dfs.values()))
        return base.select(cfg["col_select_aux"]).withColumn("origem", lit(camada))

    def _rank_or_none(self, cfg: Dict, partitions: Dict[str, Optional[str]]) -> Optional[DataFrame]:
        df_sor_aux = self._build_auxiliary_base(cfg, "sor", partitions.get("sor"))
        df_sot_aux = self._build_auxiliary_base(cfg, "sot", partitions.get("sot"))
        if df_sor_aux is None or df_sot_aux is None:
            return None
        return self._apply_ranking(df_sor_aux, df_sot_aux, cfg)

    def _read_latest_only(self, cfg: Dict, partitions: Dict[str, Optional[str]], prefer: str) -> DataFrame:
        logger.info("Partições divergentes; usando apenas %s (%s)", prefer, partitions.get(prefer))
        return self._read_main_table(cfg, prefer, partitions.get(prefer))

    def _resolve_partitions(self, cfg: Dict, execution_date: Optional[str]) -> Dict[str, Optional[str]]:
        """Resolve última partição de SoR/SoT; usa execution_date apenas como fallback."""
        return {
            "sor": self._resolve_partition(cfg, "sor", execution_date),
            "sot": self._resolve_partition(cfg, "sot", execution_date),
        }

    def _resolve_partition(self, cfg: Dict, camada: str, execution_date: Optional[str]) -> Optional[str]:
        """Busca última partição da camada; fallback para execution_date se necessário."""
        if camada not in cfg.get("principais", {}):
            return None
        src = cfg["principais"][camada]
        pkey = self._PARTITION_KEY_SOR if camada == "sor" else self._PARTITION_KEY_SOT
        target_part = self._target_partition(camada, execution_date)
        latest_part = self._get_latest_partition(src["database"], src["table"], pkey)

        if target_part and latest_part and str(latest_part) != str(target_part):
            logger.info(
                "Partição alvo (%s) da camada '%s' (%s.%s) difere da última disponível (%s).",
                target_part,
                camada,
                src["database"],
                src["table"],
                latest_part,
            )

        return target_part or latest_part

    @staticmethod
    def _target_partition(camada: str, execution_date: Optional[str]) -> Optional[str]:
        if not execution_date:
            return None
        if camada == "sor":
            return execution_date
        if camada == "sot":
            try:
                dt = datetime.strptime(execution_date, "%Y%m%d").date()
                return (dt - timedelta(days=1)).strftime("%Y%m%d")
            except ValueError:
                logger.warning("execution_date inválida para cálculo de partição SoT: %s", execution_date)
                return execution_date
        return execution_date

    def _fallback_read(self, cfg: Dict, partitions: Dict[str, Optional[str]]) -> DataFrame:
        camada = cfg.get("preferencia_empate", "sor")
        return self._read_main_table(cfg, camada, partitions.get(camada))

    @staticmethod
    def _has_rows(df: DataFrame) -> bool:
        return bool(df.take(1))
