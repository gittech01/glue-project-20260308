"""
Entry Point da aplicação AWS Glue - Consolidação Gestão de Carteiras.

Atualizado para usar GestaoCarteirasConsolidada com suporte a execution_date.

Design Patterns aplicados:
- Factory     : cria processadores via ProcessorFactory
- Orchestrator: BusinessRuleOrchestrator coordena execuções com Fail-Safe
- DI          : todas as dependências são injetadas
"""
import sys
import logging

try:
    from awsglue.utils import getResolvedOptions
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from pyspark.context import SparkContext
except ImportError:
    def getResolvedOptions(args, options):
        return {opt: f"mock_{opt}" for opt in options}
    class GlueContext: pass
    class Job:
        def init(self, *a, **kw): pass
        def commit(self): pass
    class SparkContext: pass
    logging.warning("Bibliotecas AWS Glue não encontradas. Modo desenvolvimento ativado.")

from utils.config.settings import AppConfig
from utils.handlers.glue_handler import GlueDataHandler
from utils.journey_controller import JourneyController
from utils.core.processor_factory import ProcessorFactory
from utils.core.orchestrator import BusinessRuleOrchestrator

# Garante que GestaoCarteirasConsolidada seja registrada no ProcessorFactory
import utils.business.gestao_carteiras_consolidada  # noqa: F401

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

# ──────────────────────────────────────────────────────────────────────────────
#  Constante com os parâmetros obrigatórios e opcionais do Glue Job
# ──────────────────────────────────────────────────────────────────────────────
_REQUIRED_ARGS  = ["JOB_NAME", "execution_date"]
_OPTIONAL_ARGS  = ["tabela_consolidada", "continue_on_error"]   # ausência = defaults abaixo
_OPTIONAL_DEFAULTS = {
    "tabela_consolidada": None,    # None → processa todas
    "continue_on_error":  "true",
}


def _resolve_args(raw: dict) -> dict:
    """Mescla args do Glue com defaults para os campos opcionais."""
    result = dict(_OPTIONAL_DEFAULTS)
    result.update(raw)
    return result


def initialize_glue_context():
    """Inicializa SparkContext, GlueContext e Job; retorna (sc, ctx, job, args)."""
    try:
        # Tenta obter todos os argumentos; campos opcionais podem estar ausentes
        try:
            raw = getResolvedOptions(sys.argv, _REQUIRED_ARGS + _OPTIONAL_ARGS)
        except Exception:
            raw = getResolvedOptions(sys.argv, _REQUIRED_ARGS)

        args = _resolve_args(raw)
        sc   = SparkContext()
        ctx  = GlueContext(sc)
        job  = Job(ctx)
        job.init(args["JOB_NAME"], args)
        logger.info("GlueContext inicializado para job: %s", args["JOB_NAME"])
        return sc, ctx, job, args
    except Exception as exc:
        logger.error("Falha ao inicializar GlueContext: %s", exc)
        raise


def _build_rule_configs(
    tabelas: list,
    processor,
    job_name: str,
    execution_date: str,
    database: str,
) -> list:
    """Monta a lista de configurações de regras para o Orchestrator."""
    return [
        {
            "processor": processor,
            "idempotency_key": f"{job_name}_{tabela}_{execution_date}",
            "metadata": {
                "job_name": job_name,
                "processor_type": "gestao_carteiras_consolidada",
                "database": database,
                "tabela_consolidada": tabela,
                "execution_date": execution_date,
            },
            # kwargs repassados ao processor.process()
            "database": database,
            "tabela_consolidada": tabela,
            "execution_date": execution_date,
        }
        for tabela in tabelas
    ]


def main():
    """
    Executa consolidações de gestão de carteiras de forma resiliente.

    Comportamento:
    • tabela_consolidada fornecida → processa apenas essa tabela
    • tabela_consolidada ausente   → processa TODAS as tabelas configuradas
    • Falha em uma tabela não interrompe as demais (continue_on_error=True)
    """
    sc, glue_ctx, job, args = initialize_glue_context()

    config = AppConfig()
    logger.info("Configurações carregadas.")

    consolidacoes_cfg = getattr(config, "consolidacoes_tabelas", {})
    if not consolidacoes_cfg:
        logger.warning("Nenhuma consolidação em 'consolidacoes_tabelas'. Encerrando.")
        return {"status": "warning", "message": "Nenhuma consolidação configurada."}

    # ── Infraestrutura ────────────────────────────────────────────────────────
    glue_handler = GlueDataHandler(glue_ctx)
    journey_ctrl = JourneyController(
        table_name=config.journey_table_name,
        region_name=config.aws_region,
    )
    continue_on_error = args.get("continue_on_error", "true").lower() == "true"
    orchestrator = BusinessRuleOrchestrator(
        journey_controller=journey_ctrl,
        continue_on_error=continue_on_error,
    )
    processor = ProcessorFactory.create(
        processor_type="gestao_carteiras_consolidada",
        glue_handler=glue_handler,
        journey_controller=journey_ctrl,
        config=config,
    )
    logger.info("Processador criado: %s", processor.get_processor_name())

    # ── Seleciona tabelas a processar ─────────────────────────────────────────
    arg_tabela     = args.get("tabela_consolidada")
    execution_date = args["execution_date"]
    database       = config.db_consolidada

    if arg_tabela:
        if arg_tabela not in consolidacoes_cfg:
            raise ValueError(
                f"Tabela '{arg_tabela}' não encontrada em consolidacoes_tabelas. "
                f"Disponíveis: {list(consolidacoes_cfg.keys())}"
            )
        tabelas_a_processar = [arg_tabela]
    else:
        tabelas_a_processar = list(consolidacoes_cfg.keys())

    logger.info(
        "Processando %d tabela(s) | execution_date=%s",
        len(tabelas_a_processar),
        execution_date,
    )

    # ── Execução via Orchestrator ─────────────────────────────────────────────
    rules   = _build_rule_configs(
        tabelas_a_processar, processor, args["JOB_NAME"], execution_date, database
    )
    summary = orchestrator.execute_multiple_rules(rules)

    # ── Log do resumo ─────────────────────────────────────────────────────────
    logger.info("=" * 64)
    logger.info("Resumo  |  total=%d  ✓=%d  ✗=%d  ⏭=%d",
                summary["total"], summary["successful"],
                summary["failed"], summary["skipped"])
    logger.info("=" * 64)

    job.commit()
    logger.info("Job finalizado.")

    return {
        "status":   "success" if summary["failed"] == 0 else "partial_success",
        **summary,
    }


if __name__ == "__main__":
    main()