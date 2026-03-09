1. O que existe em regra_negocio_contextual/
•
aplicacao-explicado.md
◦
Descreve, com tabelas de exemplo, a regra de consolidação SoR x SoT:
▪
Principais: tbl_processado_operacao_sor (online) e tbl_processado_operacao_apropriada (batch), schemas idênticos; SoT tem campo extra dat_apr.
▪
Auxiliares SoR: tbl_operacao_sor, tbl_evento_processado_sor, tbl_posicao_operacao_sor.
▪
Auxiliares SoT: tbl_operacao_apropriada, tbl_evento_processado_apropriada, tbl_posicao_operacao_apropriada.
▪
Regra de decisão (ranking) por operação ((num_oper, cod_idef_ver_oper)):
a.
dat_vlr_even_oper DESC
b.
num_prio_even_oper DESC
c.
dat_recm_even_oper DESC
d.
Preferência de origem = online em caso de empate.
▪
Mostra passo a passo:
▪
Monta base auxiliar SoR e SoT via joins.
▪
Faz UNION ALL das bases.
▪
Aplica ranking e escolhe rank = 1.
▪
Usa as chaves vencedoras para filtrar as tabelas principais e montar tbl_processado_operacao_consolidada, com dat_csli = current_datetime e ano_mes_dia = data_apropriacao.
•
cenario-empate.md
◦
Foca no problema de empate no ranking:
▪
Se row_number() particiona por (num_oper, cod_idef_ver_oper) e ordena só pelos campos de decisão, sem considerar origem, em caso de empate perfeito (valores idênticos) o resultado é não determinístico.
▪
Mostra que isso pode violar a regra de “preferência online”.
▪
Sugere solução: incluir preferência de origem no ORDER BY (no contexto PySpark, adicionando coluna de ordenação que favoreça online).
•
struct-query.sql
◦
É a tradução SQL da regra de negócio, com CTEs:
▪
cte_sql_sor e cte_sql_sot: montam a base comparável de SoR e SoT a partir das auxiliares, com campo origem e partição normalizada particao_lida.
▪
union_cte: une SoR e SoT.
▪
rank_oper: faz row_number() com o ranking de negócio.
▪
cte_sor_final / cte_sot_final: filtram principais SoR/SoT pelas chaves vencedoras.
▪
union_cte_final: une vencedores de SoR e SoT.
▪
insert final em tbl_processado_operacao_consolidada com partição ano_mes_dia = data_apropriacao e dat_csli = current_timestamp().
◦
Deixa claro os campos de cruzamento e os campos de decisão.
•
prompt.txt
◦
Define o mandato arquitetural:
▪
Uma mesma regra de negócio para ~10 tabelas consolidadas (cada uma com SoR/SoT + auxiliares).
▪
Uso obrigatório de DataFrames + GlueContext, sem spark.sql.
▪
Leitura sempre:
▪
SoR na partição da data_apropriacao recebida.
▪
SoT na partição do dia anterior.
▪
Lógica 100% configurável via settings (sem hardcode de nomes de tabelas, joins, chaves).
▪
Regra exposta via classe GestaoCarteirasConsolidada com método processar(database, tabela_consolidada, execution_date).
▪
Execução orquestrada por ProcessorFactory, BusinessRuleOrchestrator, JourneyController, com registro e idempotência em DynamoDB.
2. O que os .md do app/ documentam
De forma resumida:
•
README.md / STRUCTURE.md / utils/README.md
◦
Explicam a organização:
▪
src/main.py é o entry-point.
▪
utils/config/settings.py centraliza configurações.
▪
utils/handlers/glue_handler.py faz I/O Glue/S3.
▪
utils/journey_controller.py e utils/dynamodb_handler.py cuidam de jornada e congregados em DynamoDB.
▪
utils/core/base_processor.py, processor_factory.py, orchestrator.py implementam os patterns (Template Method, Factory, Orchestrator, etc.).
•
DESIGN_PATTERNS.md, ARQUITETURA_AGNOSTICA.md, RESUMO_IMPLEMENTACAO.md, EXEMPLO_USO_COMPLETO.md, GUIA_ADICIONAR_REGRA_NEGOCIO.md
◦
Detalham os patterns usados:
▪
BaseBusinessProcessor → Template Method.
▪
ProcessorFactory → Factory + Registry.
▪
Cada regra concreta → Strategy.
▪
BusinessRuleOrchestrator → Orchestrator + Circuit Breaker + Fail-Safe.
▪
DI em tudo (handlers e config injetados no construtor).
◦
Mostram que o main é agnóstico: escolhe o processor por processor_type e passa tudo via factory.
◦
Dão exemplos de como adicionar novas regras de negócio seguindo esse modelo.
•
RESUMO_EXECUTIVO.md, ONDE_SAO_SALVAS_INFORMACOES.md, TABELAS_E_LOCAIS_PERSISTENCIA.md
◦
Explicam persistência:
▪
Dados consolidados finais → S3 + Glue Catalog na tabela consolidada (database + tabela_consolidada).
▪
Congregados (metadados e amostras) → DynamoDB (congregado_data).
▪
Controle de jornada + idempotência → DynamoDB (journey_control / tbl_jornada_processo no seu settings atual).
◦
Reforçam que tudo é idempotente e isolado: múltiplas execuções não se atropelam.
3. Dinâmica da aplicação como um todo
3.1 Fluxo de alto nível (Glue Job)
1.
src/main.py
◦
Lê argumentos Glue:
▪
Obrigatórios: JOB_NAME, execution_date.
▪
Opcionais: tabela_consolidada, continue_on_error.
◦
Inicializa:
▪
SparkContext, GlueContext, Job.
▪
AppConfig (configurações).
▪
GlueDataHandler (I/O Glue/S3).
▪
JourneyController (jornada em DynamoDB).
▪
BusinessRuleOrchestrator (orquestra execução das regras).
◦
Cria o processor via ProcessorFactory:
▪
processor_type="gestao_carteiras_consolidada", que instancia GestaoCarteirasConsolidada.
◦
Seleciona quais tabelas consolidadas processar:
▪
Se tabela_consolidada veio no argumento, processa só ela.
▪
Senão, processa todas as tabelas definidas em config.consolidacoes_tabelas.
◦
Para cada tabela, monta um “rule config” com:
▪
processor (instância compartilhada).
▪
idempotency_key = JOB_NAME + tabela + execution_date.
▪
database = config.db_consolidada (no seu caso, db_batch).
▪
tabela_consolidada e execution_date.
◦
Chama orchestrator.execute_multiple_rules(rules) para executar uma por uma, sem interromper todo o job se alguma falhar (dependendo de continue_on_error).
2.
BusinessRuleOrchestrator
◦
Para cada regra:
▪
Usa journey_controller.execute_with_journey(processor.process, idempotency_key, metadata, **kwargs).
▪
Isso dá:
▪
Idempotência de execução.
▪
Retry com backoff exponencial.
▪
Registro de status (PENDING, IN_PROGRESS, COMPLETED, FAILED) + steps no DynamoDB.
◦
Se continue_on_error=True: erros de uma tabela não param as outras; apenas incrementam contador de falhas.
3.
JourneyController
◦
Armazena/recupera jornada por idempotency_key:
▪
Se já completou, retorna o result salvo (não reexecuta).
▪
Se não, executa a função (processor.process), tenta N vezes, salva o resultado (ou erro) em DynamoDB (ou memória em modo dev).
3.2 Regra de negócio: GestaoCarteirasConsolidada
•
Classe: utils/business/gestao_carteiras_consolidada.py, herda de BaseBusinessProcessor.
•
Entrada principal:
◦
Método público processar(database, tabela_consolidada, execution_date) apenas empacota argumentos e chama self.process(...) (método Template da base).
•
Template da base (BaseBusinessProcessor.process):
◦
Chama, na ordem:
a.
_read_data(**kwargs)
b.
_transform_data(df, **kwargs)
c.
_write_output(df, transformed_data, output_path, **kwargs) se _should_write_output deixar.
◦
GestaoCarteirasConsolidada redefine:
▪
_read_data → retorna None (leitura é toda feita dentro de _transform_data, porque há múltiplas fontes).
▪
_transform_data → monta toda consolidação e devolve um dict:
▪
{"df_final": df_final, "tabela": tabela_consolidada, "database": database}.
▪
_write_output → ignora df e grava df_final na tabela consolidada via GlueDataHandler.write_to_catalog().
•
Configuração das tabelas (no AppConfig):
◦
consolidacoes_tabelas é um dicionário onde:
▪
Chave = nome da tabela consolidada (por ex. tbu2_amortizacao_parcela_operacao_consolidada).
▪
Valor = dict com:
▪
"principais":
▪
"sor": { "database": db_online, "table": <tabela online correspondente> }
▪
"sot": { "database": db_batch, "table": <tabela batch correspondente> }
▪
"auxiliares": para cada camada (sor e sot), mapeia aliases para tabelas auxiliares.
▪
"joins_auxiliares": lista de joins sequenciais, com left, right, on, how, inclusive usando "_result" para encadear joins (igual ao SQL do contexto).
▪
"chaves_principais", "campos_decisao", "col_select_aux", "preferencia_empate".
◦
Isso representa, em forma de settings, exatamente o que os .md e o SQL em regra_negocio_contextual/ descrevem.
•
Lógica interna de consolidação (_consolidar + helpers):
◦
Resolução de partições (_resolve_partitions / _resolve_partition):
▪
Para cada camada (sor e sot):
▪
Usa glue_handler.get_last_partition(database, table, partition_key) para buscar a última partição existente no Glue (sem spark.sql).
▪
Se não encontrar, faz fallback para execution_date passada pelo job.
▪
_PARTITION_KEY_SOR = "anomesdia", _PARTITION_KEY_SOT = "ano_mes_dia".
◦
Decisão se dá para rankear (_pode_rankear):
▪
Só rankeia se:
▪
Há configuração de SoT.
▪
chaves_principais e campos_decisao existem.
◦
Casos especiais sem ranking:
▪
Se não dá para rankear, ou se alguma base auxiliar não consegue ser montada:
▪
_fallback_read lê diretamente da principal da camada configurada em "preferencia_empate" (ex: sor) com a partição resolvida.
◦
Construção das bases auxiliares (_build_auxiliary_base):
▪
Carrega auxiliares de uma camada (sor ou sot) com filtro de partição (via read_from_catalog + push_down_predicate).
▪
Aplica os joins sequenciais configurados em joins_auxiliares usando _apply_joins.
▪
Seleciona as colunas de chave + decisão (col_select_aux) e adiciona coluna origem = "sor" ou "sot".
▪
Se não houver auxiliares, tenta montar base a partir da principal (_base_from_main), ainda com col_select_aux + origem.
◦
Ranking (_apply_ranking):
▪
Faz union das bases auxiliares SoR e SoT.
▪
Aplica row_number() com Window.partitionBy(chaves_principais).orderBy(campos_decisao DESC...).
▪
Filtra rank == 1.
▪
Observação: aqui, na versão de código, ainda não há a coluna de desempate por origem que o cenario-empate.md discute — mas a estrutura é a mesma.
◦
Montagem da consolidada final (_build_consolidated):
▪
Para cada camada (sor / sot):
▪
Filtra as linhas vencedoras pelo campo origem.
▪
Faz join com a tabela principal respectiva via chaves principais.
▪
Une os dois datasets (SoR e SoT vencedores) em um único DataFrame consolidado.
◦
Persistência:
▪
_write_output chama glue_handler.write_to_catalog, que:
▪
Descobre o LOCATION da tabela no Glue.
▪
Escreve o DynamicFrame no S3 com Parquet/Snappy.
▪
Atualiza as partições no catálogo Glue.
4. Conectando tudo: visão final
•
Regra de negócio: está documentada em detalhe em regra_negocio_contextual/ e foi transcrita para:
◦
Configurações de tabelas (AppConfig.consolidacoes_tabelas + reforco_tabelas_operacao).
◦
Implementação em PySpark DataFrame (GestaoCarteirasConsolidada), respeitando:
▪
Sem spark.sql.
▪
Partições sempre via Glue API.
▪
Mesma regra para múltiplas tabelas (10 consolidadas).
▪
Ranking SoR x SoT por chaves de decisão.
•
Arquitetura da aplicação:
◦
main.py é agnóstico e usa:
▪
ProcessorFactory → cria GestaoCarteirasConsolidada.
▪
BusinessRuleOrchestrator → executa uma lista de regras (uma por tabela) com fail-safe.
▪
JourneyController → garante idempotência e retry.
▪
GlueDataHandler → lê/escreve em Glue/S3.
▪
DynamoDBHandler → salva congregados (quando usado).
◦
Tudo é config-driven via AppConfig, sem nomes de tabela hardcoded espalhados.
Se você quiser, no próximo passo posso:
•
Detalhar um cenário completo para uma tabela específica (por ex. tbu2_controle_operacao_consolidada) mostrando literalmente “da partição SoR/SoT até o write_to_catalog”.
•
Ou focar em um ajuste específico, como implementar no código a lógica de desempate por origem descrita em cenario-empate.md.