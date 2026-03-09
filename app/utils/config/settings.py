"""
Configurações da aplicação.

Centraliza todas as configurações da aplicação, permitindo fácil
customização e manutenção.
"""

from typing import Dict, Any, List, Tuple

class AppConfig:
    def __init__(self):
        """
        Inicializa configurações a partir de variáveis de necessárias para o funcionamento da aplicação.
        """
    
        self.aws_region: str = 'sa-east-1'
    	
        self.journey_table_name: str = 'tbl_jornada_processo'
        self.default_output_format: str = 'parquet'
        
        self.db_online: str = 'db_online'
        self.db_batch: str = 'db_batch'
        
        # db_consolidada é sempre o banco destino onde as tabelas de ingestão pertencem
        self.db_consolidada: str = self.db_batch 
        

        # Glue Configuration - Tabelas Online (SoR)
        self.tbu2895_amor_parc_oper: str          = 'tbu2895_amor_parc_oper'
        self.tbu2902_ctrl_iof_parc_amor: str      = 'tbu2902_ctrl_iof_parc_amor'
        self.tbu2966_ctrl_oper: str               = 'tbu2966_ctrl_oper'
        self.tbu2967_even_posi_oper: str          = 'tbu2967_even_posi_oper'
        self.tbu2909_even_prcs_oper: str          = 'tbu2909_even_prcs_oper'
        self.tbu2911_even_prcs_sald: str          = 'tbu2911_even_prcs_sald'
        self.tbu2914_even_rcbo_oper: str          = 'tbu2914_even_rcbo_oper'
        self.tbu2921_oper: str                    = 'tbu2921_oper'
        self.tbu2922_parc_oper: str               = 'tbu2922_parc_oper'
        self.tbu2923_plno_amor_oper: str          = 'tbu2923_plno_amor_oper'

        # Tabelas Batch (SoT)
        self.tbu2_juro_plano_amortizacao_operacao_apropriada: str = 'tbu2_juro_plano_amortizacao_operacao_apropriada'
        self.tbu2_operacao_apropriada: str                        = 'tbu2_operacao_apropriada'
        self.tbu2_dependencia_operacao_apropriada: str            = 'tbu2_dependencia_operacao_apropriada'
        self.tbu2_evento_processado_operacao_apropriada: str      = 'tbu2_evento_processado_operacao_apropriada'
        self.tbu2_encargo_atraso_plano_amortizacao_apropriada: str = 'tbu2_encargo_atraso_plano_amortizacao_apropriada'
        self.tbu2_controle_iof_parcela_amortizacao_apropriada: str = 'tbu2_controle_iof_parcela_amortizacao_apropriada'
        self.tbu2_evento_processado_saldo_apropriado: str         = 'tbu2_evento_processado_saldo_apropriado'
        self.tbu2_amortizacao_parcela_operacao_apropriada: str    = 'tbu2_amortizacao_parcela_operacao_apropriada'
        self.tbu2_evento_posicao_operacao_apropriada: str         = 'tbu2_evento_posicao_operacao_apropriada'
        self.tbu2_parcela_operacao_apropriada: str                = 'tbu2_parcela_operacao_apropriada'
        self.tbu2_juro_parcela_amortizacao_apropriada: str        = 'tbu2_juro_parcela_amortizacao_apropriada'
        self.tbu2_plano_amortizacao_operacao_apropriada: str      = 'tbu2_plano_amortizacao_operacao_apropriada'
        self.tbu2_controle_operacao_apropriada: str               = 'tbu2_controle_operacao_apropriada'

        # Tabelas Consolidadas
        self.tbu2_amortizacao_parcela_operacao_consolidada: str   = 'tbu2_amortizacao_parcela_operacao_consolidada'
        self.tbu2_controle_iof_parcela_amortizacao_consolidada: str = 'tbu2_controle_iof_parcela_amortizacao_consolidada'
        self.tbu2_controle_operacao_consolidada: str              = 'tbu2_controle_operacao_consolidada'
        self.tbu2_evento_posicao_operacao_consolidada: str        = 'tbu2_evento_posicao_operacao_consolidada'
        self.tbu2_evento_processado_operacao_consolidada: str     = 'tbu2_evento_processado_operacao_consolidada'
        self.tbu2_evento_processado_saldo_consolidada: str        = 'tbu2_evento_processado_saldo_consolidada'
        self.tbu2_evento_recebido_operacao_consolidada: str       = 'tbu2_evento_recebido_operacao_consolidada'
        self.tbu2_operacao_posicao_consolidada: str               = 'tbu2_operacao_posicao_consolidada'
        self.tbu2_parcela_operacao_consolidada: str               = 'tbu2_parcela_operacao_consolidada'
        self.tbu2_plano_amortizacao_operacao_consolidada: str     = 'tbu2_plano_amortizacao_operacao_consolidada'

        self.key_cols_cruzamento_oper: List[Tuple[str, str]] = [
            ('num_oper', 'num_oper'),
            ('cod_idef_vers_oper', 'cod_idef_vers_oper')
        ]

        self.key_cols_cruzamento_even: List[Tuple[str, str]] = [
            ('num_oper', 'num_oper'),
            ('cod_idef_even_prcs', 'cod_idef_even_prcs')
        ]
        
        self.key_principal_vers: List[str] = ['num_oper', 'cod_idef_vers_oper']
        self.key_principal_even: List[str] = ['num_oper', 'cod_idef_even_prcs']
        self.key_roles_negocio: List[str] = ['dat_vlr_even_oper', 'num_prio_even_oper', 'dat_recm_even_oper']

        # Configuração de reforço para tabelas de operação
        # IMPORTANTE: Os JOINs são SEQUENCIAIS conforme SQL original:
        # oper -> event -> posi (cada join usa resultado do anterior)
        # O segundo join usa "_result" como left para indicar que deve usar o resultado acumulado
        self.reforco_tabelas_operacao: Dict[str, Any] = {
            "auxiliares": {
                "sor": {
                    "oper": self.tbu2921_oper,                # tbl_operacao_sor
                    "event": self.tbu2909_even_prcs_oper,     # tbl_evento_processado_sor
                    "posi": self.tbu2967_even_posi_oper       # tbl_posicao_operacao_sor
                },
                "sot": {
                    "oper": self.tbu2_operacao_apropriada,
                    "event": self.tbu2_evento_processado_operacao_apropriada,
                    "posi": self.tbu2_evento_posicao_operacao_apropriada
                }
            },
            "joins_auxiliares": {
                "sor": [
                    # JOIN 1: oper INNER JOIN event ON (num_oper, cod_idef_vers_oper)
                    { "left": "oper", "right": "event", "on": self.key_cols_cruzamento_oper, "how": "inner" },
                    # JOIN 2: (resultado anterior) INNER JOIN posi ON (num_oper, cod_idef_even_prcs)
                    # Usar "_result" indica que deve usar o resultado acumulado do join anterior
                    { "left": "_result", "right": "posi", "on": self.key_cols_cruzamento_even, "how": "inner" }
                ],
                "sot": [
                    { "left": "oper", "right": "event", "on": self.key_cols_cruzamento_oper, "how": "inner" },
                    { "left": "_result", "right": "posi", "on": self.key_cols_cruzamento_even, "how": "inner" }
                ]
            },
            "chaves_principais": self.key_principal_vers,
            "campos_decisao": self.key_roles_negocio,
            "col_select_aux": self.key_principal_vers + self.key_roles_negocio,
            "preferencia_empate": "sor"
        }

        # Consolidações Configuration (carregado do settings.py se disponível)
        self.consolidacoes_tabelas: Dict[str, Any] = {
            self.tbu2_amortizacao_parcela_operacao_consolidada: {
                "principais": {
                    "sor": { "database": self.db_online, "table": self.tbu2895_amor_parc_oper },
                    "sot": { "database": self.db_batch, "table": self.tbu2_amortizacao_parcela_operacao_apropriada }
                },
                **self.reforco_tabelas_operacao
            },
            self.tbu2_controle_iof_parcela_amortizacao_consolidada: {
                "principais": {
                    "sor": { "database": self.db_online, "table": self.tbu2902_ctrl_iof_parc_amor },
                    "sot": { "database": self.db_batch, "table": self.tbu2_controle_iof_parcela_amortizacao_apropriada }
                },
                **self.reforco_tabelas_operacao
            },
            self.tbu2_controle_operacao_consolidada: {
                "principais": {
                    "sor": { "database": self.db_online, "table": self.tbu2966_ctrl_oper },
                    "sot": { "database": self.db_batch, "table": self.tbu2_controle_operacao_apropriada }
                },
                **self.reforco_tabelas_operacao
            },
            self.tbu2_operacao_posicao_consolidada: {
                "principais": {
                    "sor": { "database": self.db_online, "table": self.tbu2921_oper },
                    "sot": { "database": self.db_batch, "table": self.tbu2_operacao_apropriada }
                },
                **self.reforco_tabelas_operacao
            },
            self.tbu2_parcela_operacao_consolidada: {
                "principais": {
                    "sor": { "database": self.db_online, "table": self.tbu2922_parc_oper },
                    "sot": { "database": self.db_batch, "table": self.tbu2_parcela_operacao_apropriada }
                },
                **self.reforco_tabelas_operacao
            },
            self.tbu2_plano_amortizacao_operacao_consolidada: {
                "principais": {
                    "sor": { "database": self.db_online, "table": self.tbu2923_plno_amor_oper },
                    "sot": { "database": self.db_batch, "table": self.tbu2_plano_amortizacao_operacao_apropriada }
                },
                **self.reforco_tabelas_operacao
            },
            self.tbu2_evento_posicao_operacao_consolidada: {
                "principais": {
                    "sor": {
                        "database": self.db_online,
                        "table": self.tbu2967_even_posi_oper
                    },
                    "sot": {
                        "database": self.db_batch,
                        "table": self.tbu2_evento_posicao_operacao_apropriada
                    }
                },
                "auxiliares": {
                    "sor": { "event": self.tbu2967_even_posi_oper, "posi": self.tbu2909_even_prcs_oper },
                    "sot": { "oper": self.tbu2_evento_posicao_operacao_apropriada, "event": self.tbu2_evento_processado_operacao_apropriada }
                },
                "joins_auxiliares": {
                    "sor": [ { "left": "event", "right": "posi", "on": self.key_cols_cruzamento_even, "how": "inner" } ],
                    "sot": [ { "left": "oper", "right": "event", "on": self.key_cols_cruzamento_even, "how": "inner" } ]
                },
                "chaves_principais": self.key_principal_even,
                "campos_decisao": self.key_roles_negocio,
                "col_select_aux": self.key_principal_even + self.key_roles_negocio,
                "preferencia_empate": "sor"
            },
            self.tbu2_evento_processado_operacao_consolidada: {
                "principais": {
                    "sor": { "database": self.db_online, "table": self.tbu2909_even_prcs_oper },
                    "sot": { "database": self.db_batch, "table": self.tbu2_evento_processado_operacao_apropriada }
                },
                "auxiliares": {},
                "joins_auxiliares": {},
                "chaves_principais": [],
                "campos_decisao": self.key_roles_negocio,
                "col_select_aux": self.key_principal_even + self.key_roles_negocio,
                "preferencia_empate": "sor"
            },
            # Aqui há uma substituição direta da
            self.tbu2_evento_recebido_operacao_consolidada: {
                "principais": { "sor": { "database": self.db_online, "table": self.tbu2967_even_posi_oper } },
                "auxiliares": {},
                "joins_auxiliares": {},
                "chaves_principais": [],
                "campos_decisao": [],
                "col_select_aux": [],
                "preferencia_empate": "sor"
            },
            self.tbu2_evento_processado_saldo_consolidada: {
                "principais": {
                    "sor": {
                        "database": self.db_online,
                        "table": self.tbu2911_even_prcs_sald
                    },
                    "sot": {
                        "database": self.db_batch,
                        "table": self.tbu2_evento_processado_saldo_apropriado
                    }
                },
                "auxiliares": {
                    "sor": {
                        "event": self.tbu2911_even_prcs_sald,
                        "posi": self.tbu2909_even_prcs_oper
                    },
                    "sot": {
                        "oper": self.tbu2_evento_processado_saldo_apropriado,
                        "event": self.tbu2_evento_processado_operacao_apropriada
                    }
                },
                "joins_auxiliares": {
                    "sor": [ { "left": "event", "right": "posi", "on": self.key_cols_cruzamento_even, "how": "inner" } ],
                    "sot": [ { "left": "oper", "right": "event", "on": self.key_cols_cruzamento_even, "how": "inner" } ]
                },
                "chaves_principais": self.key_principal_even,
                "campos_decisao": self.key_roles_negocio,
                "col_select_aux": self.key_principal_even + self.key_roles_negocio,
                "preferencia_empate": "sor"
            }
        }
            

