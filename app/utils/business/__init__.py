"""
Business - Regras de negócio da aplicação.

Contém implementações específicas de regras de negócio:
- GestaoCarteirasConsolidada: Processador de consolidação flexível

As regras de negócio herdam de utils.core.BaseBusinessProcessor.
"""

# Importar GestaoCarteirasConsolidada se disponível
try:
    from .gestao_carteiras_consolidada import GestaoCarteirasConsolidada
    __all__ = [
        'GestaoCarteirasConsolidada'
    ]
except ImportError:
    __all__ = ['GestaoCarteirasConsolidada']
