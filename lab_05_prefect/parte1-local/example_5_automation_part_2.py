"""
Exemplo 5 (parte 2) — flow de RELATÓRIO, disparado pela Automation

IDEIA CENTRAL
    Ninguém chama este flow diretamente: a Automation "Dispara Relatório"
    o executa quando a ingestão (parte 1) entra no estado Completed.
    Ele lê o arquivo que a ingestão gravou e imprime o relatório.

O QUE OBSERVAR
    - Na tela Runs: uma run de gerar-relatorio que você não disparou.
    - Logs: "=== RELATÓRIO ===" com a quantidade de produtos e o preço médio.
"""

import json
from pathlib import Path

from prefect import flow

# O mesmo arquivo gravado pela parte 1.
ARQUIVO = Path(__file__).parent / "dados" / "resumo_produtos.json"


@flow(log_prints=True)
def gerar_relatorio():
    resumo = json.loads(ARQUIVO.read_text())
    print(f"=== RELATÓRIO ===\nProdutos: {resumo['qtd']} | médio: R$ {resumo['preco_medio']}")


if __name__ == "__main__":
    gerar_relatorio()
