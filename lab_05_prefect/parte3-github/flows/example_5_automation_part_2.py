"""
Exemplo 5 (parte 2) — flow de RELATÓRIO, disparado pela Automation

IDEIA CENTRAL
    Ninguém chama este flow diretamente: a Automation "Dispara Relatório"
    o executa quando a ingestão (parte 1) entra no estado Completed.
    Ele lê a Variable "resumo_produtos", que a ingestão guardou no server,
    e imprime o relatório. Pode rodar em qualquer worker: o dado está no
    server, não no disco de um container.

O QUE OBSERVAR
    - Na tela Runs: uma run de gerar-relatorio que você não disparou.
    - Logs: "=== RELATÓRIO ===" com a quantidade de produtos e o preço médio.
"""

from prefect import flow
from prefect.variables import Variable


@flow(log_prints=True)
def gerar_relatorio():
    resumo = Variable.get("resumo_produtos")
    if resumo is None:
        raise RuntimeError("A Variable 'resumo_produtos' não existe: rode a ingestão antes.")
    print(f"=== RELATÓRIO ===\nProdutos: {resumo['qtd']} | médio: R$ {resumo['preco_medio']}")


if __name__ == "__main__":
    gerar_relatorio()
