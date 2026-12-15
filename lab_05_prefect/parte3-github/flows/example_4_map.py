"""
Exemplo 4 — .map(): fan-out e fan-in

IDEIA CENTRAL
    .map() cria UMA task run para cada item da lista (fan-out). As task runs
    executam de forma concorrente (em threads), o que é ótimo para chamadas de
    API. Depois, uma única task recebe todos os resultados e os reduz a um só
    (fan-in). É o equivalente ao .expand() do Airflow.

    .map() NÃO devolve os produtos: devolve uma lista de "futures"
    (PrefectFuture), como senhas de pedido de resultados que ainda vão chegar.
    O flow segue em frente enquanto as tasks rodam. Quando os futures são
    passados para a próxima task, o Prefect espera cada um ficar pronto e
    entrega à task o VALOR, não o future. Para pegar um valor no próprio flow,
    use futuro.result(), que espera a task terminar.

O QUE OBSERVAR
    - Detalhe da run na UI: 5 task runs de buscar_produto, 5 de extrair_preco
      e 1 de consolidar.
    - Logs: o dicionário com qtd_produtos, preco_total, preco_medio e mais_caro.
"""

import requests
from prefect import flow, task


@task
def buscar_produto(produto_id: int) -> dict:
    resp = requests.get(f"https://fakestoreapi.com/products/{produto_id}", timeout=10)
    resp.raise_for_status()
    return resp.json()


@task
def extrair_preco(produto: dict) -> float:
    return produto["price"]


@task
def consolidar(precos: list) -> dict:
    # FAN-IN: recebe a lista inteira e reduz a um resultado
    return {
        "qtd_produtos": len(precos),
        "preco_total": round(sum(precos), 2),
        "preco_medio": round(sum(precos) / len(precos), 2),
        "mais_caro": max(precos),
    }


@flow(log_prints=True)
def pipeline_precos():
    ids = [1, 2, 3, 4, 5]

    # FAN-OUT: uma task run por produto, executadas ao mesmo tempo
    produtos = buscar_produto.map(ids)

    # FAN-OUT: uma task run por produto recebido
    precos = extrair_preco.map(produtos)

    # FAN-IN: uma task só, que recebe TODOS os preços de uma vez
    resumo = consolidar(precos)

    print(resumo)
    return resumo


if __name__ == "__main__":
    pipeline_precos()
