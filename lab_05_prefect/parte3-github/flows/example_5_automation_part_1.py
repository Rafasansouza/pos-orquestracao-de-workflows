"""
Exemplo 5 (parte 1) — flow de INGESTÃO, que dispara a Automation

IDEIA CENTRAL
    Este flow busca 5 produtos, calcula um resumo e o guarda numa Variable do
    Prefect chamada "resumo_produtos". Quando ele termina com sucesso
    (Completed), uma Automation criada na UI dispara sozinha o flow da parte 2
    (relatório).

    A Automation reage a um EVENTO ("ingestão completou"); ela não carrega o
    retorno deste flow. Por isso os dois flows trocam dados por um canal
    compartilhado.

    Por que não um arquivo local? Num ambiente distribuído, a ingestão e o
    relatório podem rodar em WORKERS DIFERENTES (containers diferentes), e
    cada run clona o código numa pasta temporária própria. Um arquivo gravado
    por uma run não existe para a outra. A Variable fica guardada no SERVER,
    que todos os workers enxergam. (Em produção: S3, banco de dados...)

O QUE OBSERVAR
    - Logs: "Ingestão concluída: {...}".
    - Na UI, em Variables: "resumo_produtos" com o resumo.
"""

import requests
from prefect import flow, task
from prefect.variables import Variable


@task
def buscar_produto(pid: int) -> dict:
    r = requests.get(f"https://fakestoreapi.com/products/{pid}", timeout=10)
    r.raise_for_status()
    return r.json()


@task
def consolidar(produtos: list) -> dict:
    precos = [p["price"] for p in produtos]
    return {"qtd": len(produtos), "preco_medio": round(sum(precos) / len(precos), 2)}


@flow(log_prints=True)
def ingestao_produtos():
    produtos = buscar_produto.map([1, 2, 3, 4, 5])
    resumo = consolidar(produtos)
    # Guarda o resumo no server; overwrite=True substitui o valor anterior.
    Variable.set("resumo_produtos", resumo, overwrite=True)
    print(f"Ingestão concluída: {resumo}")


if __name__ == "__main__":
    ingestao_produtos()
