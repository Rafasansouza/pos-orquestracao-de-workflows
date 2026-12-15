"""
Exemplo 5 (parte 1) — flow de INGESTÃO, que dispara a Automation

IDEIA CENTRAL
    Este flow busca 5 produtos, calcula um resumo e grava o resultado em
    dados/resumo_produtos.json. Quando ele termina com sucesso (Completed),
    uma Automation criada na UI dispara sozinha o flow da parte 2 (relatório).

    A Automation reage a um EVENTO ("ingestão completou"); ela não carrega o
    retorno deste flow. Por isso os dois flows trocam dados por um arquivo
    (em produção seria um Block, S3, banco de dados...).

O QUE OBSERVAR
    - Logs: "Ingestão concluída: {...}".
    - O arquivo dados/resumo_produtos.json criado na pasta do projeto.
"""

import json
from pathlib import Path

import requests
from prefect import flow, task

# Caminho do arquivo compartilhado com a parte 2 (pasta "dados" do projeto).
PASTA = Path(__file__).parent / "dados"
PASTA.mkdir(exist_ok=True)
ARQUIVO = PASTA / "resumo_produtos.json"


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
    # Grava o resumo para o flow de relatório ler depois.
    ARQUIVO.write_text(json.dumps(resumo, ensure_ascii=False))
    print(f"Ingestão concluída: {resumo}")


if __name__ == "__main__":
    ingestao_produtos()
