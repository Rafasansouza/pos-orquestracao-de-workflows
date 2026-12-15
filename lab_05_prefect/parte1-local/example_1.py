"""
Exemplo 1 — o primeiro flow: task → task

IDEIA CENTRAL
    No Prefect, um pipeline é uma função Python comum com o decorator @flow.
    Cada etapa é uma função com @task. Não existe DAG para montar à parte:
    a ordem de execução é a ordem em que as funções são chamadas.

    Compare com o Airflow:
      - Airflow: @dag / @task, e os dados passam entre tasks por XCom.
      - Prefect: @flow / @task, e o dado passa pelo próprio "return".

O QUE OBSERVAR
    - No terminal: "Task run 'fetch_data' ... Completed" e "Processados: 7 registros".
    - Na UI (http://127.0.0.1:4200/runs): a flow run "meu-pipeline" com as duas task runs.
"""

from prefect import flow, task


@task
def fetch_data(url):
    # O import fica dentro da task: só é carregado quando a task executa.
    import requests

    # Busca UM produto da Fake Store API e devolve o JSON como dicionário.
    return requests.get(url).json()


@task
def process_data(dados):
    # "dados" é o dicionário de um produto; len() conta quantos campos ele tem
    # (id, title, price, description, category, image, rating = 7).
    return len(dados)


# log_prints=True: tudo o que for impresso com print() aparece também nos logs da UI.
@flow(log_prints=True)
def meu_pipeline():
    # O retorno de uma task vira o argumento da próxima: sem XCom, sem canal extra.
    dados = fetch_data("https://fakestoreapi.com/products/1")
    resultado = process_data(dados)
    print(f"Processados: {resultado} registros")


if __name__ == "__main__":
    # Executa o flow uma vez, direto no terminal (python example_1.py).
    meu_pipeline()

    # Alternativa: .serve() registra um deployment com agendamento e fica
    # escutando runs neste mesmo processo, sem work pool e sem worker.
    # meu_pipeline.serve(
    #     name="meu-deployment",
    #     cron="1 * * * *",
    #     tags=["exemplo_1"],
    # )
