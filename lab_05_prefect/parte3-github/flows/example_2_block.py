"""
Exemplo 2 — Block do tipo Secret com uma API key (OpenWeatherMap)

IDEIA CENTRAL
    Nenhuma credencial fica escrita no código. A chave é guardada no Prefect
    como um Block "Secret" chamado "api-key-clima" e o flow a carrega pelo NOME.
    Se a chave mudar, atualiza-se o Block uma vez e todos os flows passam a
    usar o valor novo, sem alterar nenhum .py.

ANTES DE EXECUTAR
    Crie na UI (Blocks → + → Secret) o Block "api-key-clima" com a sua API key
    do OpenWeatherMap. Uma chave nova pode levar até 2 horas para ser ativada:
    antes disso a API responde 401 Unauthorized.

O QUE OBSERVAR
    - Logs da run: "Temperatura: 297.15" (em Kelvin) se a chave já estiver ativa,
      ou "OpenWeatherMap respondeu 401: Invalid API key...", erro que vem da API
      externa e não do Prefect.
"""

import requests
from prefect import flow, task
from prefect.blocks.system import Secret


@task
def buscar_clima(cidade: str) -> dict:
    # Carrega o valor do Block pelo nome, em tempo de execução.
    api_key = Secret.load("api-key-clima").get()
    resp = requests.get(
        "https://api.openweathermap.org/data/2.5/weather",
        params={"q": cidade, "appid": api_key},
        timeout=10,
    )
    if not resp.ok:
        # Não usamos resp.raise_for_status(): a mensagem dele inclui a URL
        # completa, com a API key, e ela apareceria nos logs da UI.
        # Aqui a task falha com uma mensagem sem a chave.
        raise RuntimeError(
            f"OpenWeatherMap respondeu {resp.status_code}: "
            f"{resp.json().get('message', resp.reason)}"
        )
    return resp.json()


# log_prints=True: tudo o que for impresso com print() aparece nos logs da UI.
@flow(log_prints=True)
def pipeline_clima():
    dados = buscar_clima("Belo Horizonte")
    print(f"Temperatura: {dados['main']['temp']}")
    return dados


if __name__ == "__main__":
    pipeline_clima()
