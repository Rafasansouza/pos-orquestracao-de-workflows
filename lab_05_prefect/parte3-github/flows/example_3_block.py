"""
Exemplo 3 — Blocks com usuário e senha (login na Fake Store API)

IDEIA CENTRAL
    O mesmo mecanismo do Exemplo 2, agora com DOIS Secrets: usuário e senha.
    O flow faz login na API com essas credenciais e recebe um token JWT.

ANTES DE EXECUTAR
    Crie na UI (Blocks → + → Secret):
      - "fakestore-user" com o valor  mor_2314
      - "fakestore-pass" com o valor  83r5^_   (digite; não cole)

O QUE OBSERVAR
    - Logs da run: "Token obtido: eyJhbGciOiJIUzI1..." e estado Completed.
"""

import requests
from prefect import flow, task
from prefect.blocks.system import Secret


@task
def login() -> str:
    # As duas credenciais vêm dos Blocks, não do código.
    usuario = Secret.load("fakestore-user").get()
    senha = Secret.load("fakestore-pass").get()
    resp = requests.post(
        "https://fakestoreapi.com/auth/login",
        json={"username": usuario, "password": senha},
        timeout=10,
    )
    resp.raise_for_status()
    return resp.json()["token"]


@flow(log_prints=True)
def pipeline_auth():
    token = login()
    # Mostra só o começo do token: um log não é lugar para segredo inteiro.
    print(f"Token obtido: {token[:20]}...")
    return token


if __name__ == "__main__":
    pipeline_auth()
