"""
deploy.py — registra os deployments com o código vindo do SEU repositório Git.

Roda no HOST (com o .venv ativo), não dentro da imagem:

    python deploy.py

O endereço do repositório vem da variável GITHUB_REPO do arquivo .env desta
pasta (ou de uma variável de ambiente com o mesmo nome, que tem prioridade).

Atenção: o from_source CLONA o repositório já neste momento, para encontrar a
função do flow. Por isso o repositório precisa existir e estar atualizado
(git push) antes de rodar este script. Depois, cada worker clona de novo a
cada run.

Rodar de novo este script só ATUALIZA os deployments que já existem.
"""

import os
import sys
from pathlib import Path

from prefect import flow


def ler_do_env(caminho: Path, chave: str) -> str:
    """Lê UMA variável do arquivo .env (aqui, o GITHUB_REPO)."""
    if not caminho.exists():
        return ""
    for linha in caminho.read_text(encoding="utf-8").splitlines():
        linha = linha.strip()
        if linha.startswith(chave + "="):
            return linha.split("=", 1)[1].strip().strip('"').strip("'")
    return ""


# Variável de ambiente tem prioridade; senão, o valor do .env desta pasta.
GITHUB_REPO = os.environ.get("GITHUB_REPO") or ler_do_env(Path(__file__).parent / ".env", "GITHUB_REPO")

if __name__ == "__main__":
    if not GITHUB_REPO or "SEU-USUARIO" in GITHUB_REPO:
        sys.exit(
            "ERRO: defina GITHUB_REPO no arquivo .env com o endereço do SEU repositório.\n"
            "Exemplo: GITHUB_REPO=https://github.com/seu-usuario/prefect-encontro05.git"
        )

    # Deployment 1 — o primeiro flow (task → task)
    flow.from_source(
        source=GITHUB_REPO,
        entrypoint="flows/example_1.py:meu_pipeline",
    ).deploy(
        name="pipeline-github",
        work_pool_name="encontro-05",
        cron="0 20 * * *",          # todo dia às 20:00
        tags=["encontro05"],
    )

    # Deployment 2 — clima de várias cidades (usado para ver a distribuição)
    flow.from_source(
        source=GITHUB_REPO,
        entrypoint="flows/clima.py:analise_clima_multiplas_cidades",
    ).deploy(
        name="clima-github",
        work_pool_name="encontro-05",
        cron="0 8 * * *",           # todo dia às 08:00
        tags=["encontro05"],
    )

    # ── A Atividade 04 acrescenta aqui os deployments dos exemplos 2 a 5 ──

    print(f"Deployments registrados. O código vem de {GITHUB_REPO}")
    print("Veja na UI: http://localhost:4200/deployments")
