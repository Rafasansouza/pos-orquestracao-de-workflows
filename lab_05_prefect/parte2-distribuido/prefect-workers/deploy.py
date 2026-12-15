"""
deploy.py (Parte 2) — registra o deployment "clima-imagem" no pool "encontro-05".

Roda DENTRO da imagem do worker:

    docker compose -f docker-compose.worker.yml run --rm prefect-worker python deploy.py

Assim, o caminho do código que fica registrado (/opt/prefect) é o mesmo que os
workers enxergam quando executam: deploy e workers usam a MESMA imagem.

Na Parte 3, o source deixa de ser uma pasta da imagem e passa a ser o seu
repositório no GitHub.
"""

from pathlib import Path

from prefect import flow

if __name__ == "__main__":
    flow.from_source(
        source=str(Path(__file__).parent),          # /opt/prefect, dentro da imagem
        entrypoint="flows/clima.py:analise_clima_multiplas_cidades",
    ).deploy(
        name="clima-imagem",
        work_pool_name="encontro-05",
        cron="0 8 * * *",                           # todo dia às 08:00
        tags=["encontro05", "parte2"],
    )
    print("Deployment 'analise-clima/clima-imagem' registrado no pool 'encontro-05'.")
    print("Veja na UI: http://localhost:4200/deployments")
