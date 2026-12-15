from prefect import flow

if __name__ == "__main__":
    # Exemplo 1 — flow básico: task → task
    flow.from_source(
        source=".",
        entrypoint="example_1.py:meu_pipeline",
    ).deploy(
        name="exemplo-local",
        work_pool_name="encontro-05",
        cron="0 20 * * *", # todo dia às 20:00
    )