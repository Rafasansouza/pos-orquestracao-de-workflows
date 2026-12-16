# Lab — Encontro 06: MLflow e Prefect

Rastrear, comparar, versionar e servir modelos de ML com o MLflow e, na Parte 2,
colocar o treino sob a orquestração do Prefect com um quality gate.

Dataset: Wine (scikit-learn) — 178 vinhos, 13 medidas químicas, 3 classes.

## 📄 Evidências

> **[`evidencias/Evidencias_Lab_06_MLflow_Prefect.pdf`](evidencias/Evidencias_Lab_06_MLflow_Prefect.pdf)**

Relatório com os 11 passos executados: comando, saída do terminal e captura da
interface de cada um. Os 11 passos foram concluídos com a saída esperada.

| | |
|---|---|
| Roteiro do lab | [`Lab_06_MLflow_Prefect.pdf`](Lab_06_MLflow_Prefect.pdf) |
| Logs dos terminais | `evidencias/logs/` |
| Capturas das interfaces | `evidencias/screenshots/` |

## Scripts

| Arquivo | Passo |
|---|---|
| `pipeline_ml.py` | 3 — treina 3 modelos com tracking |
| `registrar_modelo.py` | 5 — registra o melhor com o alias `@champion` |
| `validar_dados.py` | 6 — validação de dados com Pandera |
| `autolog_demo.py` | 7 — autolog |
| `MLproject` / `python_env.yaml` | 8 — MLflow Project |
| `exemplo.json` | 9 — payload de teste da API |
| `flow_treino.py` | 10 — Prefect + MLflow com quality gate |

## Rodar de novo

```powershell
.venv\Scripts\Activate.ps1
mlflow server --host 127.0.0.1 --port 5000 --backend-store-uri sqlite:///mlflow.db
```

MLflow em http://127.0.0.1:5000 · Prefect em http://127.0.0.1:4200.
Os runs e os modelos já executados continuam em `mlflow.db`, `mlartifacts/` e `prefect_home/`.
