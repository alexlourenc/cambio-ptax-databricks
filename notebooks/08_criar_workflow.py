# Databricks notebook source
# MAGIC %md
# MAGIC # 08. Criação do Workflow
# MAGIC Cria (ou atualiza) o Job pelo SDK do Databricks. Rodar **uma vez**, depois do setup.
# MAGIC
# MAGIC `ingestao → bronze → silver → gold → qualidade → delta_governanca`
# MAGIC
# MAGIC - Os parâmetros do Job chegam aos widgets de mesmo nome em todas as tarefas.
# MAGIC - A Bronze recebe da ingestão o `id_execucao`, por *task value*.
# MAGIC - A ingestão tenta de novo em caso de falha, porque depende da internet.
# MAGIC - O agendamento diário é criado pausado.

# COMMAND ----------

import json
import os

from databricks.sdk import WorkspaceClient
from databricks.sdk.service import jobs

NOME = "cambio_ptax_medalhao"
contexto = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
PASTA = os.path.dirname(contexto.notebookPath().get())
print(PASTA)

# COMMAND ----------

def tarefa(chave, notebook, depende_de=None, **extras):
    parametros = extras.pop("parametros", None)
    return jobs.Task(
        task_key=chave,
        notebook_task=jobs.NotebookTask(notebook_path=f"{PASTA}/{notebook}", base_parameters=parametros),
        depends_on=[jobs.TaskDependency(task_key=depende_de)] if depende_de else None,
        **extras,
    )


configuracao = dict(
    name=NOME,
    max_concurrent_runs=1,
    parameters=[
        jobs.JobParameterDefinition(name=nome, default=padrao)
        for nome, padrao in {
            "catalogo": "cambio",
            "modo_carga": "incremental",
            "data_inicio": "2024-01-01",
            "data_referencia": "",
            "janela_dias": "7",
            "moedas": "",
        }.items()
    ],
    tasks=[
        tarefa("ingestao", "01_ingestao_landing", max_retries=2, min_retry_interval_millis=60000),
        tarefa("bronze", "02_bronze", "ingestao", parametros={"id_execucao": "{{tasks.ingestao.values.id_execucao}}"}),
        tarefa("silver", "03_silver", "bronze"),
        tarefa("gold", "04_gold", "silver"),
        tarefa("qualidade", "05_qualidade", "gold"),
        tarefa("delta_governanca", "06_delta_governanca", "qualidade"),
    ],
    schedule=jobs.CronSchedule(
        quartz_cron_expression="0 0 20 ? * MON-FRI",
        timezone_id="America/Sao_Paulo",
        pause_status=jobs.PauseStatus.PAUSED,
    ),
)

# COMMAND ----------

w = WorkspaceClient()
existente = next(iter(w.jobs.list(name=NOME)), None)
if existente:
    w.jobs.reset(job_id=existente.job_id, new_settings=jobs.JobSettings(**configuracao))
    job_id = existente.job_id
    print(f"Job {job_id} atualizado")
else:
    job_id = w.jobs.create(**configuracao).job_id
    print(f"Job {job_id} criado")

# COMMAND ----------

# MAGIC %md ## Configuração exportada
# MAGIC Copiar esta saída para `workflow/job_cambio_ptax.json` é uma das evidências da entrega.

# COMMAND ----------

print(json.dumps(w.jobs.get(job_id).settings.as_dict(), indent=2, ensure_ascii=False))
