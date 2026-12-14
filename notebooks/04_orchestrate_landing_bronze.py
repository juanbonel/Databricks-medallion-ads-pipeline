# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 04 — Orquestador Landing → Bronze
# MAGIC
# MAGIC ## Responsabilidad
# MAGIC Esta notebook no implementa la lógica de generación ni de carga: centraliza los parámetros de ejecución y delega cada entidad a `03_process_entity`.
# MAGIC
# MAGIC ## Decisiones de diseño
# MAGIC - La definición de entidades se mantiene en `02_entity_config`; agregar una entidad no exige duplicar código en el orquestador.
# MAGIC - La ejecución es secuencial para controlar el uso de recursos y simplificar el seguimiento en Free Edition.
# MAGIC - El orquestador pasa entidad, fecha y seed mediante widgets. El ejecutor es el mismo para las seis entidades.
# MAGIC - Por defecto, los eventos corresponden a ayer en UTC, tal como establece el generador. Se puede indicar otra fecha para reprocesar/backfillear un día específico.
# MAGIC - La preparación de objetos se ejecuta antes como tarea separada del Job (`01_setup_bronze`).

# COMMAND ----------

# MAGIC %run ./02_entity_config

# COMMAND ----------

current_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()

print("Ruta de la notebook:")
print(current_path)

print("\nRuta de la carpeta del proyecto:")
print(current_path.rsplit("/", 1)[0])

# COMMAND ----------

from datetime import datetime, timedelta, timezone
import json

# Parámetros que puede enviar el Job o completar el usuario al ejecutar manualmente.
default_execution_date = (
    datetime.now(timezone.utc).date() - timedelta(days=1)
).isoformat()

for widget_name, default_value in {
    # Empty means yesterday UTC; this avoids a stale hard-coded execution date.
    "execution_date": "",
    "seed": str(DEFAULT_SEED),
    "project_workspace_path": "/trabajo_integrador",
}.items():
    if widget_name not in dbutils.widgets.getAll():
        dbutils.widgets.text(widget_name, default_value)

execution_date = dbutils.widgets.get("execution_date").strip() or default_execution_date
seed = int(dbutils.widgets.get("seed"))
project_workspace_path = dbutils.widgets.get("project_workspace_path").strip().rstrip("/")

datetime.strptime(execution_date, "%Y-%m-%d")

if not project_workspace_path.startswith("/"):
    raise ValueError(
        "Completá el widget project_workspace_path con la ruta absoluta de "
        "la carpeta Trabajo_Integrador en Workspace (por ejemplo "
        "/Users/tu_usuario/Trabajo_Integrador; sin el prefijo /Workspace)."
    )

process_notebook_path = f"{project_workspace_path}/03_process_entity"
print("Worker notebook:", process_notebook_path)
print("Execution date (UTC):", execution_date)
print("Seed:", seed)
print("Entities:", ENTITY_NAMES)

# COMMAND ----------

# Una única lógica de ejecución para todas las entidades.
run_results = []

for entity in ENTITY_NAMES:
    print(f"\n=== Processing {entity} ===")
    result = dbutils.notebook.run(
        process_notebook_path,
        timeout_seconds=0,
        arguments={
            "entity": entity,
            "execution_date": execution_date,
            "seed": str(seed),
        },
    )
    parsed_result = json.loads(result)
    run_results.append(parsed_result)
    print(parsed_result)

# COMMAND ----------

# Validar los conteos finales antes de devolver el resultado al Job.
table_counts = {
    entity: spark.table(f"{BRONZE_SCHEMA_FQN}.{entity}").count()
    for entity in ENTITY_NAMES
}

summary = {
    "execution_date": execution_date,
    "seed": seed,
    "entities_processed": len(run_results),
    "table_counts": table_counts,
    "results": run_results,
}

print(json.dumps(summary, indent=2, ensure_ascii=False))
# notebook.exit termina la notebook; por eso se ejecuta después de todas las validaciones.
dbutils.notebook.exit(json.dumps(summary, ensure_ascii=False))