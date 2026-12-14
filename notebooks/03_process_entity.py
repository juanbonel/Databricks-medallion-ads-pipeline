# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# dependencies = [
#   "faker",
# ]
# ///
# MAGIC %md
# MAGIC # 03 — Ejecutor genérico de una entidad
# MAGIC
# MAGIC ## Responsabilidad
# MAGIC Esta notebook procesa una entidad por invocación. Recibe su nombre, fecha y seed como parámetros; resuelve la función en el generador; escribe el resultado crudo en el volumen y ejecuta `COPY INTO` sobre su tabla Bronze.
# MAGIC
# MAGIC ## Decisiones de idempotencia
# MAGIC - Las dimensiones (`advertisers`, `campaigns`, `ads`) son snapshots deterministas. Se genera un único archivo inicial por entidad; si ya existe un JSON en su directorio, no se vuelve a generar otro snapshot.
# MAGIC - Los eventos (`impressions`, `clicks`, `conversions`) se generan por día UTC. La fecha forma parte del nombre del archivo y se pasa explícitamente al generador.
# MAGIC - Se escribe un JSON por línea (JSON Lines). Esto evita serializar un array JSON gigante en memoria adicional y permite leer cada registro con `multiLine=false`.
# MAGIC - El archivo temporal se renombra a `.json` solo después de terminar la escritura; un archivo incompleto no se presenta como lote final.
# MAGIC - **Por qué no dbutils.fs.put():** el generador devuelve hasta 500.000 anuncios.
# MAGIC   `put` recibe un string completo, que habría que materializar en memoria antes
# MAGIC   de enviarlo. Elegimos streaming secuencial desde el driver hacia el archivo de
# MAGIC   volumen, con JSON Lines y renombrado final. Esta decisión minimiza el string
# MAGIC   intermedio, mantiene el formato crudo y fue probada en Serverless; no pretende
# MAGIC   ser una escritura distribuida ni la mejor alternativa para volúmenes masivos.
# MAGIC - `COPY INTO` registra los archivos ya procesados y omite los repetidos. Si la escritura fue correcta pero la carga falló, el reintento vuelve a ejecutar `COPY INTO` sobre el archivo existente.
# MAGIC - Bronze conserva los registros tal como llegan, incluidos duplicados o referencias inválidas deliberadamente presentes en el generador. La depuración pertenece a Silver.

# COMMAND ----------

# MAGIC %run ./02_entity_config

# COMMAND ----------

# MAGIC %run ./00_ads_data_generator

# COMMAND ----------

# MAGIC %md
# MAGIC ###Chequeo que esté instalado Faker como dependencia

# COMMAND ----------

from faker import Faker

fake = Faker()

print("Faker instalado correctamente")
print("Ejemplo:", fake.name())

# COMMAND ----------

import json
import os
from datetime import datetime, timedelta, timezone

# Widgets: permiten que el orquestador invoque el mismo ejecutor para cualquier entidad.
for widget_name, default_value in {
    "entity": "advertisers",
    "execution_date": "",
    "seed": str(DEFAULT_SEED),
}.items():
    if widget_name not in dbutils.widgets.getAll():
        dbutils.widgets.text(widget_name, default_value)

entity = dbutils.widgets.get("entity").strip().lower()
execution_date = dbutils.widgets.get("execution_date").strip()
seed = int(dbutils.widgets.get("seed"))

if entity not in ENTITY_CONFIG:
    raise ValueError(f"Entidad no permitida: {entity}. Opciones: {ENTITY_NAMES}")

if not execution_date:
    execution_date = (datetime.now(timezone.utc).date() - timedelta(days=1)).isoformat()

# Validar formato de fecha para evitar rutas o parámetros inesperados.
datetime.strptime(execution_date, "%Y-%m-%d")
config = ENTITY_CONFIG[entity]
generator = globals()[config["generator"]]
entity_kind = config["kind"]

entity_dir = f"{VOLUME_PATH}/{entity}"
os.makedirs(entity_dir, exist_ok=True)

# COMMAND ----------

# Determinar la ruta del lote.
if entity_kind == "dimension":
    # Snapshot: solo se crea un archivo inicial por dimensión.
    existing_json_files = [
        f.path for f in dbutils.fs.ls(entity_dir)
        if f.name.lower().endswith(".json")
    ]
    if existing_json_files:
        raw_file_path = sorted(existing_json_files)[0]
        print(f"Snapshot existente; se reutiliza: {raw_file_path}")
        data = None
    else:
        file_name = f"{entity}_{execution_date.replace('-', '')}_seed{seed}.json"
        raw_file_path = f"{entity_dir}/{file_name}"
        data = generator(seed=seed)
else:
    # Eventos: un lote determinista por entidad y fecha.
    file_name = f"{entity}_{execution_date.replace('-', '')}_seed{seed}.json"
    raw_file_path = f"{entity_dir}/{file_name}"
    data = None if os.path.exists(raw_file_path) else generator(
        start_date=execution_date,
        end_date=execution_date,
        seed=seed,
    )

# COMMAND ----------

# Persistir el resultado como JSON Lines, sin modificar los valores del generador.
if data is not None:
    if not isinstance(data, list):
        raise TypeError(f"{entity}: el generador debía devolver list[dict]")
    if data and not isinstance(data[0], dict):
        raise TypeError(f"{entity}: los elementos generados deben ser diccionarios")

    temp_path = raw_file_path + ".tmp"
    with open(temp_path, "w", encoding="utf-8") as output_file:
        for record in data:
            output_file.write(
                json.dumps(record, ensure_ascii=False, default=str) + "\n"
            )

    os.replace(temp_path, raw_file_path)
    print(f"Generated {len(data):,} records: {raw_file_path}")
else:
    print(f"No se genera otro archivo; ya existe el lote: {raw_file_path}")

# COMMAND ----------

# Carga incremental e idempotente. Los dos mergeSchema tienen propósitos distintos:
# FORMAT_OPTIONS: combina el esquema inferido entre los archivos fuente.
# COPY_OPTIONS: permite evolucionar el esquema de la tabla Delta de destino.
table_name = f"{BRONZE_SCHEMA_FQN}.{entity}"
copy_sql = f"""
COPY INTO `{CATALOG}`.`{BRONZE_SCHEMA}`.`{entity}`
FROM '{entity_dir}'
FILEFORMAT = JSON
FORMAT_OPTIONS (
    'multiLine' = 'false',
    'inferSchema' = 'true',
    'mergeSchema' = 'true'
)
COPY_OPTIONS (
    'mergeSchema' = 'true'
)
"""

copy_result = spark.sql(copy_sql)
display(copy_result)

bronze_rows = spark.table(table_name).count()
print(f"Bronze table: {table_name}")
print(f"Rows currently stored: {bronze_rows:,}")
print(f"Landing directory: {entity_dir}")

# Devuelve un resumen al orquestador.
dbutils.notebook.exit(json.dumps({
    "entity": entity,
    "kind": entity_kind,
    "raw_file": raw_file_path,
    "table": table_name,
    "rows_in_table": bronze_rows,
}))