# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 06 — Bronze → Silver: limpieza homogénea e idempotente
# MAGIC
# MAGIC **Se eligen las 6 entidades** para que sea posible seguir el embudo
# MAGIC advertiser → campaign → ad → impression → click → conversion sin perder información.
# MAGIC
# MAGIC ## Política de calidad y nulos
# MAGIC - **PK `id`:** se convierte a BIGINT. Se excluyen filas con clave primaria ausente/no positiva.
# MAGIC - **Duplicados:** dimensiones por `id`, eventos por `(event_date, id)`; desempate
# MAGIC   determinista por timestamp descendente y hash del registro. Un evento no se deduplica solo por `id`
# MAGIC   porque el generador reinicia los IDs diariamente.
# MAGIC - **FKs:** se convierten a BIGINT y se mantienen si no resuelven; no se inventan relaciones.
# MAGIC   Las referencias huérfanas se cuantifican al construir Gold y se excluyen de KPIs enlazados.
# MAGIC - **Nombres:** se recortan espacios; nombres vacíos se marcan como `Unknown ...`.
# MAGIC - **País:** se normaliza a mayúsculas, se usa `ZZ` solo cuando falta (valor centinela documentado).
# MAGIC - **URLs:** se agrega `https://` solo a sitios sin protocolo; URL de creatividad ausente queda NULL
# MAGIC   y se agrega `has_creative`, en vez de inventar una URL.
# MAGIC - **Presupuesto:** los ceros o negativos se convierten a NULL y `budget_valid=false`;
# MAGIC   no se sustituyen por un presupuesto ficticio.
# MAGIC - **Costos/ingresos:** los negativos se convierten en NULL; cero se conserva si es válido.
# MAGIC - **Tiempo:** `timestamp` de origen se convierte a TIMESTAMP UTC y `event_date` DATE;
# MAGIC   filas con timestamp inválido se excluyen, porque no pueden asignarse a un día.
# MAGIC
# MAGIC ## Idempotencia e incrementalidad
# MAGIC Se utiliza `MERGE INTO` con PK de negocio: repetir una misma corrida no inserta duplicados.
# MAGIC `mode=all` sirve para el backfill inicial. `mode=daily` filtra solamente eventos del día
# MAGIC especificado (`execution_date`) y los actualiza mediante MERGE. Las dimensiones, que el
# MAGIC generador entrega como snapshots estáticos, se reconcilian por PK en cada ejecución.
# MAGIC El widget `entity` admite una entidad o `all` (uso manual). El Job usa un **For each**
# MAGIC para pasar una entidad por invocación; concurrency=1 evita writes simultáneas.
# MAGIC Las tablas se crean ANTES mediante `05_setup_silver_gold`: sin inferencia ni mergeSchema.
# MAGIC No se almacena una columna `processed_at` variable en Silver: los resultados deben ser
# MAGIC iguales ante reejecuciones con el mismo origen. El timestamp de ejecución solo se imprime.
# MAGIC
# MAGIC **Límite del origen:** Bronze no conserva el nombre del archivo de evento. Además, el
# MAGIC generador permite timestamp exactamente en medianoche del día siguiente. Por ello,
# MAGIC `event_date` se aproxima con fecha del timestamp; el próximo refinamiento recomendado es
# MAGIC conservar `source_file`/`batch_date` desde la ingesta para una clave de lote inequívoca.

# COMMAND ----------

# MAGIC %run ./02_entity_config

# COMMAND ----------

from datetime import datetime, timedelta, timezone
import json
from delta.tables import DeltaTable
from pyspark.sql import functions as F, Window

SILVER_FQN = f"{CATALOG}.silver_ads"

for name, value in {"mode": "all", "execution_date": "", "entity": "all"}.items():
    if name not in dbutils.widgets.getAll():
        dbutils.widgets.text(name, value)

mode = dbutils.widgets.get("mode").strip().lower() or "all"
selected_entity = dbutils.widgets.get("entity").strip().lower() or "all"
if selected_entity != "all" and selected_entity not in ENTITY_NAMES:
    raise ValueError(f"Entity inválida: {selected_entity}. Opciones: all, {ENTITY_NAMES}")
entities_to_process = ENTITY_NAMES if selected_entity == "all" else [selected_entity]
if mode not in {"all", "daily"}:
    raise ValueError("mode debe ser all (backfill) o daily (incremental)")
execution_date = dbutils.widgets.get("execution_date").strip()
if mode == "daily" and not execution_date:
    execution_date = (datetime.now(timezone.utc).date() - timedelta(days=1)).isoformat()
if execution_date:
    datetime.strptime(execution_date, "%Y-%m-%d")

spark.conf.set("spark.sql.session.timeZone", "UTC")
print("Execution timestamp UTC:", datetime.now(timezone.utc).isoformat())
print("Mode:", mode, "execution_date:", execution_date or "todos los días",
      "entity:", selected_entity)

# COMMAND ----------

def clean_text(name, missing=None):
    text_col = F.trim(F.col(name).cast("string"))
    result = F.when(text_col.isNotNull() & (F.length(text_col) > 0), text_col)
    return result.otherwise(F.lit(missing).cast("string"))


def valid_amount(name, sql_type, allow_zero=True):
    value = F.col(name).cast(sql_type)
    return F.when(value >= F.lit(0 if allow_zero else 0.000001), value).otherwise(
        F.lit(None).cast(sql_type)
    )


def dedup_by_key(df, key_cols, ts_col=None):
    # Row hash ensures stable tie-breaking for conflicting records with same PK and timestamp.
    payload = F.to_json(F.struct(*[F.col(c) for c in df.columns]))
    prepared = df.withColumn("_row_hash", F.sha2(payload, 256))
    ordering = []
    if ts_col:
        ordering.append(F.col(ts_col).desc_nulls_last())
    ordering.append(F.col("_row_hash").desc())
    window = Window.partitionBy(*key_cols).orderBy(*ordering)
    return (prepared.withColumn("_rn", F.row_number().over(window))
            .filter(F.col("_rn") == 1).drop("_rn", "_row_hash"))


def upsert(df, destination, keys):
    # MERGE no admite múltiples filas del source para una misma PK; dedup se realiza antes.
    if not spark.catalog.tableExists(destination):
        raise RuntimeError(
            f"La tabla {destination} no existe. Ejecutar 05_setup_silver_gold primero."
        )
    entity_name = destination.split(".")[-1]
    verify_contract(df, "silver", entity_name)
    verify_contract(spark.table(destination), "silver", entity_name)
    predicate = " AND ".join(f"t.`{key}` = s.`{key}`" for key in keys)
    (DeltaTable.forName(spark, destination).alias("t")
     .merge(df.alias("s"), predicate)
     .whenMatchedUpdateAll()
     .whenNotMatchedInsertAll()
     .execute())

# COMMAND ----------


def transform_entity(entity):
    raw = spark.table(f"{BRONZE_SCHEMA_FQN}.{entity}")
    if entity == "advertisers":
        website = clean_text("website")
        normalized_website = (F.when(website.isNull(), F.lit(None).cast("string"))
                              .when(website.rlike("(?i)^https?://"), website)
                              .otherwise(F.concat(F.lit("https://"), website)))
        df = raw.select(
            F.col("id").cast("long").alias("id"),
            clean_text("advertiser_name", "Unknown advertiser").alias("advertiser_name"),
            clean_text("industry", "Unknown").alias("industry"),
            normalized_website.alias("website"),
            F.upper(clean_text("country", "ZZ")).alias("country"),
        )
    elif entity == "campaigns":
        budget = valid_amount("daily_budget_usd", "decimal(18,2)", allow_zero=False)
        df = raw.select(
            F.col("id").cast("long").alias("id"),
            F.col("advertiser_id").cast("long").alias("advertiser_id"),
            clean_text("campaign_name", "Unknown campaign").alias("campaign_name"),
            clean_text("channel", "Unknown").alias("channel"),
            clean_text("objective", "Unknown").alias("objective"),
            budget.alias("daily_budget_usd"),
            budget.isNotNull().alias("budget_valid"),
        )
    elif entity == "ads":
        url = clean_text("creative_url")
        df = raw.select(
            F.col("id").cast("long").alias("id"),
            F.col("campaign_id").cast("long").alias("campaign_id"),
            clean_text("format", "Unknown").alias("format"),
            url.alias("creative_url"),
            url.isNotNull().alias("has_creative"),
        )
    elif entity == "impressions":
        df = raw.select(
            F.col("id").cast("long").alias("id"),
            F.col("ad_id").cast("long").alias("ad_id"),
            F.to_timestamp(F.col("timestamp")).alias("event_ts"),
            F.upper(clean_text("country", "ZZ")).alias("country"),
            valid_amount("cost_usd", "decimal(18,6)").alias("cost_usd"),
        )
    elif entity == "clicks":
        df = raw.select(
            F.col("id").cast("long").alias("id"),
            F.col("impression_id").cast("long").alias("impression_id"),
            F.to_timestamp(F.col("timestamp")).alias("event_ts"),
            valid_amount("cost_usd", "decimal(18,6)").alias("cost_usd"),
        )
    elif entity == "conversions":
        df = raw.select(
            F.col("id").cast("long").alias("id"),
            F.col("click_id").cast("long").alias("click_id"),
            F.to_timestamp(F.col("timestamp")).alias("event_ts"),
            valid_amount("value_usd", "decimal(18,2)").alias("value_usd"),
        )
    else:
        raise ValueError(f"Entidad no configurada: {entity}")

    # Una misma política de PK y de duplicados para las seis entidades.
    df = df.filter(F.col("id").isNotNull() & (F.col("id") > 0))
    is_event = ENTITY_CONFIG[entity]["kind"] == "event"
    if is_event:
        df = df.filter(F.col("event_ts").isNotNull())
        df = df.withColumn("event_date", F.to_date("event_ts"))
        if mode == "daily":
            df = df.filter(F.col("event_date") == F.lit(execution_date).cast("date"))
        keys = ["event_date", "id"]
    else:
        keys = ["id"]

    cleaned = dedup_by_key(df, keys, ts_col="event_ts" if is_event else None)
    return cleaned, keys

# COMMAND ----------

results = []
for entity in entities_to_process:
    cleaned, keys = transform_entity(entity)
    destination = f"{SILVER_FQN}.{entity}"
    # Un identificador de evento no es global entre fechas; por eso se usa clave compuesta.
    upsert(cleaned, destination, keys)
    count = spark.table(destination).count()
    results.append({"entity": entity, "silver_table": destination, "rows": count, "keys": keys})
    print(f"Silver ready: {destination} -> {count:,} rows (PK: {keys})")

# COMMAND ----------

print(json.dumps({"mode": mode, "execution_date": execution_date,
                  "selected_entity": selected_entity, "tables": results},
                 indent=2, ensure_ascii=False))

# COMMAND ----------

# MAGIC %md
# MAGIC La comprobación integral (claves, tablas, métricas, checksums) corresponde
# MAGIC a `08_validate_medallion`, una sola vez después de completar las 6 iteraciones.
# MAGIC No se repiten consultas de todas las tablas dentro del bucle del Job.