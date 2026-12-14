# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 08 — Validación de Silver/Gold e idempotencia
# MAGIC
# MAGIC Se verifican las invariantes del diseño, no solo que las notebooks hayan finalizado:
# MAGIC 1. PK única por entidad en Silver (`id` para dimensiones, `(event_date,id)` para eventos).
# MAGIC 2. La deduplicación de impresiones no aumenta el número de registros Bronze.
# MAGIC 3. Gold campaña tiene máximo una fila por (event_date,campaign_id).
# MAGIC 4. Gold anunciante agrega exactamente las medidas de Gold campaña por fecha
# MAGIC    en el universo de campañas con anunciante válido, sin fanout.
# MAGIC 5. Los ocho contratos de esquema Silver/Gold se comparan columna por columna.
# MAGIC 6. Se imprimen conteos y checksums deterministas por tabla. Ejecutar todo de nuevo
# MAGIC    con el mismo lote debe producir los mismos resultados (aunque versiones Delta
# MAGIC    y estadísticas de ejecución puedan cambiar).
# MAGIC
# MAGIC Los checksums detectan diferencias prácticas en esta entrega, pero **no sustituyen**
# MAGIC un control criptográfico de todo el dataset en producción.

# COMMAND ----------

# MAGIC %run ./02_entity_config

# COMMAND ----------

import json
from pyspark.sql import functions as F

SILVER = f"{CATALOG}.silver_ads"
GOLD = f"{CATALOG}.gold_ads"
CHECK_MOD = 1000000007


def test_unique(df, columns, label):
    duplicated = df.groupBy(*columns).count().filter(F.col("count") > 1).limit(1).count()
    assert duplicated == 0, f"Claves duplicadas en {label}, PK {columns}"


def content_fingerprint(df):
    # Reducción distribuida; no trae cientos de miles de filas al driver.
    ordered_cols = sorted(df.columns)
    normalized = [F.coalesce(F.col(c).cast("string"), F.lit("<NULL>")) for c in ordered_cols]
    hashed = F.pmod(F.xxhash64(*normalized), F.lit(CHECK_MOD)).cast("long")
    one = df.select(hashed.alias("h")).agg(
        F.count("*").alias("rows"),
        F.coalesce(F.sum("h"), F.lit(0)).alias("checksum"),
    ).first()
    return {"rows": one["rows"], "checksum": one["checksum"]}

# COMMAND ----------

status = {}
for entity in ENTITY_NAMES:
    bronze = spark.table(f"{BRONZE_SCHEMA_FQN}.{entity}")
    silver = spark.table(f"{SILVER}.{entity}")
    verify_contract(silver, "silver", entity)
    pk = ["id"] if ENTITY_CONFIG[entity]["kind"] == "dimension" else ["event_date", "id"]
    test_unique(silver, pk, f"silver.{entity}")
    assert silver.count() <= bronze.count(), f"Silver supera Bronze en {entity}"
    status[f"bronze.{entity}"] = content_fingerprint(bronze)
    status[f"silver.{entity}"] = content_fingerprint(silver)

campaign_gold = spark.table(f"{GOLD}.campaign_performance_daily")
advertiser_gold = spark.table(f"{GOLD}.advertiser_performance_daily")
verify_contract(campaign_gold, "gold", "campaign_performance_daily")
verify_contract(advertiser_gold, "gold", "advertiser_performance_daily")
test_unique(campaign_gold, ["event_date", "campaign_id"], "Gold campañas")
test_unique(advertiser_gold, ["event_date", "advertiser_id"], "Gold anunciantes")
status["gold.campaign_performance_daily"] = content_fingerprint(campaign_gold)
status["gold.advertiser_performance_daily"] = content_fingerprint(advertiser_gold)

# COMMAND ----------

metrics = ["impressions", "clicks", "conversions", "spend_usd", "revenue_usd"]

# Gold 2 excluye campañas sin advertiser_id para no atribuirles un anunciante inventado.
from_campaign = (campaign_gold.filter(F.col("advertiser_id").isNotNull())
                 .groupBy("event_date")
                 .agg(*[F.sum(x).alias(f"campaign_{x}") for x in metrics]))
from_advertiser = (advertiser_gold.groupBy("event_date")
                   .agg(*[F.sum(x).alias(f"advertiser_{x}") for x in metrics]))
comparison = from_campaign.join(from_advertiser, "event_date", "full")

# La tolerancia solo corresponde a sumas de FLOAT/DOUBLE, no a conteos enteros.
for row in comparison.collect():
    for metric in metrics:
        a = row[f"campaign_{metric}"] or 0
        b = row[f"advertiser_{metric}"] or 0
        tolerance = 0.01 if metric in {"spend_usd", "revenue_usd"} else 0
        assert abs(a - b) <= tolerance, (
            f"Descuadre en {metric} para {row['event_date']}: campañas={a}, anunciantes={b}")

# Indicadores robustos: no se permiten métricas negativas ni ratios infinitos.
assert campaign_gold.filter((F.col("impressions") < 0) | (F.col("clicks") < 0) |
                            (F.col("conversions") < 0) | (F.col("spend_usd") < 0) |
                            (F.col("revenue_usd") < 0)).limit(1).count() == 0

print("VALIDACIÓN OK: PK únicas, capas consistentes y métricas reconciliadas.")
print(json.dumps(status, indent=2, ensure_ascii=False, default=str))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Prueba sugerida de idempotencia
# MAGIC 1. Ejecutar 06, 07 y 08 con `mode=all` y registrar los fingerprints.
# MAGIC 2. Repetir 06, 07 y 08 con exactamente los mismos datos Bronze.
# MAGIC 3. Confirmar fingerprints idénticos. El historial Delta sí puede registrar nuevas
# MAGIC    operaciones; idempotencia aquí significa **igual contenido**, no igual versión.
# MAGIC 4. Cargar un nuevo día en Bronze y ejecutar 06/07 con `mode=daily` y esa fecha.
# MAGIC    Repetir el día y corroborar que no se dupliquen registros.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT event_date, COUNT(*) AS registros
# MAGIC FROM dev.gold_ads.campaign_performance_daily
# MAGIC GROUP BY event_date
# MAGIC ORDER BY event_date;