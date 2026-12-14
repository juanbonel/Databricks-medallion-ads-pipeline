# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 07 — Silver → Gold: dos preguntas de negocio
# MAGIC
# MAGIC ## Pregunta 1: ¿Qué campañas y canales obtienen mayor eficiencia publicitaria por día?
# MAGIC **Salida:** `dev.gold_ads.campaign_performance_daily`.
# MAGIC Se vinculan impressions → ads → campaigns → advertisers; clicks se vincula por
# MAGIC `(event_date, impression_id)` y conversions por `(event_date, click_id)`.
# MAGIC Las métricas incluyen impresiones, clics, conversiones, gasto, ingresos, CTR, CVR,
# MAGIC CPA, CPM, ROAS y ranking de campañas dentro de cada canal/día.
# MAGIC
# MAGIC **Decisión anti-fanout:** una impresión puede tener varios clicks y un click varias
# MAGIC conversions. Se agregan por separado impresiones, clicks y conversions a
# MAGIC `(event_date, campaign_id)` **antes** de combinar los agregados, evitando multiplicar
# MAGIC impresiones y gastos en joins uno-a-muchos. Los eventos huérfanos se conservan en
# MAGIC Silver, se cuantifican aquí y no se atribuyen a una campaña inventada.
# MAGIC
# MAGIC Fórmulas (NULL si denominador=0): CTR%=100*clicks/impressions;
# MAGIC CVR%=100*conversions/clicks; CPA=gasto/conversions;
# MAGIC CPM=1000*gasto/impressions; ROAS=ingresos/gasto.
# MAGIC Revenue procede de `value_usd` en conversions; no se infiere ingreso por click.
# MAGIC
# MAGIC ## Pregunta 2: ¿Qué anunciantes de cada industria tienen mayor retorno y cómo evoluciona?
# MAGIC **Salida:** `dev.gold_ads.advertiser_performance_daily`.
# MAGIC Se reutiliza el agregado fiable por campaña de la Pregunta 1, ya derivado de las seis
# MAGIC tablas Silver, para no duplicar joins y definiciones. Se agrega por anunciante/día,
# MAGIC recalcula ROAS como **ratio de sumas** (no promedio de ROAS de campañas) e incluye
# MAGIC ranking por industria, ROAS previo observado y gasto/ingresos acumulados.
# MAGIC `LAG` toma el día **observado** previo, no siempre el día calendario anterior.
# MAGIC
# MAGIC ## Idempotencia/incrementalidad
# MAGIC `mode=all`: reconstruye Gold 1 en forma completa desde Silver con INSERT OVERWRITE
# MAGIC sobre una tabla PREEXISTENTE; `mode=daily`: reemplaza **solo la fecha solicitada**
# MAGIC en Gold 1 con `replaceWhere` sin evolución de esquema. Gold 2 se reconstruye
# MAGIC mediante INSERT OVERWRITE sobre su tabla preexistente y el historial de Gold 1,
# MAGIC para mantener correctos LAG y acumulados ante backfills.
# MAGIC `05_setup_silver_gold` fija los contratos; no usamos `overwriteSchema`, ni
# MAGIC creamos tablas implícitamente al escribir. No se almacenan timestamps variables.
# MAGIC
# MAGIC ## Limitaciones del generador
# MAGIC Los IDs de eventos se reinician diariamente, Bronze no conserva batch_date y los
# MAGIC timestamps de impressions/clicks/conversions se generan independientemente. Los joins
# MAGIC son relaciones lógicas por ID+fecha, NO pruebas de orden temporal o atribución causal.

# COMMAND ----------

# MAGIC %run ./02_entity_config

# COMMAND ----------

from datetime import datetime, timedelta, timezone
import json
from pyspark.sql import functions as F, Window

SILVER = f"{CATALOG}.silver_ads"
GOLD = f"{CATALOG}.gold_ads"
spark.conf.set("spark.sql.session.timeZone", "UTC")

for name, value in {"mode": "all", "execution_date": ""}.items():
    if name not in dbutils.widgets.getAll():
        dbutils.widgets.text(name, value)

mode = dbutils.widgets.get("mode").strip().lower() or "all"
if mode not in {"all", "daily"}:
    raise ValueError("mode debe ser all o daily")
execution_date = dbutils.widgets.get("execution_date").strip()
if mode == "daily" and not execution_date:
    execution_date = (datetime.now(timezone.utc).date() - timedelta(days=1)).isoformat()
if execution_date:
    datetime.strptime(execution_date, "%Y-%m-%d")
print("Gold mode:", mode, "execution_date:", execution_date or "todos los días")

# COMMAND ----------

advertisers = spark.table(f"{SILVER}.advertisers")
campaigns = spark.table(f"{SILVER}.campaigns")
ads = spark.table(f"{SILVER}.ads")
impressions = spark.table(f"{SILVER}.impressions")
clicks = spark.table(f"{SILVER}.clicks")
conversions = spark.table(f"{SILVER}.conversions")

if mode == "daily":
    day = F.lit(execution_date).cast("date")
    impressions = impressions.filter(F.col("event_date") == day)
    clicks = clicks.filter(F.col("event_date") == day)
    conversions = conversions.filter(F.col("event_date") == day)

# COMMAND ----------

# Las dimensiones son únicas por id, las tablas de eventos por (event_date, id).
# Estos controles fallan temprano si alguien cambia la política de deduplicación en Silver.
for name, frame, keys in [
    ("advertisers", advertisers, ["id"]),
    ("campaigns", campaigns, ["id"]),
    ("ads", ads, ["id"]),
    ("impressions", impressions, ["event_date", "id"]),
    ("clicks", clicks, ["event_date", "id"]),
    ("conversions", conversions, ["event_date", "id"]),
]:
    has_duplicates = frame.groupBy(*keys).count().filter("count > 1").limit(1).count() > 0
    if has_duplicates:
        raise ValueError(f"PK duplicada en {name}: {keys}")

# COMMAND ----------

# Asignar cada impresión a una campaña, sin replicar filas.
ads_lookup = ads.select(
    F.col("id").alias("lookup_ad_id"),
    F.col("campaign_id").alias("campaign_id"),
)
impression_detail = (
    impressions.alias("i")
    .join(ads_lookup.alias("a"),
          F.col("i.ad_id") == F.col("a.lookup_ad_id"), "left")
    .select(
        F.col("i.event_date").alias("event_date"),
        F.col("i.id").alias("impression_id"),
        F.col("a.campaign_id").alias("campaign_id"),
        F.col("i.cost_usd").alias("impression_cost_usd"),
    )
)

# Clicks enlazan con UNA impresión (fecha + id). Los huérfanos quedan sin campaign_id.
click_detail = (
    clicks.alias("c")
    .join(impression_detail.alias("i"),
          (F.col("c.event_date") == F.col("i.event_date")) &
          (F.col("c.impression_id") == F.col("i.impression_id")), "left")
    .select(
        F.col("c.event_date").alias("event_date"),
        F.col("c.id").alias("click_id"),
        F.col("i.campaign_id").alias("campaign_id"),
        F.col("c.cost_usd").alias("click_cost_usd"),
    )
)

# Conversiones enlazan con UN click (fecha + id) y heredan su campaña.
conversion_detail = (
    conversions.alias("v")
    .join(click_detail.alias("c"),
          (F.col("v.event_date") == F.col("c.event_date")) &
          (F.col("v.click_id") == F.col("c.click_id")), "left")
    .select(
        F.col("v.event_date").alias("event_date"),
        F.col("v.id").alias("conversion_id"),
        F.col("c.campaign_id").alias("campaign_id"),
        F.col("v.value_usd").alias("conversion_value_usd"),
    )
)

orphan_counts = {
    "impressions_without_ad": impression_detail.filter(F.col("campaign_id").isNull()).count(),
    "clicks_without_impression": click_detail.filter(F.col("campaign_id").isNull()).count(),
    "conversions_without_click": conversion_detail.filter(F.col("campaign_id").isNull()).count(),
}
print("Referencias no atribuibles a una campaña:", json.dumps(orphan_counts))

# COMMAND ----------

# Agregar cada tipo de evento de forma independiente para evitar fanout al combinarlos.
by_campaign_day = ["event_date", "campaign_id"]

impression_daily = (
    impression_detail.filter(F.col("campaign_id").isNotNull())
    .groupBy(*by_campaign_day)
    .agg(F.count("impression_id").alias("impressions"),
         F.sum(F.coalesce(F.col("impression_cost_usd").cast("double"), F.lit(0.0))).alias("impression_spend_usd"))
)
click_daily = (
    click_detail.filter(F.col("campaign_id").isNotNull())
    .groupBy(*by_campaign_day)
    .agg(F.count("click_id").alias("clicks"),
         F.sum(F.coalesce(F.col("click_cost_usd").cast("double"), F.lit(0.0))).alias("click_spend_usd"))
)
conversion_daily = (
    conversion_detail.filter(F.col("campaign_id").isNotNull())
    .groupBy(*by_campaign_day)
    .agg(F.count("conversion_id").alias("conversions"),
         F.sum(F.coalesce(F.col("conversion_value_usd").cast("double"), F.lit(0.0))).alias("revenue_usd"))
)

combined = (impression_daily
            .join(click_daily, by_campaign_day, "left")
            .join(conversion_daily, by_campaign_day, "left"))

campaign_lookup = campaigns.select(
    F.col("id").alias("lookup_campaign_id"),
    F.col("campaign_name"), F.col("advertiser_id"), F.col("channel"),
)
advertiser_lookup = advertisers.select(
    F.col("id").alias("lookup_advertiser_id"),
    F.col("advertiser_name"), F.col("industry"),
)

with_dimensions = (
    combined.alias("f")
    .join(campaign_lookup.alias("c"),
          F.col("f.campaign_id") == F.col("c.lookup_campaign_id"), "left")
    .join(advertiser_lookup.alias("a"),
          F.col("c.advertiser_id") == F.col("a.lookup_advertiser_id"), "left")
    .select(
        F.col("f.event_date"), F.col("f.campaign_id"),
        F.col("c.campaign_name"), F.col("c.advertiser_id"),
        F.col("a.advertiser_name"), F.col("a.industry"), F.col("c.channel"),
        F.col("f.impressions"),
        F.coalesce(F.col("f.clicks"), F.lit(0)).cast("long").alias("clicks"),
        F.coalesce(F.col("f.conversions"), F.lit(0)).cast("long").alias("conversions"),
        (F.coalesce(F.col("f.impression_spend_usd"), F.lit(0.0)) +
         F.coalesce(F.col("f.click_spend_usd"), F.lit(0.0))).alias("spend_usd"),
        F.coalesce(F.col("f.revenue_usd"), F.lit(0.0)).alias("revenue_usd"),
    )
)

# Division protegida: una campaña sin clicks/conversiones no tiene CVR/CPA definido.
performance = (
    with_dimensions
    .withColumn("ctr_pct", F.when(F.col("impressions") > 0,
                                  F.round(100.0 * F.col("clicks") / F.col("impressions"), 4)))
    .withColumn("cvr_pct", F.when(F.col("clicks") > 0,
                                  F.round(100.0 * F.col("conversions") / F.col("clicks"), 4)))
    .withColumn("cpa_usd", F.when(F.col("conversions") > 0,
                                  F.round(F.col("spend_usd") / F.col("conversions"), 4)))
    .withColumn("cpm_usd", F.when(F.col("impressions") > 0,
                                  F.round(1000.0 * F.col("spend_usd") / F.col("impressions"), 4)))
    .withColumn("roas", F.when(F.col("spend_usd") > 0,
                               F.round(F.col("revenue_usd") / F.col("spend_usd"), 4)))
)

ranking_by_channel = Window.partitionBy("event_date", "channel").orderBy(
    F.col("roas").desc_nulls_last(),
    F.col("conversions").desc(),
    F.col("campaign_id").asc(),
)
performance = performance.withColumn("channel_rank", F.row_number().over(ranking_by_channel))

# COMMAND ----------

performance_table = f"{GOLD}.campaign_performance_daily"
if not spark.catalog.tableExists(performance_table):
    raise RuntimeError("Ejecutar 05_setup_silver_gold antes de generar Gold")
# El contrato debe coincidir con el DataFrame y con el destino existente.
performance = verify_contract(performance, "gold", "campaign_performance_daily")
verify_contract(spark.table(performance_table), "gold", "campaign_performance_daily")
if mode == "all":
    # INSERT OVERWRITE reemplaza datos dentro de la tabla existente SIN sustituir DDL.
    performance.createOrReplaceTempView("_ti_campaign_performance")
    cols = ", ".join(f"`{name}`" for name, _ in GOLD_TABLE_CONTRACTS["campaign_performance_daily"])
    spark.sql(f"INSERT OVERWRITE TABLE {performance_table} SELECT {cols} FROM _ti_campaign_performance")
else:
    # Actualización diaria por predicado: se reemplaza solo la fecha del lote.
    (performance.write.format("delta").mode("overwrite")
     .option("replaceWhere", f"event_date = '{execution_date}'")
     .saveAsTable(performance_table))
verify_contract(spark.table(performance_table), "gold", "campaign_performance_daily")

print("Gold 1:", performance_table, "rows:", spark.table(performance_table).count())

# COMMAND ----------

# Pregunta 2. Evitamos duplicar la lógica de joins: campaña/día ya tiene las
# medidas compatibles y sus dimensiones; aquí se cambia el grano a anunciante/día.
# Se lee TODO Gold 1 para calcular correctamente acumuladas y LAG incluso tras un backfill.
performance_history = spark.table(performance_table)

advertiser_daily = (
    performance_history
    .filter(F.col("advertiser_id").isNotNull())
    .groupBy("event_date", "advertiser_id", "advertiser_name", "industry")
    .agg(
        F.sum("impressions").cast("long").alias("impressions"),
        F.sum("clicks").cast("long").alias("clicks"),
        F.sum("conversions").cast("long").alias("conversions"),
        F.round(F.sum("spend_usd"), 6).alias("spend_usd"),
        F.round(F.sum("revenue_usd"), 6).alias("revenue_usd"),
    )
    .withColumn("ctr_pct", F.when(F.col("impressions") > 0,
                                  F.round(100.0 * F.col("clicks") / F.col("impressions"), 4)))
    .withColumn("cvr_pct", F.when(F.col("clicks") > 0,
                                  F.round(100.0 * F.col("conversions") / F.col("clicks"), 4)))
    .withColumn("roas", F.when(F.col("spend_usd") > 0,
                               F.round(F.col("revenue_usd") / F.col("spend_usd"), 4)))
)

by_advertiser_time = (Window.partitionBy("advertiser_id")
                      .orderBy("event_date")
                      .rowsBetween(Window.unboundedPreceding, Window.currentRow))
previous_observed = Window.partitionBy("advertiser_id").orderBy("event_date")
by_industry_day = Window.partitionBy("event_date", "industry").orderBy(
    F.col("roas").desc_nulls_last(), F.col("revenue_usd").desc(),
    F.col("advertiser_id").asc())

advertiser_daily = (
    advertiser_daily
    .withColumn("previous_observed_roas", F.lag("roas").over(previous_observed))
    .withColumn("roas_change", F.when(F.col("previous_observed_roas").isNotNull(),
                                      F.round(F.col("roas") - F.col("previous_observed_roas"), 4)))
    .withColumn("cumulative_spend_usd", F.round(F.sum("spend_usd").over(by_advertiser_time), 6))
    .withColumn("cumulative_revenue_usd", F.round(F.sum("revenue_usd").over(by_advertiser_time), 6))
    .withColumn("industry_rank", F.row_number().over(by_industry_day))
)

advertiser_table = f"{GOLD}.advertiser_performance_daily"
if not spark.catalog.tableExists(advertiser_table):
    raise RuntimeError("Ejecutar 05_setup_silver_gold antes de generar Gold")
advertiser_daily = verify_contract(advertiser_daily, "gold", "advertiser_performance_daily")
verify_contract(spark.table(advertiser_table), "gold", "advertiser_performance_daily")
# Recalculamos el histórico para LAG/acumuladas; preservamos el esquema existente.
advertiser_daily.createOrReplaceTempView("_ti_advertiser_performance")
cols = ", ".join(f"`{name}`" for name, _ in GOLD_TABLE_CONTRACTS["advertiser_performance_daily"])
spark.sql(f"INSERT OVERWRITE TABLE {advertiser_table} SELECT {cols} FROM _ti_advertiser_performance")
verify_contract(spark.table(advertiser_table), "gold", "advertiser_performance_daily")

print("Gold 2:", advertiser_table, "rows:", spark.table(advertiser_table).count())

# COMMAND ----------

print(json.dumps({
    "mode": mode,
    "execution_date": execution_date,
    "orphan_counts": orphan_counts,
    "campaign_daily_rows": spark.table(performance_table).count(),
    "advertiser_daily_rows": spark.table(advertiser_table).count(),
}, indent=2, ensure_ascii=False))

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN dev.gold_ads;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM dev.gold_ads.campaign_performance_daily
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM dev.gold_ads.advertiser_performance_daily
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC **Lectura de resultados:**
# MAGIC - ROAS > 1 significa valor atribuido superior al gasto registrado; el conjunto es sintético.
# MAGIC - CPA NULL cuando no hubo conversiones; no significa CPA=0.
# MAGIC - Los rankings de campañas comparan campañas de un mismo canal/día.
# MAGIC - En el primer día de cada anunciante, LAG y `roas_change` son NULL (no hay día anterior).
# MAGIC - El modelo es didáctico: no infiere causalidad, atribución multi-touch ni rentabilidad real.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT event_date, COUNT(*) AS registros
# MAGIC FROM dev.gold_ads.campaign_performance_daily
# MAGIC GROUP BY event_date
# MAGIC ORDER BY event_date;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT event_date, COUNT(*) AS registros
# MAGIC FROM dev.gold_ads.advertiser_performance_daily
# MAGIC GROUP BY event_date
# MAGIC ORDER BY event_date;