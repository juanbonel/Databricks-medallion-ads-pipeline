# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01 — Setup de Unity Catalog y Bronze
# MAGIC
# MAGIC ## Decisiones de diseño
# MAGIC - Se usa el catálogo `dev` para aislar los objetos del ambiente de desarrollo.
# MAGIC - El dominio funcional es Ads / publicidad digital; por eso el schema se llama `bronze_ads`.
# MAGIC - El volumen `landing_ads` y las tablas Bronze son objetos hermanos dentro del mismo schema de Unity Catalog.
# MAGIC - Unity Catalog tiene tres niveles (`catalog.schema.object`): los schemas no pueden anidarse dentro de otros schemas. Por eso se implementa `dev.bronze_ads`, no `dev.bronze.bronze_ads`.
# MAGIC - Las tablas se crean como Delta sin declarar columnas para que `COPY INTO` infiera el esquema y pueda evolucionarlo con `mergeSchema`.
# MAGIC - `IF NOT EXISTS` hace que esta notebook pueda ejecutarse más de una vez sin recrear objetos existentes.

# COMMAND ----------

# MAGIC %run ./02_entity_config

# COMMAND ----------

# Crear la estructura de Unity Catalog de forma idempotente.
spark.sql(f"CREATE CATALOG IF NOT EXISTS `{CATALOG}`")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{BRONZE_SCHEMA}`")
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{CATALOG}`.`{BRONZE_SCHEMA}`.`{LANDING_VOLUME}`")

print(f"Catalog: {CATALOG}")
print(f"Schema: {BRONZE_SCHEMA_FQN}")
print(f"Volume: {VOLUME_FQN}")

# COMMAND ----------

# Crear una tabla Delta schemaless por cada entidad del registro central.
# La lista ENTITY_NAMES evita repetir manualmente los nombres en cada DDL.
for entity in ENTITY_NAMES:
    table_name = f"{BRONZE_SCHEMA_FQN}.{entity}"
    spark.sql(f"CREATE TABLE IF NOT EXISTS `{CATALOG}`.`{BRONZE_SCHEMA}`.`{entity}` USING DELTA")
    print(f"Ready: {table_name}")

# COMMAND ----------

# Verificar los objetos creados.
display(spark.sql(f"SHOW TABLES IN `{CATALOG}`.`{BRONZE_SCHEMA}`"))
display(spark.sql(f"SHOW VOLUMES IN `{CATALOG}`.`{BRONZE_SCHEMA}`"))

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW SCHEMAS IN dev;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW VOLUMES IN dev.bronze_ads;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN dev.bronze_ads;