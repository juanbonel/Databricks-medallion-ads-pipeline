# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 05 — Contratos de datos: schemas y tablas Delta Silver/Gold
# MAGIC
# MAGIC **Mejora solicitada por el docente (entrega final):** Silver y Gold no deben depender
# MAGIC del esquema inferido en una primera escritura. Sus consumidores necesitan columnas,
# MAGIC orden y tipos estables, por eso las ocho tablas se crean ANTES del procesamiento.
# MAGIC
# MAGIC Los contratos explícitos están centralizados en `02_entity_config`:
# MAGIC seis definiciones Silver y dos Gold. El setup genera un `CREATE TABLE IF NOT EXISTS`
# MAGIC con su lista completa de columnas y tipos. Se verifica además el contrato de las
# MAGIC tablas que ya existían: `IF NOT EXISTS` NO altera una tabla incompatible.
# MAGIC
# MAGIC **Separación deliberada:** Bronze admite evolución por COPY INTO; Silver y Gold
# MAGIC requieren un cambio coordinado de DDL y transformaciones. No se ejecuta DROP,
# MAGIC TRUNCATE, ni `overwriteSchema` en esta notebook.

# COMMAND ----------

# MAGIC %run ./02_entity_config

# COMMAND ----------

SILVER_SCHEMA = "silver_ads"
GOLD_SCHEMA = "gold_ads"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SILVER_SCHEMA}`")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{GOLD_SCHEMA}`")

# COMMAND ----------

# El DDL es explícito en nombres y tipos; NO procede del DataFrame de origen.
for layer, schema, contracts in [
    ("silver", SILVER_SCHEMA, SILVER_TABLE_CONTRACTS),
    ("gold", GOLD_SCHEMA, GOLD_TABLE_CONTRACTS),
]:
    for entity, columns in contracts.items():
        column_definitions = ",\n    ".join(
            f"`{column_name}` {sql_type}" for column_name, sql_type in columns
        )
        table_fqn = f"`{CATALOG}`.`{schema}`.`{entity}`"
        ddl = f"CREATE TABLE IF NOT EXISTS {table_fqn} (\n    {column_definitions}\n) USING DELTA"
        spark.sql(ddl)
        # Verificar compatibilidad de tablas existentes; NUNCA migrarlas silenciosamente.
        verify_contract(spark.table(f"{CATALOG}.{schema}.{entity}"), layer, entity)
        print(f"Contrato OK: {CATALOG}.{schema}.{entity} ({len(columns)} columnas)")

print("Contratos Silver/Gold verificados. Los datos existentes permanecen intactos.")

# COMMAND ----------

# MAGIC %md
# MAGIC **En un workspace ya poblado:** las tablas creadas en la segunda entrega deben
# MAGIC coincidir con estos contratos. Si algún tipo difiere, el proceso fallará con un
# MAGIC mensaje claro, sin destruir datos. La migración de esquema requiere una decisión
# MAGIC explícita, respaldos y verificación de consumidores aguas abajo.