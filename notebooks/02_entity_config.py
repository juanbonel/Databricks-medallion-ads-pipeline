# Databricks notebook source
# MAGIC %md
# MAGIC # Configuración central del dominio Ads
# MAGIC
# MAGIC Este es el único lugar donde se declaran las entidades y las funciones generadoras.
# MAGIC Las demás notebooks consumen este diccionario para crear tablas, generar archivos y cargar Bronze.
# MAGIC Así, incorporar una entidad requiere agregar una entrada y no copiar bloques de lógica.

# COMMAND ----------

CATALOG = "dev"
BRONZE_SCHEMA = "bronze_ads"
LANDING_VOLUME = "landing_ads"
DEFAULT_SEED = 2026

ENTITY_CONFIG = {
    "advertisers": {"generator": "get_advertisers", "kind": "dimension"},
    "campaigns": {"generator": "get_campaigns", "kind": "dimension"},
    "ads": {"generator": "get_ads", "kind": "dimension"},
    "impressions": {"generator": "get_impressions", "kind": "event"},
    "clicks": {"generator": "get_clicks", "kind": "event"},
    "conversions": {"generator": "get_conversions", "kind": "event"},
}

ENTITY_NAMES = list(ENTITY_CONFIG.keys())
DIMENSION_ENTITIES = [
    name for name, cfg in ENTITY_CONFIG.items()
    if cfg["kind"] == "dimension"
]
EVENT_ENTITIES = [
    name for name, cfg in ENTITY_CONFIG.items()
    if cfg["kind"] == "event"
]

BRONZE_SCHEMA_FQN = f"{CATALOG}.{BRONZE_SCHEMA}"
VOLUME_FQN = f"{CATALOG}.{BRONZE_SCHEMA}.{LANDING_VOLUME}"
VOLUME_PATH = f"/Volumes/{CATALOG}/{BRONZE_SCHEMA}/{LANDING_VOLUME}"


# COMMAND ----------

# Contratos explícitos de tablas de consumo (devolución docente de la segunda entrega).
# Estas definiciones, y NO la inferencia de un DataFrame, fijan columnas, orden y tipos.
# Bronze continúa siendo deliberadamente flexible para COPY INTO con mergeSchema.
SILVER_TABLE_CONTRACTS = {
    "advertisers": [
        ("id", "BIGINT"),
        ("advertiser_name", "STRING"),
        ("industry", "STRING"),
        ("website", "STRING"),
        ("country", "STRING"),
    ],
    "campaigns": [
        ("id", "BIGINT"),
        ("advertiser_id", "BIGINT"),
        ("campaign_name", "STRING"),
        ("channel", "STRING"),
        ("objective", "STRING"),
        ("daily_budget_usd", "DECIMAL(18,2)"),
        ("budget_valid", "BOOLEAN"),
    ],
    "ads": [
        ("id", "BIGINT"),
        ("campaign_id", "BIGINT"),
        ("format", "STRING"),
        ("creative_url", "STRING"),
        ("has_creative", "BOOLEAN"),
    ],
    "impressions": [
        ("id", "BIGINT"),
        ("ad_id", "BIGINT"),
        ("event_ts", "TIMESTAMP"),
        ("country", "STRING"),
        ("cost_usd", "DECIMAL(18,6)"),
        ("event_date", "DATE"),
    ],
    "clicks": [
        ("id", "BIGINT"),
        ("impression_id", "BIGINT"),
        ("event_ts", "TIMESTAMP"),
        ("cost_usd", "DECIMAL(18,6)"),
        ("event_date", "DATE"),
    ],
    "conversions": [
        ("id", "BIGINT"),
        ("click_id", "BIGINT"),
        ("event_ts", "TIMESTAMP"),
        ("value_usd", "DECIMAL(18,2)"),
        ("event_date", "DATE"),
    ],
}

GOLD_TABLE_CONTRACTS = {
    "campaign_performance_daily": [
        ("event_date", "DATE"),
        ("campaign_id", "BIGINT"),
        ("campaign_name", "STRING"),
        ("advertiser_id", "BIGINT"),
        ("advertiser_name", "STRING"),
        ("industry", "STRING"),
        ("channel", "STRING"),
        ("impressions", "BIGINT"),
        ("clicks", "BIGINT"),
        ("conversions", "BIGINT"),
        ("spend_usd", "DOUBLE"),
        ("revenue_usd", "DOUBLE"),
        ("ctr_pct", "DOUBLE"),
        ("cvr_pct", "DOUBLE"),
        ("cpa_usd", "DOUBLE"),
        ("cpm_usd", "DOUBLE"),
        ("roas", "DOUBLE"),
        ("channel_rank", "INT"),
    ],
    "advertiser_performance_daily": [
        ("event_date", "DATE"),
        ("advertiser_id", "BIGINT"),
        ("advertiser_name", "STRING"),
        ("industry", "STRING"),
        ("impressions", "BIGINT"),
        ("clicks", "BIGINT"),
        ("conversions", "BIGINT"),
        ("spend_usd", "DOUBLE"),
        ("revenue_usd", "DOUBLE"),
        ("ctr_pct", "DOUBLE"),
        ("cvr_pct", "DOUBLE"),
        ("roas", "DOUBLE"),
        ("previous_observed_roas", "DOUBLE"),
        ("roas_change", "DOUBLE"),
        ("cumulative_spend_usd", "DOUBLE"),
        ("cumulative_revenue_usd", "DOUBLE"),
        ("industry_rank", "INT"),
    ],
}


def verify_contract(df, layer, entity):
    """Comprueba esquema exacto sin casts ni evolución automática y respeta orden de columnas."""
    if layer not in {"silver", "gold"}:
        raise ValueError(f"Capa desconocida: {layer}")
    registry = SILVER_TABLE_CONTRACTS if layer == "silver" else GOLD_TABLE_CONTRACTS
    if entity not in registry:
        raise ValueError(f"Tabla sin contrato definido: {layer}.{entity}")
    expected = [(name.lower(), sql_type.lower()) for name, sql_type in registry[entity]]
    actual = [(field.name.lower(), field.dataType.simpleString().lower())
              for field in df.schema.fields]
    if actual != expected:
        raise ValueError(
            f"Contrato incompatible para {layer}.{entity}:\n"
            f"Esperado: {expected}\nActual:   {actual}\n"
            "Revisar explícitamente el DDL o la transformación; no activar overwriteSchema."
        )
    return df
