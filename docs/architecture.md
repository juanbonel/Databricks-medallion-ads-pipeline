# Architecture and data model

## Purpose

An end-to-end **batch, incremental** pipeline for synthetic digital-advertising entities. It separates source-file persistence, raw ingestion, curated datasets, and business-specific aggregation. Landing is a pre-medallion area; the medallion layers are Bronze, Silver, and Gold.

## Unity Catalog hierarchy

```text
Unity Catalog
└── catalog: dev
    ├── schema: bronze_ads
    │   ├── volume: landing_ads
    │   │   ├── advertisers/
    │   │   ├── campaigns/
    │   │   ├── ads/
    │   │   ├── impressions/
    │   │   ├── clicks/
    │   │   └── conversions/
    │   └── six raw Delta tables (same entity names)
    ├── schema: silver_ads
    │   └── six curated Delta tables
    └── schema: gold_ads
        ├── campaign_performance_daily
        └── advertiser_performance_daily
```

The volume and Bronze tables are peers within `dev.bronze_ads`: Delta tables do **not** live inside the volume. `COPY INTO` reads file paths from the volume and records ingestion state in Delta tables.

## Logical relationships

```mermaid
flowchart LR
    advertisers -->|"advertiser_id"| campaigns
    campaigns -->|"campaign_id"| ads
    ads -->|"ad_id"| impressions
    impressions -->|"impression_id"| clicks
    clicks -->|"click_id"| conversions
```

Advertisers, campaigns, and ads are reusable dimensional snapshots. Impressions, clicks, and conversions are event tables generated for a specified UTC day. Some event foreign keys are intentionally invalid; Silver preserves them for audit, while Gold excludes unattributable events from assigned campaign KPIs.

## Separation of responsibilities

- `00`: source-supplied synthetic generator; same inputs yield deterministic synthetic data.
- `01`: Unity Catalog and raw Delta setup.
- `02`: central entity configuration and exact Silver/Gold output contracts.
- `03`: generic per-entity generator + file persistence + `COPY INTO`.
- `04`: notebook-level orchestrator of the six Landing → Bronze entities.
- `05`: creates and checks fixed Silver/Gold schemas and table structures.
- `06`: reusable transform-and-upsert by widget `entity` (or `all`).
- `07`: business metric construction, separated from row-level cleaning.
- `08`: assertions and content fingerprints.

## Engineering choices

1. **JSON Lines in a Volume:** retains input files and simplifies repeatable batch processing.
2. **Temporary file, then rename:** avoids exposing partially written `.json` files. `dbutils.fs.put` was considered but would require serializing large input into one string on the driver; the selected implementation also uses the driver and is documented as bounded, non-distributed processing.
3. **`COPY INTO` idempotence:** file-level tracking prevents re-loading already ingested files. Two distinct files containing duplicate event rows remain possible.
4. **Fixed Silver/Gold contracts:** columns, order, and types are declared in advance; incompatible data raises errors instead of silently changing consumer interfaces.
5. **`MERGE` in Silver:** handles reprocessing and late-arriving updates by key, with deterministic deduplication before the merge.
6. **Gold anti-fanout approach:** aggregate each event type at campaign-day level *before* joining totals. Ratios divide aggregated totals, not averaged per-row rates.
7. **Daily Gold maintenance:** a single campaign-day slice is replaced, while advertiser cumulative metrics are recomputed over historical campaign-days to keep windows correct.

The workflow is intentionally serial where practical (including Silver For each concurrency=1) to simplify dependencies and resource consumption in a teaching environment.
