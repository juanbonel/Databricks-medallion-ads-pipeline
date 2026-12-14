# Databricks Medallion Pipeline — Digital Advertising Analytics

**End-to-end data engineering portfolio project** · Databricks · PySpark · SQL · Delta Lake · Unity Catalog · Workflows

A reproducible, **synthetic AdTech** data pipeline that takes JSON events through **Landing → Bronze → Silver → Gold**, validates data contracts and data quality, and produces campaign and advertiser performance metrics. Built as a final project for a UTN (Universidad Tecnológica Nacional, Argentina) course in Data Engineering with Apache Spark and Databricks.

> **Status:** The complete notebook workflow ran successfully in Databricks on **December 8, 2026**. The scheduled trigger was configured but **paused**; this is a demonstrated project, not a continuously operated production system.

## Architecture

```mermaid
flowchart LR
    G["Synthetic generator<br/>6 related entities"] --> L["Landing<br/>Unity Catalog Volume / JSONL"]
    L -->|"COPY INTO<br/>file-level tracking"| B["Bronze<br/>6 raw Delta tables"]
    B -->|"Clean, type, deduplicate<br/>MERGE"| S["Silver<br/>6 curated Delta tables"]
    S -->|"Join + aggregate<br/>window functions"| C["Gold<br/>Campaign performance / day"]
    C --> A["Gold<br/>Advertiser performance / day"]
    S -.-> V["Validation<br/>PK + contracts + fingerprints"]
    C -.-> V
    A -.-> V
```

The Databricks Job chains setup, ingestion, an entity-parameterized **For each** Silver loop, Gold generation, and validation. See [architecture](docs/architecture.md) and [workflow design](docs/orchestration.md).

## Proven execution

![Successful Databricks workflow showing Bronze, a six-iteration Silver loop, Gold, and validation](assets/databricks_job_succeeded.png)

On the validated two-day sample (**2026-11-02** and **2026-11-03**, seed `2026`):

| Dataset | Bronze rows | Silver rows |
|:--|--:|--:|
| Advertisers | 200 | 200 |
| Campaigns | 2,000 | 2,000 |
| Ads | 500,000 | 500,000 |
| Impressions | 10,045 | 10,000 |
| Clicks | 200 | 200 |
| Conversions | 16 | 16 |

Gold produced **3,675 campaign-day** rows and **400 advertiser-day** rows. Re-running the same tested input produced matching **row counts and practical content checksums**. The validation notebook reported: `VALIDACIÓN OK: PK únicas, capas consistentes y métricas reconciliadas.` See [validation evidence](docs/data_quality.md).

## Technical decisions

| Stage | Approach | Why |
|:--|:--|:--|
| Landing | Daily JSON Lines files in a managed Unity Catalog volume | Preserve raw source files and facilitate auditing/reprocessing |
| Bronze | `COPY INTO` with schema-merging options | Incremental ingestion without re-loading an already processed file |
| Silver | Explicit Delta schema contracts, null policies, deduplication and `MERGE` | Stable downstream interfaces and row-level upserts |
| Gold | Pre-aggregate events before joins; derived ratios and ranking/windows | Prevent fanout and answer measurable business questions |
| Orchestration | Databricks Workflows with `For each` over 6 entities | Reusable processing with explicit task dependencies |
| Validation | Unique keys, schema contracts, reconciliation and checksums | Detect unexpected changes and check repeatability |

**Important:** `COPY INTO` is idempotent **at file level**, not a guarantee that two different files with the same records cannot cause duplicates. Silver addresses duplicate business/event keys. Some edge cases remain (see [limitations](#limitations)).

## Business questions

1. **Which campaigns and channels achieve the most efficient conversions each day?** Gold table: `dev.gold_ads.campaign_performance_daily`. Measures include impressions, clicks, conversions, spend, conversion revenue, CTR, CVR, CPA, CPM, ROAS, and channel ranking.
2. **Which advertisers lead their industries, and how is their performance changing over time?** Gold table: `dev.gold_ads.advertiser_performance_daily`. Measures include daily totals, ROAS, industry ranking, prior observed ROAS, and cumulative spend/revenue.

Detailed metric definitions and join rationale: [docs/business_metrics.md](docs/business_metrics.md).

## Repository structure

```text
.
├── README.md
├── notebooks/
│   ├── 00_ads_data_generator.py
│   ├── 01_setup_bronze.py
│   ├── 02_entity_config.py
│   ├── 03_process_entity.py
│   ├── 04_orchestrate_landing_bronze.py
│   ├── 05_setup_silver_gold.py
│   ├── 06_build_silver.py
│   ├── 07_build_gold.py
│   └── 08_validate_medallion.py
├── workflows/
│   └── job_reference.yml
├── docs/
│   ├── architecture.md
│   ├── business_metrics.md
│   ├── data_quality.md
│   ├── orchestration.md
│   └── provenance.md
├── data/examples/
│   ├── advertisers.jsonl
│   └── campaigns.jsonl
├── assets/
│   └── databricks_job_succeeded.png
├── requirements.txt
└── .gitignore
```

> The `.py` files are **Databricks source-export notebooks**, including `%run` and `%sql` notebook commands represented as `# MAGIC` comments. They are intended to be **imported into Databricks**, not executed as ordinary local Python scripts.

## Reproduce in Databricks

**Prerequisites:** a Databricks workspace with Unity Catalog access, permissions to create objects in catalog `dev`, a notebook compute environment (tested with Serverless), and the `faker` dependency in `03_process_entity`'s notebook environment.

1. Import the contents of `notebooks/` into a Databricks Workspace folder named `/trabajo_integrador`. Keep notebook names unchanged because relative `%run` calls depend on them.
2. Run **`01_setup_bronze`** to create `dev.bronze_ads`, `landing_ads`, and the six raw Delta tables.
3. Run **`04_orchestrate_landing_bronze`** with `project_workspace_path=/trabajo_integrador`, `seed=2026` and an explicit `execution_date=2026-11-02`; repeat with `2026-11-03` to reproduce the two-day demonstration.
4. Run **`05_setup_silver_gold`** to create and verify fixed contracts for six Silver and two Gold tables.
5. Run **`06_build_silver`** with `entity=all`, `mode=all`, then **`07_build_gold`** with `mode=all`.
6. Run **`08_validate_medallion`** and compare with the [recorded fingerprints](docs/data_quality.md).
7. Optionally recreate the **Databricks Job** from [workflows/job_reference.yml](workflows/job_reference.yml). Update its workspace notebook paths and execution parameters to your environment, and keep the schedule paused until the date-handling policy is configured.

The Job resource file is a **sanitized reference exported from a successful UI-configured run**, **not** a fully deployable Databricks Asset Bundle. The original test used historical fixed dates, so **do not unpause** the schedule with those settings. See [orchestration](docs/orchestration.md).

## Limitations

- **Synthetic-only** dataset: no real advertisers, users, clients, or financial outcomes. Ratios are examples of business KPI engineering, not validated marketing attribution or causal estimates.
- Bronze does not store source filename/batch date per row. Event IDs restart for each generated day, so Silver keys are `(event_date, id)`; midnight-boundary timestamps may complicate day-level joins. Production systems should capture source provenance explicitly.
- The large `ads` snapshot is written serially from the driver because the generator returns a `list[dict]`; this minimizes intermediate JSON-string memory but is **not** distributed ingestion at scale.
- Neither continuous streaming, end-to-end CI/CD deployment, automated schema migrations, nor an active production schedule are claimed.
- Checksums are practical comparison fingerprints, **not cryptographic proofs** of dataset equality.

## Provenance

The synthetic generator was supplied for the UTN course and is included with redistribution permission confirmed by the project owner. All other files organize the integrative project work. See [provenance and redistribution notes](docs/provenance.md). No third-party license is asserted or assigned by this repository.
