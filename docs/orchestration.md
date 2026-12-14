# Databricks Workflow orchestration

The complete pipeline was configured **visually** as Databricks Job `trabajo_integrador_ads_final` and ran successfully on **December 8, 2026**. `workflows/job_reference.yml` is a sanitized version of that Job's YAML export, kept as **implementation evidence and a configuration reference**.

## Task graph

```mermaid
flowchart TD
    A["setup_bronze<br/>01_setup_bronze"] --> B["landing_bronze<br/>04_orchestrate_landing_bronze"]
    B --> C["setup_silver_gold<br/>05_setup_silver_gold"]
    C --> D["process_silver / For each<br/>6 entity names · concurrency 1"]
    D --> E["build_gold<br/>07_build_gold"]
    E --> F["validate_medallion<br/>08_validate_medallion"]
```

The For each nested notebook `06_build_silver` receives `entity={{input}}`, `mode=all`, and `execution_date=2026-11-03` for the tested historical rerun.

## Task responsibility and parameters

| Task | Notebook | Dependence | Notable parameters |
|:--|:--|:--|:--|
| setup_bronze | `01_setup_bronze` | none | — |
| landing_bronze | `04_orchestrate_landing_bronze` | setup_bronze | `seed=2026`, `execution_date=2026-11-03`, `project_workspace_path=/trabajo_integrador` |
| setup_silver_gold | `05_setup_silver_gold` | landing_bronze | — |
| process_silver | `06_build_silver` (nested For each) | setup_silver_gold | `entity={{input}}`, `mode=all` |
| build_gold | `07_build_gold` | process_silver | `mode=all` |
| validate_medallion | `08_validate_medallion` | build_gold | — |

**For each inputs:** `["advertisers", "campaigns", "ads", "impressions", "clicks", "conversions"]`.

## Schedule and portability

- Trigger: daily at **08:00:08** in `America/Buenos_Aires` (Quartz cron `8 0 8 * * ?`).
- Status: **PAUSED**. It was intentionally not enabled for ongoing daily processing.
- The exported reference YAML retains `/Workspace/trabajo_integrador/...` paths and pinned historical execution dates; **adapt these before reusing** in another workspace or unpausing the Job.
- Its original `parent_path` referenced the author's Workspace and was removed from the public reference file. Other than that redaction, the resource mirrors the successful Job structure.
- This repository does not claim a tested command-line deployment. A YAML `resources.jobs` snippet **alone** is not a complete Databricks Asset Bundle; a deployable bundle also requires root bundle configuration and appropriate workspace settings.

## Why this design

A dependency-ordered Job ensures Bronze tables are ready before Silver and Gold consumers run. Silver uses a reusable notebook invoked separately for each entity, rather than six copied implementations. Concurrency 1 makes behavior predictable during this academic demonstration; a production system might run independent entity tasks in parallel after reviewing resource limits and table dependencies.
