# Source provenance and publication notes

## Synthetic data

The file `notebooks/00_ads_data_generator.py` is derived from the notebook supplied with the **UTN Data Engineering with Apache Spark and Databricks** course, used for a student integrative project. It creates **synthetic** digital advertising entities and does not use actual customer or campaign records.

The project owner confirmed that the data and generator may be redistributed in this portfolio. The generator is kept as notebook source for reproducibility and to credit the educational source.

## Code and licensing

No external source-code license has been assumed or assigned to the course material. If you plan to add a general open-source license to the repository, verify the scope of the permission granted for the UTN-provided generator and choose a license appropriate for the separately authored code.

The example JSONL files in `data/examples/` contain just a few synthetic rows, generated with the supplied functions and fixed seed 2026. They are **not** the full pipeline input, and you should not expect to recreate the published Gold totals solely from those samples.

## Operational boundaries

- Paths point to Databricks Unity Catalog objects in a development environment (`dev`).
- The published YAML is a sanitized record of a successful Job, not a guaranteed portable deployment artifact.
- The screenshot of the successful Job is genuine; run IDs are not relevant to reproducing the workflow and were obscured for public sharing.
- No company secrets, real customer PII or secrets should be added when extending this repository.
