# Data quality, repeatability and validation evidence

## Silver quality policy

| Issue | Implementation | Rationale |
|:--|:--|:--|
| Null/non-positive primary IDs | Reject invalid keys | A row without a usable business key cannot be safely upserted |
| Duplicate dimensions | Deduplicate by `id`, deterministic hash tie-break | Ensure one row per dimension key |
| Duplicate events | Deduplicate by `(event_date, id)` with timestamp ordering and hash tie-break | Event IDs reset for each generated day |
| Empty strings | Trim and standardize; unknown categories where appropriate | Consistent strings for grouping |
| Missing website protocol | Standardize to `https://` | Comparable URL formatting |
| Invalid/negative money | Cast to explicit decimal types; invalid amounts become null | Avoid inventing monetary values |
| Invalid timestamps | Exclude un-dateable events | Prevent misleading day-level grouping |
| Orphaned event references | Preserve in Silver; exclude unsupported attribution in Gold | Auditability without fake joins |

These policies are explicit in `06_build_silver.py` and described in the source notebook documentation.

## Observed counts (two-day run)

From the demonstrated Databricks run with UTC dates **2026-11-02 / 2026-11-03** and synthetic generator seed `2026`:

| Table | Bronze | Silver |
|:--|--:|--:|
| advertisers | 200 | 200 |
| campaigns | 2,000 | 2,000 |
| ads | 500,000 | 500,000 |
| impressions | 10,045 | 10,000 |
| clicks | 200 | 200 |
| conversions | 16 | 16 |

Impressions were 5,000 per day in Silver. The 45 fewer impressions in Silver versus Bronze are consistent with the generated duplicate-event cases and the deduplication policy. Counts alone cannot prove the reason for every exclusion.

| Gold table | Rows (Nov 2) | Rows (Nov 3) | Total rows |
|:--|--:|--:|--:|
| campaign_performance_daily | 1,842 | 1,833 | **3,675** |
| advertiser_performance_daily | 200 | 200 | **400** |

## Fingerprint checks

The validation notebook computes a row count and a sum of normalized-row `xxhash64` values modulo `1,000,000,007` for each table. It also verifies primary-key uniqueness, contract compatibility, nonnegative metrics and reconciliation of Gold campaign totals against Gold advertiser totals.

**Gold checksums recorded before and after a repeated run on the same source:**

| Gold table | Rows | Repeated checksum |
|:--|--:|--:|
| `campaign_performance_daily` | 3,675 | `1838812235103` |
| `advertiser_performance_daily` | 400 | `197925047046` |

The results also matched after the final architectural improvements. The complete Job (all stages and six Silver For each iterations) reported **Succeeded** on **2026-12-08**; see the original-run screenshot in `assets/`.

**Meaning of idempotence:** running again against the same source records yields the same logical content. Delta transaction history may show additional writes/versions; identical version numbers are not the goal. A lightweight hash-sum is useful for repeatability checks, but collisions and normalization ambiguities mean this is **not cryptographic equality verification**.

## How to repeat the check

1. Set a known `execution_date` in Landing/Bronze, and run the pipeline.
2. Run `08_validate_medallion` and record row counts plus checksums.
3. Re-run the processing with **unchanged Bronze input**, then run validation again.
4. Compare fingerprints. Test a *new* date separately to demonstrate that the history of the previous date is preserved.

For production, add tests for event-time windows, source provenance, unknown/late arriving foreign keys, schema migrations, and more comprehensive data reconciliation.
