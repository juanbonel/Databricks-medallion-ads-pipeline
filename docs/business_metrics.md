# Business questions and metric definitions

## Question 1 — Campaign and channel efficiency

**Question:** Which campaigns and channels deliver the most cost-efficient conversions each day?

**Gold table:** `dev.gold_ads.campaign_performance_daily` at `(event_date, campaign_id)` granularity. Inputs: Silver `advertisers`, `campaigns`, `ads`, `impressions`, `clicks`, and `conversions`.

**Join safety:** clicks reference impressions, conversions reference clicks, and impressions reference ads. Performing raw multiway joins can multiply impressions and spending because one impression may link to multiple clicks and conversions. The notebook separately aggregates each event type by campaign-day and combines those aggregates only afterwards.

| KPI | Formula | Notes |
|:--|:--|:--|
| CTR (%) | `100 × clicks / impressions` | Undefined with zero impressions |
| CVR (%) | `100 × conversions / clicks` | Undefined with zero clicks |
| CPA (USD) | `spend_usd / conversions` | Undefined with zero conversions |
| CPM (USD) | `1000 × spend_usd / impressions` | Undefined with zero impressions |
| ROAS | `revenue_usd / spend_usd` | Undefined with zero spend |

Spending is derived from provided event cost fields; revenue is based on synthetic conversion `value_usd`. A `ROW_NUMBER()` window ranks campaigns within each date/channel, according to the notebook's ordering logic. Unmatched events are not assigned to arbitrary campaigns.

## Question 2 — Advertiser/industry performance trends

**Question:** Which advertisers lead their industries, and how does their daily return evolve?

**Gold table:** `dev.gold_ads.advertiser_performance_daily` at `(event_date, advertiser_id)` granularity. It aggregates campaign Gold to avoid reimplementing event-level joins and metrics.

- Daily advertiser impressions, clicks, conversions, spending and revenue: **sums** of valid campaign-day measures.
- Advertiser ROAS: `SUM(revenue_usd) / SUM(spend_usd)`, **not** the mean of campaign ROAS values.
- `ROW_NUMBER()`: industry-level advertiser ranking per observed date.
- `LAG(roas)`: ROAS from the **previous observed date**, which need not be the previous calendar day.
- `SUM(...) OVER (...)`: cumulative spend and revenue by advertiser over time.

## Interpretation boundary

These metrics use **synthetic data** and simplified ID-based linking. The generator does not model real end-user paths or causal attribution. A campaign with good synthetic ROAS is a demonstration of the calculation, **not** evidence of market effectiveness.
