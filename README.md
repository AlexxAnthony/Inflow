# Inflow - Fund Marketing Performance Lakehouse on Azure Databricks

**Which marketing activity actually drives fund inflows, and where should next quarter's budget go?**

Inflow is an end-to-end lakehouse for the marketing team of a UK asset manager that sells funds
through financial advisers. It brings ad platform spend, email marketing, website behaviour,
adviser CRM changes, dealing data and market data into one governed place on **Azure Databricks**.
It cleans and quality-checks them, and publishes business-ready tables for a **Databricks AI/BI
dashboard**, **Power BI** and a **marketing mix model** ([Adstock](https://github.com/AlexxAnthony/adstock)).

> **Data note:** the firm (Harbourlight Investments) and all data are synthetic, produced by a
> simulator in this repo. Real marketing and client data can't be published. The simulator is
> built to behave like the real thing (ISA-season peaks, carry-over effects, messy vendor files),
> and it records the true channel effects so the analysis can be checked against a known answer.

`Python` `PySpark` `Azure Databricks` `Delta Lake` `Unity Catalog` `Auto Loader` `ADLS Gen2`
`Databricks Asset Bundles` `Databricks AI/BI` `GitHub Actions` `Power BI` `pytest`

---

## The headline finding

Rules-based attribution, which is what most marketing dashboards show, gets the answer badly wrong.
The simulator knows the true incremental inflows each channel drove, so the error can be measured:

| Channel | True share of gross inflows | Last-touch attribution says | Verdict |
|---|---:|---:|---|
| Email | 6.3% | **30.9%** | 5x over-credited: email reaches advisers who were going to invest anyway, and it's the only channel that identifies them |
| Google Search | 8.5% | **21.4%** | Over-credited: it catches demand other channels created |
| LinkedIn | 12.9% | 10.9% | Roughly right |
| Trade press | 5.4% | **1.8%** | 3x under-credited: print drives awareness, not tracked clicks |
| Webinars | 3.3% | 2.2% | Under-credited, despite the highest true return per £ |
| Display | 1.8% | 5.9% | Over-credited |

*Two simulated years: £300m gross subscriptions, £1.7m paid media spend.*

Last-touch would move budget **out of** trade press and webinars and **into** email and search,
the opposite of what the true numbers say. That's why `gold.mmm_weekly` exists: it feeds my Bayesian
marketing mix model, [Adstock](https://github.com/AlexxAnthony/adstock), which estimates channel
effects from spend and outcomes over time, not from clicks.

**What the MMM found** ([full write-up](https://github.com/AlexxAnthony/adstock#scoring-the-model-against-the-truth-uk-fund-marketing-data-from-inflow)):
uncalibrated, it also over-credited marketing (66% of subscriptions vs a true 32%), because budgets
rise in ISA season exactly when adviser demand does. Adding simulated lift tests on the two channels
it couldn't separate (LinkedIn and Google, spend correlation 0.92) brought that to 37%, cut Google's
ROI error from +220% to +2%, and nearly halved the average error, against 103% for last-touch.

## Running on Azure Databricks

Deployed with the Asset Bundle to an Azure Databricks workspace (Unity Catalog on ADLS Gen2, serverless jobs).
The two-year backfill runs in **14 minutes**; the daily job adds one new day of files in **5 minutes**,
processing only the new rows. Every row count and quality metric in the cloud matches the local run exactly.

**Dashboard** (Databricks AI/BI, built on the gold tables):

![Fund marketing performance dashboard](docs/img/dashboard.png)

ISA season is visible on both charts: adviser inflows peak in February to April, and so does media spend.
That overlap is what makes the MMM hard (see below).

![Share of inflows by attribution model](docs/img/dashboard_attribution.png)

Email takes 31% of the credit under last touch but 22% under first touch; LinkedIn shows the reverse.
Same data, different answer depending on the rule, which is why the rules can't be trusted on their own.

**Lineage**, captured automatically by Unity Catalog: five silver tables feed `gold.mmm_weekly`.

![Unity Catalog lineage for gold.mmm_weekly](docs/img/lineage.png)

**Data quality log** (`ops.dq_results`), one row per rule per run:

![Data quality results](docs/img/dq_results.png)

<details>
<summary>More screenshots: attribution table and modelling table in the SQL editor</summary>

![Attribution by model](docs/img/attribution.png)
![gold.mmm_weekly](docs/img/mmm_weekly.png)

</details>

## Architecture

```mermaid
flowchart LR
    subgraph Sources["Source systems (simulated daily file drops)"]
        A[Ad platforms<br/>CSV]
        E[Email platform<br/>JSON events]
        W[Web analytics<br/>nested JSON]
        C[CRM contact changes<br/>CDC CSV]
        T[Dealing / transfer agent<br/>CSV]
        M[Market index<br/>CSV]
    end
    subgraph Azure["Azure: ADLS Gen2 + Unity Catalog"]
        V[(landing volume)]
        B[(bronze<br/>raw strings,<br/>append-only)]
        S[(silver<br/>typed, deduplicated,<br/>MERGE upserts)]
        Q[(quarantine<br/>+ ops.dq_results)]
        G[(gold<br/>business tables)]
    end
    Sources --> V -->|Auto Loader| B -->|clean, dedupe,<br/>quality rules| S --> G
    B -.->|failed rules| Q
    G --> PBI[Power BI]
    G --> MMM[Adstock MMM]
```

Orchestrated as Databricks Jobs on serverless compute, defined in code with **Databricks Asset Bundles**
and deployed from GitHub Actions.

## What's in each layer

**Bronze:** Auto Loader ingests only new files. Everything lands as raw strings plus `_source_file`
and `_ingested_at`, so nothing is lost or reinterpreted. Schema drift goes to `_rescued_data`
instead of breaking the load (the ad platform adds a `currency` column partway through).

**Silver:** each source has a spec: typing, business key, quality rules
([`transforms/silver.py`](src/inflow/transforms/silver.py)). It processes only bronze rows newer than
the last watermark, deduplicates on the business key and `MERGE`s into Delta. Also:
- `dim_contact`: **SCD Type 2** history of every adviser (firm moves, consent changes, promotions)
- `identity_map`: links anonymous website cookies to known advisers via tracked email clicks
- messy UTM tags (`LinkedIn` / `li` / `linkedin.com`, `Act-On` / `acton`...) mapped to one channel list

**Gold** ([`transforms/gold.py`](src/inflow/transforms/gold.py)):

| Table | Grain | Used for |
|---|---|---|
| `channel_daily` | day × channel | Spend, traffic, conversions, cost per conversion |
| `email_campaign_performance` | send | Open/click/unsubscribe rates, inflows from advisers who clicked |
| `fund_flows_daily` | day × fund | Gross and net flows |
| `mmm_weekly` | week | **Modelling table:** spend per channel, email volume, subscriptions, market return, ISA/Christmas flags, `days_in_week` so the unfinished current week can be dropped |
| `funnel_monthly` | month × adviser segment | Emailed → clicked → visited → converted → invested |
| `attribution` | model × channel | First-touch, last-touch, linear (30-day lookback) |
| `contact_engagement` | adviser | Hot / Warm / Cold / Dormant tiers for sales follow-up |

## Data quality

Rules are declared as SQL expressions ([`transforms/quality.py`](src/inflow/transforms/quality.py)).
Failing rows are quarantined with the reason attached, never silently dropped, and every run
logs counts to `ops.dq_results`. On the two-year backfill:

| Source | Problem | Rows caught |
|---|---|---:|
| Ad platforms | Re-sent / late duplicate files | 46 |
| Ad platforms | Negative spend | 19 |
| Ad platforms | Clicks > impressions | 28 |
| Ad platforms | Non-GBP spend after schema change | 8 |
| Email | Events with no contact ID | 1,261 |
| Email | Events for a campaign that was never sent | 50 |
| Email | Duplicate events | 3,024 |
| Web | Bot / crawler sessions | 7,098 |
| Dealing | Unknown fund code / zero-value deal / duplicates | 38 |

## Run it locally (no Azure needed)

Needs Python 3.10+ and Java 17+.

```bash
pip install -e ".[dev]"
pytest -q                       # 11 unit tests on the transformation logic
python scripts/run_local.py     # generate 2 years of data, run bronze -> silver -> gold (~3 min)
```

Gold tables are exported to `data/gold_csv/` so you can open them in Power BI Desktop directly.

## Deploy to Azure

Step by step guide: **[docs/setup_azure.md](docs/setup_azure.md)** (resource group, ADLS Gen2,
access connector + Unity Catalog external location, Databricks CLI, bundle deploy, Power BI).

```bash
databricks bundle deploy
databricks bundle run inflow_backfill   # one-off: history + all layers
databricks bundle run inflow_daily      # one new day of files, processed incrementally
```

## Design decisions

- **Same code locally and on Databricks.** Transformations are pure DataFrame functions; storage
  sits behind a tiny read/write interface. That's what makes the logic unit-testable in CI
  without a cluster.
- **Bronze as raw strings.** Typing happens in silver where failures can be quarantined, not in
  ingestion where they'd stop the load.
- **Watermarks over streaming for silver.** A simple, inspectable `ops.watermarks` table makes
  incremental processing easy to reason about and re-run; `MERGE` makes re-runs safe.
- **Full rebuild for gold and small dimensions.** At this size it's cheap and always consistent;
  the incremental complexity lives where volume does (bronze/silver).
- **Quarantine, don't drop.** Every rejected row is kept with a reason so it can be fixed and replayed.
- **Flag the unfinished week.** After a daily run the newest week holds one or two days, so its totals
  look like a collapse. `mmm_weekly` carries `days_in_week` and `is_complete_week` so a model never
  mistakes a partial week for a bad one.

## Limitations and next steps

- Convert non-GBP spend with an FX table instead of quarantining it
- Port silver to Lakeflow Declarative Pipelines and compare expectations with the custom rules
- Swap the simulated market index for real Bank of England / index data
- ~~Point Adstock at `gold.mmm_weekly` and compare recovered ROI against the ground truth~~ done (see above)
- Keep spend from rows quarantined only for bad click counts: about 1% of real spend currently never reaches the MMM
- Service principal + OIDC for CI deployment instead of a personal access token

## Repo layout

```
src/inflow/
  generator/simulate.py      synthetic data generator (+ ground truth)
  transforms/quality.py      declarative data-quality rules
  transforms/silver.py       bronze -> silver specs, SCD2 contacts, identity map
  transforms/gold.py         gold tables
  pipeline.py                orchestration shared by local + Databricks
  jobs/                      Databricks job entry points (wheel)
resources/inflow_jobs.yml    job definitions (Asset Bundle)
databricks.yml               bundle config + targets
scripts/run_local.py         local end-to-end run
tests/                       pytest suite
docs/                        Azure setup, Power BI guide, screenshots (docs/img)
```
