# Deploying Inflow to Azure Databricks

About an hour the first time. Prices and free-credit offers change, so check
the Azure and Databricks pricing pages before you start.

## 0. Guardrails first (5 min)

1. Create an Azure account. New accounts usually come with free starting credit.
2. In **Cost Management → Budgets**, create a monthly budget (e.g. £20) with an
   email alert at 50% and 90%. Do this before creating anything else.
3. Everything below goes in **one resource group**, so deleting that group
   removes everything in one click when you're done.

## 1. Resource group, storage and Databricks workspace (15 min)

In the Azure portal:

1. **Resource group:** `rg-inflow-dev`, region **UK South**.
2. **Storage account (ADLS Gen2):** e.g. `stinflowdev<initials>`, Standard, LRS,
   and under *Advanced* tick **Enable hierarchical namespace** (that's what makes
   it ADLS Gen2). Create a container called `lake`.
3. **Access Connector for Azure Databricks:** e.g. `ac-inflow-dev`. This is a managed
   identity Databricks uses to reach your storage without keys.
   On the storage account → *Access control (IAM)*, grant the access connector
   the **Storage Blob Data Contributor** role.
4. **Azure Databricks workspace:** `dbw-inflow-dev`, same region. Pick the
   **Premium** tier (or the Premium trial if offered), because Unity Catalog and
   serverless compute need it. New workspaces have Unity Catalog enabled automatically.

## 2. Unity Catalog: point a catalog at your ADLS storage (10 min)

Open the workspace and go to **Catalog → External data**:

1. **Credentials → Create credential:** type *Azure Managed Identity*, paste the
   access connector's resource ID (from its overview page). Name it `inflow_cred`.
2. **External locations → Create:** name `inflow_lake`,
   URL `abfss://lake@<storage-account>.dfs.core.windows.net/`, credential `inflow_cred`.
   Click **Test connection**.
3. Open a **SQL editor** and run:

```sql
CREATE CATALOG IF NOT EXISTS inflow
  MANAGED LOCATION 'abfss://lake@<storage-account>.dfs.core.windows.net/inflow';
```

All bronze, silver and gold Delta tables and the landing volume now live in your own ADLS Gen2
account, governed by Unity Catalog.

> If you get a permissions error creating catalogs, use the catalog that already exists for
> your workspace instead and pass `--var catalog=<its name>` to every bundle command below.

## 3. Databricks CLI on your laptop (10 min)

```bash
# Windows:  winget install Databricks.DatabricksCLI
# macOS:    brew tap databricks/tap && brew install databricks
databricks -v

databricks auth login --host https://adb-<workspace-id>.<n>.azuredatabricks.net
pip install build          # the bundle builds the wheel with `python -m build`
```

Put your workspace URL into `databricks.yml` (both `host:` lines).

## 4. Deploy and run (15 min, mostly waiting)

```bash
databricks bundle validate
databricks bundle deploy            # builds the wheel, uploads it, creates the two jobs
databricks bundle run inflow_backfill
```

`inflow_backfill` creates the schemas and volume, writes two years of landing files, then runs
bronze → silver → gold. Watch it under **Jobs & Pipelines** in the workspace.

Check it worked:

```sql
SELECT * FROM inflow.ops.dq_results ORDER BY failed_rows DESC;
SELECT * FROM inflow.gold.mmm_weekly ORDER BY week_start DESC LIMIT 10;
SELECT model, channel, round(share_of_gbp, 3) AS share FROM inflow.gold.attribution ORDER BY model, share DESC;
```

### Seeing incremental loading work

```bash
databricks bundle run inflow_daily
```

This "delivers" one new day of files. Auto Loader picks up only the new files, and silver only
processes bronze rows newer than the watermark in `ops.watermarks`. Run it a few times and compare
`ops.watermarks` and row counts. The schedule is **paused** by default. Unpause it in the job
UI only if you want it running every morning.

## 5. Power BI (15 min)

1. **SQL Warehouses → Create:** serverless, smallest size, **auto stop 10 minutes**.
2. On the warehouse's *Connection details* tab, copy **Server hostname** and **HTTP path**.
3. Power BI Desktop → *Get data* → **Azure Databricks** → paste both → sign in with
   Microsoft Entra ID → choose the `inflow.gold` tables.
4. Use **Import** mode for this project (the warehouse only wakes up on refresh, so it's cheaper).

See [powerbi.md](powerbi.md) for the suggested report pages and measures.

## 6. Before you tear down

Credits run out, so capture the evidence first:

- Screenshots: job run graph (all tasks green), Catalog Explorer lineage view for
  `gold.mmm_weekly`, the `ops.dq_results` query, the Power BI report.
- A 2-3 minute screen recording walking through the pipeline.
- Put them in `docs/img/` and link them from the README.

Then delete the resource group `rg-inflow-dev` (this deletes the workspace, storage and
everything else).

## Cheaper development: Databricks Free Edition

You can build and debug on the free edition (serverless only, no Azure storage of your own),
then do the final run on Azure. Deploy the same bundle with your free workspace's host and
`--var catalog=<existing catalog name>` if you can't create a new catalog there.
