# Deployment, Git integration & CI/CD

Everything that defines the platform is in this repository: Fabric item definitions, notebooks,
pipelines, Dataflow M code, Warehouse SQL project, Python framework, YAML metadata, Grafana
dashboards, Docker/Compose files, CI/CD workflows and docs.

## Branching & environments

| Branch | Fabric workspace | How it gets there |
|---|---|---|
| feature branches | personal / feature workspace (optional) | Fabric Git integration "branch out" |
| `main` | `UrbanAnalytics-Dev` | Fabric Git integration (workspace connected to `main`, folder `fabric/`) **or** `deploy.yml` (DEV) |
| `main` + manual approval | `UrbanAnalytics-Prod` | `deploy.yml` (PROD environment, required reviewers) using `fabric-cicd` with `parameter.yml` |

The `fabric/` folder uses Fabric's Git format (`<Name>.<Type>/.platform` plus definition files),
so a workspace can be connected directly to it in *Workspace settings → Git integration*
(GitHub or Azure DevOps, Git folder `fabric`).

## One-time setup per workspace

1. Create the workspace on a Fabric capacity (F2+ or trial).
2. Create the **connections** referenced by the items (*Settings → Manage connections and gateways*):
   * HTTP, base URL `https://d37ci6vzurychx.cloudfront.net`, anonymous. Its ID goes to `FABRIC_TLC_CONNECTION_ID`.
   * Web connections for the Dataflows (OpenAQ with the API key header, World Bank, ECB). Bind them once
     when opening each Dataflow, and set the `OpenAQApiKey` parameter, or better a Key Vault reference.
3. Store the OpenAQ API key in Key Vault (`openaq-api-key`) and grant the workspace identity
   access (used by `notebookutils.credentials.getSecret`, see `conf/environments/dev.yml`).
4. Create a service principal for CI/CD and the integrations. Allow service principals in the Fabric
   tenant settings, and make it *Contributor* (deploy) or *Viewer* (integrations) on the workspace.
5. GitHub repository secrets (environment-scoped `dev` / `prod`): `AZURE_TENANT_ID`, `AZURE_CLIENT_ID`,
   `AZURE_CLIENT_SECRET`, `FABRIC_WORKSPACE_ID`, `FABRIC_TLC_CONNECTION_ID`, `FABRIC_WAREHOUSE_SQL_ENDPOINT`.

## Deploy

CI (`.github/workflows/deploy.yml`) does exactly this:

```bash
python -m build --wheel
```

```bash
python deploy/deploy.py --environment DEV --workspace-id "$FABRIC_WORKSPACE_ID" --wheel dist/urban_analytics-1.0.0-py3-none-any.whl
```

`deploy.py`:
1. publishes all items with **fabric-cicd** in dependency order (lakehouses → environment →
   notebooks / dataflows / warehouse → pipelines). It rebinds logical IDs (pipeline → notebook,
   notebook → lakehouse/environment, dataflow → lakehouse) and the all-zero workspace IDs, and applies
   `fabric/parameter.yml` (connection IDs, warehouse endpoint, `env` default per stage);
2. uploads the wheel to `ENV_UrbanAnalytics` (staging libraries + publish) and to `LH_Bronze/Files/libs`;
3. applies **refresh schedules** from `deploy/schedules.yml` via the Job Scheduler API: `PL_Master_Daily`
   daily at 06:15 New York time, `PL_Refresh_Hourly` every 60 minutes (enabled in DEV and PROD).

After the first deployment run `NB_00_Setup` once (it validates metadata and creates folders),
then `PL_Master_Daily` with `start_date` to backfill history. Map the pipeline identity to `*` in
`sec.BoroughAccess` before that first run (see [governance](governance.md#warehouse-rls-rules)), then
run `NB_60_Semantic_Model` to build `SM_UrbanAnalytics` and `RPT_UrbanAnalytics`.

## CI

`.github/workflows/ci.yml` runs on every push / PR:
* `ruff` lint, `ua validate` (all environments), `scripts/check_fabric_items.py` (item integrity,
  logical-ID references, notebook parameters used by pipelines exist),
* unit tests, Spark end-to-end tests on generated fixtures (Java + PySpark + Delta),
* PostgreSQL integration test for the TimescaleDB sync and all Grafana panel queries (service container),
* wheel build (artifact).

## Things that cannot live in Git (by Fabric design)

* Connection credentials (only connection IDs are parameterised).
* Schedules (applied by `deploy.py` through the API instead).
* Data. Re-create it by running the pipelines; ingestion is idempotent.
* Purview / tenant settings, and Power BI RLS role membership (see [governance](governance.md)).
