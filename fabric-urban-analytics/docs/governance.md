# Governance, security & monitoring

## Ownership & classification

| Asset | Owner | Classification | Retention |
|---|---|---|---|
| Bronze landing files & tables | data-engineering | Public open data (no PII) | 400 days for landing files; bronze tables kept as replay source |
| Silver / Gold / Warehouse | data-engineering (curation), analytics (marts) | Public open data | full history |
| `ops_run_log`, `ops_dq_results` | data-engineering | Internal operational | 2 years |
| Secrets (OpenAQ key, SP secret, Telegram token) | platform team | Confidential | rotated every 180 days |

Each source YAML declares `owner`, `domain`, upstream URL and license. These end up in the
generated [data dictionary](data_dictionary.md). TLC trip records contain no direct personal data,
because pickup/drop-off are aggregated to taxi zones by TLC. The platform aggregates further (zone/day,
borough/hour) before data reaches the Warehouse.

## Lineage

* **Item-level lineage**: the Fabric lineage view (and Microsoft Purview, when the tenant admin enables
  the Fabric scan) shows Dataflow/Pipeline → Lakehouse → Warehouse → semantic model → report.
  Verified in DEV: `WH_Gold` → `SM_UrbanAnalytics` → `RPT_UrbanAnalytics`.
* **Dataset-level lineage**: [lineage.md](lineage.md) (Mermaid, generated from metadata, so it is always current).
* **Row-level lineage**: every bronze row has `_source_file`, `_batch_id`, `_ingested_at`, and silver keeps
  `_batch_id`, linking each row to `ops_run_log` (run id = pipeline run id).
* **Quality lineage**: `ops_dq_results` keyed by run id; HTML/JSON reports in `LH_Gold/Files/dq_reports`.

## Access control

| Layer | Who | Mechanism |
|---|---|---|
| Workspace | engineers: Contributor; deploy SP: Contributor; integrations SP: Viewer | Fabric workspace roles |
| Lakehouses | analysts read Gold only | OneLake data access roles (folder-level) on `LH_Gold` |
| Warehouse | report consumers | `rpt.*` views; Warehouse RLS policy `sec.BoroughFilter` on `FactTaxiHourly`, `FactAirQualityDaily`, `FactWeatherDaily`, `MartMobilityAirQualityDaily` (users mapped to boroughs in `sec.BoroughAccess`, `*` = all) |
| Power BI | role-specific views | semantic-model RLS role `BoroughViewer` in `SM_UrbanAnalytics` (built by `NB_60_Semantic_Model`): `USERPRINCIPALNAME()` lookup to `sec.BoroughAccess`, filtering `borough` on 7 tables. Members are assigned in the model's *Security* settings |
| Secrets | runtime only | Azure Key Vault via `notebookutils.credentials.getSecret`; GitHub environment secrets; `.env` for compose (gitignored) |
| Telegram bot | allow-listed chats | `TELEGRAM_ALLOWED_CHAT_IDS`; the bot only reads data |

### Warehouse RLS rules

* The policy applies to **every** caller, workspace Admins included. An unmapped user sees no rows
  in the four borough tables (dimensions, `FactTaxiDaily` and `MartRevenueFxMonthly` are not filtered).
* A FILTER predicate also restricts `UPDATE`/`DELETE`. `etl.usp_load_star_schema` reloads with
  `DELETE` + `INSERT`, so **the identity that runs the pipelines must be mapped to `*`**. Otherwise its
  `DELETE` would skip hidden rows and the `INSERT` would duplicate them. The procedure checks this
  first and fails with error 50001 instead of loading.
* Scheduled pipelines run under the identity of the user who owns/last edited the schedule (in DEV, the
  workspace owner). If that changes, e.g. to a service principal, map the new identity to `*` before the next run.
* Under Direct Lake, the four RLS tables fall back to DirectQuery (warning icon in the model view).
  With the default SSO connection those queries run as the report viewer, so warehouse RLS applies on top of
  the `BoroughViewer` role. Both use the same mapping, so results agree.

Verified 26 Nov 2026 by narrowing the owner mapping to `Manhattan` inside one batch and restoring it:
`FactTaxiHourly` dropped from 183,430 to 32,852 rows (Manhattan only), the mart from 6,812 to 1,369 rows,
and `FactTaxiDaily` stayed at 319,801. No duplicate keys exist in the four RLS tables.

Grant RLS mappings in the warehouse:

```sql
INSERT INTO sec.BoroughAccess VALUES ('analyst.manhattan@contoso.com', 'Manhattan'),
                                     ('pipeline-sp@contoso.com', '*'), ('bi-admins@contoso.com', '*');
```

## Monitoring & alerting

* **Pipelines**: Fabric Monitoring hub; failed activities fail the pipeline run. The DQ gate fails
  `PL_Master_Daily` on critical expectation failures *before* gold or the warehouse are touched.
* **Run log**: `ops_run_log` (rows in/out/rejected per source, layer and batch). Quarantine tables show
  rejected rows by rule.
* **Data quality**: daily Telegram report to subscribed chats plus immediate 🚨 on critical failures.
  On-demand `/dq` from chat.
* **Integrations**: `sync_runs` table + Grafana "Sync job runs" panel and failure annotations.

## Refresh schedules

Defined in [`deploy/schedules.yml`](../deploy/schedules.yml) (enabled in DEV and PROD), applied by `deploy.py`:
`PL_Master_Daily` daily 06:15 America/New_York (TLC monthly files, GDP, FX, all layers, warehouse),
`PL_Refresh_Hourly` hourly (air quality + weather → silver → affected gold models → warehouse).
TLC files appear with a ~2 month lag, so the plan step simply finds nothing new on most days.
`NB_30_Build_Gold` ends by refreshing the `LH_Gold` SQL endpoint metadata, so the warehouse load in
both pipelines always reads the latest Delta versions.
