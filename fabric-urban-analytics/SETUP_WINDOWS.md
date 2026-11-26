# Setup guide (Windows, starting from nothing but this folder)

Two stages. Stage A runs the whole platform on your laptop with synthetic data (no cloud account).
Stage B deploys it to a real Microsoft Fabric workspace. Do A first: it proves the code works
before you spend trial capacity.

---

## Stage A - local run (about 20 minutes)

### A1. Use WSL2, not native Windows
Spark + Delta Lake on native Windows needs `winutils.exe`/`HADOOP_HOME` hacks and often fails on
Delta writes. WSL2 (Ubuntu inside Windows) avoids all of that. In **PowerShell as Administrator**:

```powershell
wsl --install -d Ubuntu-24.04
```

Reboot if asked, open "Ubuntu" from the Start menu and create a Linux user.

### A2. Install Java 17, Python tooling and make (inside Ubuntu)

```bash
sudo apt update && sudo apt install -y openjdk-17-jdk-headless python3-venv python3-pip make git
```

```bash
java -version   # must show 17 or newer
```

### A3. Go to the project and install it
Your D: drive is visible as `/mnt/d`. For speed, copy the project into the Linux home folder:

```bash
cp -r /mnt/d/download/fabric-urban-analytics/fabric-urban-analytics ~/fabric-urban-analytics && cd ~/fabric-urban-analytics
```

```bash
python3 -m venv .venv && source .venv/bin/activate
```

```bash
pip install -e ".[dev]"
```

### A4. Run it

```bash
python scripts/generate_fixtures.py          # synthetic API responses -> tests/fixtures/http
```

```bash
ua validate                                  # expect: 6 sources, 12 gold models, env=local: OK
```

```bash
make run                                     # bronze -> silver -> GX checks -> gold into ./.lake
```

```bash
make dq                                      # data quality report -> reports/dq.html
```

```bash
pytest -m "not postgres"                     # unit + Spark end-to-end tests
```

The first Spark start downloads the Delta Lake jars from Maven Central (internet needed, ~1 min).
Note: `--env` is a global flag and goes **before** the subcommand: `ua --env local run ...`.

Open the report from Windows: `explorer.exe reports`.

---

## Stage B - deploy to Microsoft Fabric

### B1. Get a Fabric trial
* Go to https://app.fabric.microsoft.com and start the free 60-day trial (account menu -> *Start trial*).
* Fabric needs a **work or school (Microsoft Entra) account**. Personal Gmail/Outlook.com accounts do
  not work. Try your university account first; if its tenant blocks Fabric, create a free
  Microsoft 365 developer tenant or ask the person who gave you this project for an account.

### B2. Create the workspace
* *Workspaces -> New workspace*, name it exactly **`UrbanAnalytics-Dev`** (it must match
  `src/urban_analytics/conf/environments/dev.yml`), license mode **Trial**.
* Copy the workspace ID from the browser URL: `.../groups/<WORKSPACE_ID>/...`.

### B3. Create the taxi HTTP connection
*Settings (gear) -> Manage connections and gateways -> New -> Cloud*:
type **HTTP**, URL `https://d37ci6vzurychx.cloudfront.net`, authentication **Anonymous**.
Save, then copy its **Connection ID**.

### B4. Install deploy tools and sign in (inside Ubuntu, in the project folder)

```bash
curl -sL https://aka.ms/InstallAzureCLIDeb | sudo bash
```

```bash
az login --allow-no-subscriptions     # no Azure subscription needed; sign in with the Fabric account
```

```bash
pip install build ".[deploy]" azure-storage-file-datalake && python -m build --wheel
```

No service principal is needed: `deploy/deploy.py` falls back to your `az login` session.

### B5. First deploy
The Warehouse SQL endpoint does not exist until the first deploy, so use a placeholder now:

```bash
export FABRIC_TLC_CONNECTION_ID="<connection id from B3>"
export FABRIC_WAREHOUSE_SQL_ENDPOINT="pending"
python deploy/deploy.py --environment DEV --workspace-id "<workspace id from B2>" --wheel dist/urban_analytics-1.0.0-py3-none-any.whl
```

### B6. Second deploy with the real Warehouse endpoint
In Fabric open **WH_Gold -> Settings -> SQL endpoint**, copy the connection string, then:

```bash
export FABRIC_WAREHOUSE_SQL_ENDPOINT="<xxxx.datawarehouse.fabric.microsoft.com>"
python deploy/deploy.py --environment DEV --workspace-id "<workspace id>" --wheel dist/urban_analytics-1.0.0-py3-none-any.whl
```

### B7. Bind the Dataflows
* Get a free OpenAQ API key: https://explore.openaq.org (register -> account -> API key).
* Open **DF_OpenAQ**, **DF_WorldBank_GDP** and **DF_ECB_FX** one by one. When prompted, create /
  bind the web connections (anonymous for World Bank and ECB). In DF_OpenAQ set the
  `OpenAQApiKey` parameter. Save and publish each one.
* Key Vault (from `dev.yml`) is optional here: in Fabric, OpenAQ is ingested by the Dataflow,
  not the notebook, so the notebook never asks for the key.

### B8. Initialise and load data
1. Run notebook **NB_00_Setup** once (validates metadata, creates folders).
2. Run pipeline **PL_Master_Daily** with parameter `start_date = 2025-01-01`.
   The default in `dev.yml` is 2023-01-01; a shorter window saves trial capacity and time.
3. Check: LH_Silver/LH_Gold tables are populated, `WH_Gold` has rows in `dw.FactTaxiDaily`,
   and `NB_50_Data_Quality` passes.

Schedules stay **disabled** in DEV (`deploy/schedules.yml`), so nothing burns capacity on its own.

### B9. Dashboards (optional)
* Power BI: *New report -> OneLake data hub -> WH_Gold*, use the `rpt.vw_*` views
  (TaxiDaily, AirQualityDaily, MobilityAirQualityDaily, EconomicImpactMonthly).
* Or run **NB_40_Analytics** for notebook charts.

---

## Optional: external integrations (Grafana + Telegram DQ bot)
Needs Docker Desktop with the WSL2 backend.

```bash
cd integrations && cp .env.example .env
```

Fill in `.env` (change the passwords; Telegram token from @BotFather), then:

```bash
docker compose up -d --build
```

Details: `docs/integrations.md`.

## Troubleshooting
| Symptom | Fix |
|---|---|
| `ua: error: unrecognized arguments: --env` | Put `--env` before the subcommand: `ua --env local run` |
| `JAVA_GATEWAY_EXITED` | Java missing or < 17, or no internet for the Delta jar download |
| Spark out of memory locally | `export UA_SPARK_DRIVER_MEMORY=2g` |
| Deploy 401/403 | `az login` again with the same account that owns the workspace |
| Notebook cannot find workspace | Workspace name must be exactly `UrbanAnalytics-Dev` |
