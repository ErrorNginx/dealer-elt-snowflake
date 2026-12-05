# Dealer ELT on Snowflake

> **Portfolio demo — synthetic data, not client work.**

An end-to-end ELT platform for a fictional automotive dealer & spare-parts
network. It ingests multi-format daily dealer files (CSV / XLSX / JSON /
Parquet), an operational Postgres workshop database (incremental) and a public
FX-rate API into an **Iceberg bronze layer** on Snowflake, models it with
**tested dbt** (orchestrated by **Airflow 3 + Astronomer Cosmos**), and delivers
governed marts plus a **daily CSV feed for finance** — with cost guardrails
(XS warehouses, 60 s auto-suspend, a resource monitor).

**Analogy.** Five dealers each send their daily sales in their own format and
language, like five suppliers delivering to one warehouse with different
labels. BRONZE is the receiving dock (keep every delivery as it arrived),
SILVER the sorting room (fix duplicates, wrong labels, mixed date formats),
GOLD the shop floor (clean shelves finance and analysts use).

## Architecture

```mermaid
flowchart LR
  F["Dealer files<br/>CSV · XLSX · JSON · Parquet"] -- "PUT + COPY INTO" --> B[("BRONZE<br/>Iceberg")]
  P[("Workshop Postgres")] -- "dlt incremental" --> L["LANDING<br/>change log"]
  X["FX API (ECB)"] -- "dlt" --> L
  L -- "Stream + Task MERGE" --> B
  B -- "dbt (Cosmos)" --> S[("SILVER")] --> G[("GOLD<br/>dims · facts · Dynamic Table<br/>secure view")]
  G -- "COPY INTO @stage + GET" --> E["Finance CSV<br/>+ manifest"]
```

Details, DAG list, idempotency table and design decisions:
[ARCHITECTURE.md](ARCHITECTURE.md). Sources and injected data problems:
[DATA_SOURCES.md](DATA_SOURCES.md). Snowflake features used (and the ones
Standard Edition lacks): [SNOWFLAKE_FEATURES.md](SNOWFLAKE_FEATURES.md).

## What it shows

| | |
|---|---|
| Config-driven ingestion | one YAML block per dealer feed (`config/sources.yaml`) drives both the generator and the `COPY INTO` builder |
| Lakehouse + warehouse | BRONZE = Snowflake-managed **Iceberg**; SILVER/GOLD = native tables |
| Change data | dlt incremental extract → append-only **stream** → **task** `MERGE` (latest row per key) |
| Modelling | SCD2 customers (dbt snapshot) and part prices, incremental facts, `ASOF JOIN` for FX, 1 **Dynamic Table** |
| Data quality | 70+ dbt tests, labelled dirty data reconciled in tests, every result stored in `META.DQ_RESULTS` |
| Governance | 4 roles, **secure view** masks PII for analysts (proof DAG), test that blocks PII in GOLD |
| Delivery | daily CSV via `COPY INTO @stage` + manifest (row count, SHA-256, `HASH_AGG`) |
| Operations | zero-copy **DEV clone**, **Time Travel** restore demo, safe reruns end to end |
| Cost | XS warehouses, auto-suspend 60 s, resource monitor; real credit numbers in [COSTS.md](COSTS.md) |

## Results (measured on 2026-12-05)

- 5 business days, full chain (`generate → ingest → dbt → export`):
  **253 s per day**; whole stack peaks at **≈2.3 GiB RAM**
  ([docs/RESOURCE_USAGE.md](docs/RESOURCE_USAGE.md)).
- Snowflake credits for Blocks 2–6 (incl. reruns and demos): **1.37** on the
  resource monitor ([COSTS.md](COSTS.md)).
- Rerunning a whole day leaves every table count unchanged and produces a
  byte-identical finance CSV.
- SILVER removed exactly the 19 labelled duplicate lines (769 → 750) and flagged
  the 18 labelled missing quantities.

## Screenshots

**Airflow 3 — all DAGs** (pipeline + demo DAGs, owner `data-eng`, tagged)

![Airflow DAG list](docs/screenshots/01-airflow-dags.png)

**Cosmos renders every dbt model, snapshot and multi-parent test as its own task**
(one run in red: the test-ordering issue found and fixed in Block 5)

![dbt_transform task group](docs/screenshots/02-airflow-cosmos-graph.png)

**Run history of `dbt_transform`**

![dbt_transform overview](docs/screenshots/03-airflow-grid.png)

**dbt lineage: BRONZE sources → SILVER → snapshot / GOLD → aggregates**
([live docs](https://errornginx.github.io/dealer-elt-snowflake/))

![dbt lineage](docs/screenshots/04-dbt-lineage.png)

**Query attribution per role via `QUERY_TAG`** (Snowsight shows times in its
default session time zone, UTC-8)

![Query history by tag](docs/screenshots/05-snowsight-query-history.png)

**BRONZE Iceberg tables in Snowsight** (synthetic customers; this schema is not
granted to analysts)

![BRONZE schema](docs/screenshots/06-snowsight-iceberg-bronze.png)

**Dynamic Table `GOLD.AGG_DAILY_DEALER_REVENUE_IDR`** — the source of the finance feed

![Dynamic table](docs/screenshots/07-snowsight-dynamic-table.png)

**Governance proof: the same secure-view query as `R_TRANSFORMER` and `R_ANALYST`**

![Governance proof](docs/screenshots/08-governance.png)

## Tech stack

| Component | Version | Notes |
|---|---|---|
| Apache Airflow | 3.4.0 (image `apache/airflow:3.4.0-python3.12`) | LocalExecutor, official constraints file |
| Python | 3.12 | |
| Snowflake provider / Postgres provider | 6.20.0 / 7.1.1 | pinned to Airflow 3.4.0 constraints |
| Astronomer Cosmos | 1.16.0 | `DbtTaskGroup`, `TestBehavior.BUILD`, dbt as subprocess |
| dbt-core / dbt-snowflake | 1.12.8 / 1.12.6 | own virtualenv, fully locked (`docker/constraints-dbt.txt`) |
| dbt_utils | 1.4.2 | |
| dlt | 1.33.0 | extras: snowflake, postgres |
| Faker / pandas / pyarrow / openpyxl | 40.69.0 / 3.1.0 / 25.0.1 / 3.1.5 | synthetic data, XLSX → Parquet |
| Postgres | 16.16 | Airflow metadata + `workshop_oltp` source DB |
| ruff / sqlfluff / pytest | 0.17.6 / 4.6.0 / 9.2.0 | CI |

## How to run

Requirements: Docker Engine + Compose v2, GNU make, `openssl`, and a Snowflake
account (a trial works; Standard Edition is enough).

1. **Snowflake (once, by an admin in Snowsight, "Run All")**
   - `snowflake/00_account_setup.sql` — roles, warehouses, resource monitor,
     database, service user (paste the public key from `secrets/README.md`).
   - `snowflake/02_delivery_grants.sql` — DEV clone, analyst warehouse, proof
     role, usage views.
2. **Local stack**
   ```bash
   cp .env.example .env                  # fill in every CHANGE_ME value
   git config core.hooksPath .githooks   # gitleaks pre-commit hook
   make build && make up                 # Airflow UI: http://localhost:8085
   make deploy-sql                       # stages, formats, BRONZE Iceberg tables, grants
   ```
3. **Data**
   ```bash
   make demo                             # 2026-12-01..03: generate -> ingest -> dbt -> export
   make demo DAYS="2026-12-04 2026-12-05"
   ```
4. **Demos and checks**
   ```bash
   make governance-proof   # secure view as R_TRANSFORMER vs R_ANALYST
   make dev-clone          # DEALER_DEV zero-copy clone + dbt --target dev
   make recovery-demo      # Time Travel restore, DROP/UNDROP
   make costs              # credits from ACCOUNT_USAGE
   make test lint stats    # pytest, ruff + sqlfluff, RAM snapshot
   ```

Exports land in `exports/finance/dt=YYYY-MM-DD/` (CSV + `manifest.json`) and in
`@DEALER_PROD.EXPORT.STG_FINANCE`. `make help` lists every target.

## CI

`.github/workflows/ci.yml`: ruff, sqlfluff (Snowflake DDL + dbt models/tests),
pytest with Airflow 3.4 (DAG integrity incl. the Cosmos DAG), `dbt deps` +
`dbt parse`. None of this needs Snowflake, so CI keeps working after the trial.
A `dbt build --target dev` job runs only when the repository variable
`SNOWFLAKE_CI_ENABLED` is `true` (secrets `SNOWFLAKE_ACCOUNT`,
`SNOWFLAKE_USER`, `SNOWFLAKE_PRIVATE_KEY`).
`.github/workflows/dbt-docs-pages.yml` publishes dbt docs (lineage) to GitHub
Pages (enable Pages with source "GitHub Actions").

## Repository layout

```
config/       sources.yaml — every feed, entity, OLTP table and the FX source
generator/    synthetic dealer files (seeded) + workshop day simulation
oltp/         workshop database schema
ingestion/    file loader (PUT/COPY), dlt pipelines, finance export, cost report
dags/         Airflow DAGs (see ARCHITECTURE.md)
dbt/          models/silver, models/gold, snapshots, tests, macros
snowflake/    numbered DDL scripts (00/02 run by an admin, 10/20/30/40 by Airflow)
docker/       Compose stack, image, pinned requirements
tests/        pytest (DAG integrity, generator, COPY builder, export)
ci/           sqlfluff stand-ins for dbt_utils (lint only)
docs/         resource measurements
secrets/      local-only key material (git-ignored, see secrets/README.md)
```

## Limitations

- **Standard Edition / trial:** no masking or row access policies, no
  materialized views, no Data Metric Functions, Time Travel max 1 day, no
  external network access (so Airflow fetches the FX API). Workarounds are
  listed in [SNOWFLAKE_FEATURES.md](SNOWFLAKE_FEATURES.md).
- Data volumes are small (hundreds of rows per day) — the point is the design,
  not scale. `SCALE` in `.env` multiplies volumes.
- Runs on one PC with LocalExecutor; no high availability.
- Parts stock movement covers outbound movements only (no inbound feed yet).
- The planned bonus (same dbt project as a *dbt Project on Snowflake*) is not
  built.

## Production notes

What would change before running this for a real client:

1. **Secrets.** The private key is a file mounted read-only from `secrets/`.
   In production it would live in a secret manager (e.g. AWS Secrets Manager,
   Azure Key Vault, HashiCorp Vault) and reach Airflow through an
   [Airflow secrets backend](https://airflow.apache.org/docs/apache-airflow/stable/security/secrets/secrets-backend/index.html),
   so no key or connection string sits on disk or in environment variables.
2. **Key rotation.** Snowflake allows two public keys per user
   (`RSA_PUBLIC_KEY` and `RSA_PUBLIC_KEY_2`). Rotation without downtime: set the
   new key in the free slot, switch the clients, then unset the old one
   ([key-pair rotation](https://docs.snowflake.com/en/user-guide/key-pair-auth)).
3. **Prefer workload identity over long-lived keys.** Snowflake
   [workload identity federation](https://docs.snowflake.com/en/user-guide/workload-identity-federation)
   lets a workload authenticate with its platform identity (AWS IAM role,
   Microsoft Entra ID, Google Cloud service account, GitHub/GitLab OIDC), which
   removes stored passwords and key pairs altogether. On a cloud-hosted Airflow
   or in CI this would replace the key file.
4. **Separate deploy and runtime identities.** Here `SVC_AIRFLOW` also holds
   `R_PIPELINE_ADMIN` so one `make` command can deploy DDL — a demo shortcut.
   In production, DDL would be deployed by a CI/CD identity (e.g. on merge to
   main), and the runtime user would only have `R_LOADER` / `R_TRANSFORMER`.
   The same applies to `R_ANALYST`, granted to the service user only to run
   the governance proof.

## Credits

The initial project structure was inspired by the Dibimbing data-engineering
project template. All code, data and design in this repository are original.

## License

MIT — see [LICENSE](LICENSE).
