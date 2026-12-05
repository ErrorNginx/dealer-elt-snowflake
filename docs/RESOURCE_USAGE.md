# Resource usage (measured)

All numbers below come from real `docker stats --no-stream` runs (`make stats`),
not estimates.

## Host

- CPU: Intel i3-10100 (4C/8T), RAM 16 GB (+8 GB swap)
- Ubuntu 26.04.1, Docker Engine 29.10.1, Compose 5.8.1
- Other Docker stacks stopped during measurement

## 2026-12-05 10:22–10:24 WIB — Block 1, idle stack

State: all 5 services healthy, `healthcheck_local` ran once a few seconds before
the first sample, no DAG running during sampling. Three samples, 30 s apart.

| Container | Sample 1 | Sample 2 | Sample 3 | `mem_limit` |
|---|---:|---:|---:|---:|
| airflow-scheduler | 375.1 MiB | 375.8 MiB | 376.5 MiB | 2 GiB |
| airflow-apiserver | 318.9 MiB | 318.8 MiB | 318.8 MiB | 1 GiB |
| airflow-triggerer | 242.9 MiB | 243.0 MiB | 242.5 MiB | 768 MiB |
| airflow-dag-processor | 217.9 MiB | 218.1 MiB | 217.9 MiB | 1 GiB |
| postgres | 57.2 MiB | 56.6 MiB | 56.4 MiB | 512 MiB |
| **Total** | **≈1,212 MiB** | **≈1,212 MiB** | **≈1,212 MiB** | 5.25 GiB |

Idle CPU: 2–8 % per container (scheduler highest).

### Why these memory limits

- Limits are set well above the measured idle usage (2–9x) so they only act as
  a safety net against a runaway process, not as a squeeze that causes OOM kills.
- The **scheduler** gets the largest limit (2 GiB) because with LocalExecutor
  every task process (later: dbt via Cosmos, dlt loads, pandas) runs inside it.
- RAM savers applied in `docker/docker-compose.yml`: LocalExecutor (no Celery,
  Redis, worker, Flower), `AIRFLOW__API__WORKERS=1`,
  `AIRFLOW__DAG_PROCESSOR__PARSING_PROCESSES=1`, `AIRFLOW__CORE__PARALLELISM=4`,
  example DAGs disabled.

## 2026-12-05 11:26 WIB — Block 2, after Snowflake checks

State: ~1 min after a `snowflake_healthcheck` run; a verification script had
just run inside the scheduler container (explains its higher CPU). One sample.

| Container | RAM | `mem_limit` | CPU |
|---|---:|---:|---:|
| airflow-scheduler | 422.6 MiB | 2 GiB | 27.5 % |
| airflow-apiserver | 317.8 MiB | 1 GiB | 0.1 % |
| airflow-dag-processor | 240.1 MiB | 1 GiB | 13.7 % |
| airflow-triggerer | 242.9 MiB | 768 MiB | 1.8 % |
| postgres | 54.2 MiB | 512 MiB | 2.7 % |
| **Total** | **≈1,278 MiB** | | |

## 2026-12-05 12:13 WIB — Blocks 3–4, idle after ingestion

State: 3 business days generated and ingested, no DAG running. One sample.

| Container | RAM | `mem_limit` |
|---|---:|---:|
| airflow-scheduler | 442 MiB | 2 GiB |
| airflow-apiserver | 321 MiB | 1 GiB |
| airflow-triggerer | 244 MiB | 768 MiB |
| airflow-dag-processor | 221 MiB | 1 GiB |
| postgres | 65 MiB | 512 MiB |
| **Total** | **≈1,293 MiB** | |

## 2026-12-05 — Block 4, peak during `ingest_sources`

State: rerun of `ingest_sources` for 2026-12-03 (7 file loads mapped, dlt OLTP +
FX loads, stream/task deploy, `EXECUTE TASK ... AWAIT`, bronze checks).
47 `docker stats` samples taken during the run; the table shows the **maximum
per container** (the maxima did not necessarily happen at the same moment).

| Container | Peak RAM | `mem_limit` |
|---|---:|---:|
| airflow-scheduler | 979.9 MiB | 2 GiB |
| airflow-triggerer | 361.4 MiB | 768 MiB |
| airflow-dag-processor | 338.5 MiB | 1 GiB |
| airflow-apiserver | 322.6 MiB | 1 GiB |
| postgres | 69.1 MiB | 512 MiB |
| **Sum of peaks** | **≈2,072 MiB** | 5.25 GiB |

The scheduler roughly doubles while tasks run because LocalExecutor runs every
task process (pandas, dlt, Snowflake connector) inside that container; it still
peaks at under half of its 2 GiB limit.

## 2026-12-05 — Block 5, peak during `dbt_transform` (Cosmos)

State: one `dbt_transform` run (22 tasks: freshness + 20 dbt nodes + governance
test; `parallelism = 4`, each task is a `dbt build` subprocess). 24 samples, 2 s
apart; maximum per container. Run time 94 s.

After multi-parent tests were detached into their own tasks
(`should_detach_multiple_parents_tests`), the DAG has 33 tasks; a run on the
rebuilt image took 122 s (2026-12-05 13:35 WIB).

| Container | Peak RAM | `mem_limit` |
|---|---:|---:|
| airflow-scheduler | 1,178.6 MiB | 2 GiB |
| airflow-triggerer | 327.3 MiB | 768 MiB |
| airflow-apiserver | 322.7 MiB | 1 GiB |
| airflow-dag-processor | 315.2 MiB | 1 GiB |
| postgres | 76.2 MiB | 512 MiB |
| **Sum of peaks** | **≈2,220 MiB** | 5.25 GiB |

## 2026-12-05 — Block 6, peak during `make demo` (day 2026-12-04)

State: `generate_daily` + `ingest_sources` + `dbt_transform` (that first run
failed on a test-ordering issue, fixed afterwards). 41 samples, 3 s apart.

| Container | Peak RAM |
|---|---:|
| airflow-scheduler | 1,106.9 MiB |
| airflow-dag-processor | 454.0 MiB |
| airflow-triggerer | 360.3 MiB |
| airflow-apiserver | 321.8 MiB |
| postgres | 77.6 MiB |
| **Sum of peaks** | **≈2,321 MiB** |

Full chain per business day (generate → ingest → dbt → export), measured for
2026-12-05: **253 s** wall time.

## 2026-12-05 13:28 WIB — idle after Blocks 5–6

| Container | RAM |
|---|---:|
| airflow-scheduler | 458.5 MiB |
| airflow-apiserver | 323.8 MiB |
| airflow-dag-processor | 288.3 MiB |
| airflow-triggerer | 243.8 MiB |
| postgres | 73.7 MiB |
| **Total** | **≈1,388 MiB** |

Conclusion: the whole stack peaks at ≈2.3 GiB on a 16 GB machine; the
scheduler (where LocalExecutor runs dbt/dlt/pandas) never used more than 58 %
of its 2 GiB limit.
