# 🌉 Bridge Structural Health Monitoring — Streaming Lakehouse Pipeline

An end-to-end **streaming data pipeline** on Databricks that simulates IoT sensors on five major European bridges, ingests their readings with **Auto Loader**, refines them through a **medallion architecture** using **Lakeflow Declarative Pipelines (DLT)**, and surfaces 10-minute structural-health metrics in an **AI/BI dashboard**.

Built as a hands-on project to learn production-grade streaming patterns: incremental file ingestion, data-quality expectations, watermarks, and multi-stream stateful joins.

![Architecture](docs/architecture.png)

---

## Tech Stack

| Layer | Technology |
|---|---|
| Platform | Databricks Free Edition (serverless, Unity Catalog) |
| Orchestration | Lakeflow Declarative Pipelines (DLT, Python API) |
| Ingestion | Auto Loader (`cloudFiles`, JSON, schema hints) |
| Storage | Delta Lake, Unity Catalog Volumes |
| Processing | Spark Structured Streaming |
| Data quality | DLT expectations (`expect`, `expect_or_drop`) |
| Serving | Databricks AI/BI Dashboards |

---

## Architecture Decisions

These are the *why* behind the design — not just the features.

**Auto Loader over direct Delta reads.** The generator writes newline-delimited JSON files to a Unity Catalog Volume — the way real sensor fleets deliver data (files landing in object storage, no Spark on the edge). Auto Loader gives incremental file discovery with exactly-once checkpointing, schema hints (JSON otherwise infers everything as strings), and a `_rescued_data` column that captures malformed records instead of failing the stream.

**A 2-minute watermark.** The generator injects up to 60 seconds of artificial event-time latency. A 2-minute watermark tolerates the worst-case lateness with headroom, while keeping streaming state small and letting 10-minute windows finalize promptly.

**Joining aggregated streams on the `window` column.** The gold table joins three windowed aggregations (temperature, vibration, tilt) stream-to-stream.

**Stream-static join for enrichment.** Silver tables join each streaming feed against a small materialized view of bridge metadata (name, location, span, opening year). 

**Expectations at the silver boundary.** Bronze stays raw and unopinionated (audit trail); validation happens on promotion to silver:

| Table | Expectation | Action |
|---|---|---|
| all silver | `event_time IS NOT NULL` | drop row |
| temperature | `temperature BETWEEN -20 AND 60` | warn (tracked in metrics) |
| vibration | `vibration BETWEEN 0 AND 0.1` | warn |
| tilt | `tilt_angle BETWEEN -0.005 AND 0.005` | warn |

---

## Repository Structure

```
.
├── README.md
├── docs/
│   ├── architecture.svg
│   ├── pipeline_dag.png          # screenshot of the DLT graph
│   └── dashboard.png             # screenshot of the AI/BI dashboard
├── data_generator/
│   └── 00_data_generator.py         # runs as a plain notebook, outside the pipeline
└── transformations/
    ├── 01_bronze_processing             # Auto Loader ingestion
    ├── 02_silver_processing               # enrichment + expectations
    └── 03_gold_processing                 # windowed metrics
```

> The data generator is intentionally **not** part of the DLT pipeline — it simulates an external system and runs as a standalone notebook appending files to the landing Volume.

---

## The Data

Five simulated sensor devices, mapped to five real European bridges:

| bridge_id | Bridge | Location | Type |
|---|---|---|---|
| 1 | Millau Viaduct | Tarn Valley, France | Cable-stayed viaduct |
| 2 | Vasco da Gama Bridge | Lisbon, Portugal | Box girder bridge |
| 3 | Øresund Bridge | Denmark/Sweden | Cable-stayed bridge |
| 4 | 15 July Martyrs Bridge | Istanbul, Turkey | Suspension bridge |
| 5 | Forth Bridge | Firth of Forth, Scotland | Cantilever railway bridge |

Each device emits, every 60 seconds, with up to 60s of simulated event-time latency:

- **temperature** (°C, 19–23)
- **vibration** (g, 0.005–0.05)
- **tilt_angle** (degrees, ±0.005)

---

## Dashboard

The AI/BI dashboard reads `03_gold.bridge_metrics`:

- temperature trends per bridge over time
- latest vibration data per bridge
- latest tilt_angle data per bridge

![Dashboard](docs/dashboard.png)

---

## Lessons Learned

The parts that broke, and why — arguably the most useful section of this repo.

**1. "Output records" in the pipeline DAG ≠ table row counts.**
After some runs, one silver table showed 4× the records of its siblings. The DAG shows *records processed in that update*, not table size — the table had replayed its source from scratch after a checkpoint invalidation (which switching bronze to Auto Loader also triggers, hence one deliberate full refresh). Verified table counts matched with a simple `UNION ALL` count query.

**2. Table naming details matter in DLT.**
A comma typo in `@dlt.table(name="01_bronze,bridge_temperature")` and a misspelled column inside an expectation string (`tilt_anlge`) both fail at pipeline analysis time — expectations are compiled SQL, not comments.

**3. Duplicate function names are a silent trap.**
Copy-pasting table definitions left three functions all named `bronze_bridge_temperature`. With explicit `name=` arguments DLT can still register all three, but it is fragile and makes stack traces useless. Every dataset function now has a unique name.

---

## Running It Yourself

1. Create a [Databricks Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition) account.
2. Create the catalog, schemas, and landing Volume:
   ```sql
   CREATE CATALOG bridge_monitoring;
   CREATE SCHEMA bridge_monitoring.`00_landing`;
   CREATE SCHEMA bridge_monitoring.`01_bronze`;
   CREATE SCHEMA bridge_monitoring.`02_silver`;
   CREATE SCHEMA bridge_monitoring.`03_gold`;
   CREATE VOLUME bridge_monitoring.`00_landing`.streaming;
   ```
3. Run `generator/data_generator.py` as a notebook on serverless compute and leave it running.
4. **Jobs & Pipelines → New → ETL Pipeline**, add the three files under `transformations/`, set default catalog `bridge_monitoring`, and run.
5. Build the dashboard from **Dashboards → Create dashboard** against `03_gold.bridge_metrics`.