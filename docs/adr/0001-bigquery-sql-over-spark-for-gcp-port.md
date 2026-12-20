# 1. BigQuery SQL, not Spark, for the GCP port

Date: 2026-12-13

## Status

Accepted

## Context

The local pipeline is PySpark and runs correctly over 7 quarters. Porting it to GCP
raised the question of which engine should run the transforms there. The obvious answer
was Dataproc Serverless, which runs the existing PySpark almost verbatim. Polars on Cloud
Run was also proposed.

Two measurements changed the picture.

**The working transforms use no Spark-specific capability.** Profiling all 122 code cells
found `udf` and `pandas_udf` only in the Milestone 6 benchmark cells, which exist to
demonstrate that UDFs are slower than native expressions and which have never been run.
The sole `.rdd` call is a one-line maximum over surrogate keys. Everything else is window
functions, broadcast joins, `sequence`/`explode` and `create_map` — all expressible in
SQL. Excluding the never-run benchmarks, nothing requires a Spark engine.

**The backfill window tripled.** Changing the ingestion script to start at 2021 takes the
scope from 7 quarters to 24, approximately 89M fact rows and 15 GB of raw TSV,
extrapolated from measured per-quarter volume. It grows by one quarter every three months
and the pipeline is to run twice weekly.

The restatement history compounds this: a fact has been observed with 16 versions, and
history grows superlinearly with backfill depth because older facts have had longer to be
restated.

## Decision

Transforms are BigQuery SQL. Cloud Storage holds the raw landing zone; BigQuery holds
Bronze through the star schema. Ingestion stays as the existing bash script on a Cloud
Run job. Dataproc Serverless is recorded as a fallback for Bronze ingestion only, if the
staging-plus-cast-predicate approach to the dead-letter quarantine proves inadequate.

## Consequences

**Gained.** No memory ceiling as the backfill deepens. Partition-level reprocessing of a
single revised quarter, which batch loading into partitions makes a free operation.
`QUALIFY` and `SAFE_DIVIDE` simplify the restatement dedup and the ratio guards relative
to their PySpark forms. The GCP surface area exercised — partitioning, clustering,
scheduled orchestration — is the surface a backfilling scheduled pipeline actually
depends on, which matters because learning GCP is an explicit goal of this port.

**Lost.** The PySpark implementation does not carry forward to GCP. It remains the local
reference and the teaching artifact in `sec_dw.md`, which is unchanged. Anyone reading
both documents must hold two dialects.

**Rejected: Polars on Cloud Run.** Single-node. The restatement dedup sorts essentially
the whole fact table, putting peak residency at roughly 8–12 GB at today's volume. That
fits a large instance now and tightens every quarter — a rewrite with a known expiry date.
It also teaches least of the three, since the dataframe API is already familiar from
PySpark.

**Rejected: Dataproc Serverless as the primary engine.** Preserves code that the scope
decision already excluded from the port, costs more per run, and is the less idiomatic
answer on GCP. Retained only as a narrow fallback.

**New risks.** The `ddate` string-to-date trap survives the port in a new form:
`SAFE_CAST` to DATE returns NULL silently, exactly as Spark did, while `CAST` raises.
`PARSE_DATE` is the correct conversion and Bronze keeps the column as a string. Separately,
the duplicate-taxonomy-tag fan-out worsens from up to 7x to up to 24x with the deeper
backfill.
