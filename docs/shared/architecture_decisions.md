# Data & AI Platform: deployed Data Platform architecture

The platform consolidates data from a Seller's five Channels into three layers: Bronze, Silver,
Gold. The [deployment diagram](../diagrams/architecture-data.png) shows the containers and data
flows; the [terminology](terminology.md) defines the layers and business objects.

## Iceberg, object storage and the REST catalog

Lakehouse tables use Iceberg with data stored on S3 on AWS (MinIO in the local Compose stack); Lakekeeper provides the
REST catalog and stores operational metadata in PostgreSQL. Spark handles Batch processing,
and Trino reads the tables through the catalog. Configuration and the measurements that were run are recorded in
[Spark](../data-platform/reference/spark.md), [Storage](../data-platform/data_storage.md) and [Trino](../data-platform/reference/trino.md).

Bronze keeps the source JSON payload and provenance. The two Amazon schemas, which differ in names
and structure, are handled explicitly in Silver with two parse schemas, column
normalization and then dedup; the table format's schema evolution does not perform
this payload mapping by itself. Amazon SCD2 takes the versions observed in Bronze
and does not reconstruct states that were never exported.

## The warehouse is a query-serving copy

Gold Iceberg is the primary output. `dp4_warehouse` exports the last 30 days of the five-Channel Gold fact to
the PostgreSQL warehouse (`warehouse.fact_order_lines_30d_dp2`) for fast per-SKU lookups; the full history
stays in Iceberg. The export is write-audit-publish: it writes a staging table, reconciles row counts per
Channel, builds the index, then swaps the table in one transaction, so a failed run leaves the old copy
serving. The index DDL, EXPLAIN and the same-SKU comparison are in
[Storage](../data-platform/data_storage.md) and [Extension mechanisms](../data-platform/reference/data_integration.md).

## Orchestration and governance

Airflow's `dp_nightly` runs DP1 sources → Bronze, DP2 Bronze → Silver/Gold/SCD2, DP3 offline features,
DP4 Gold → warehouse and DP3 return labels, with Validate after each stage; Walmart CDC runs beside the chain. Connections/Variables
are stored in Airflow to be shared across DAGs. Lakehouse jobs write the table and then Validate (Iceberg
keeps the previous snapshot for rollback); only the warehouse export uses write-audit-publish.

DataHub receives lineage from the publisher script and, on every run, the result (pass or fail) of each
Validate task, sent by the Spark operator. See [Airflow](../data-platform/pipeline_orchestration.md) and [DataHub](../data-platform/data_governance.md).

## Data scope and resources

The Batch manifest records 100,012,790,412 bytes for Amazon, Walmart and SKUs. The local default runs 10 days
of Amazon; AWS reads the full range (`platform_dp1_amazon_window_days=0`). Flink runs the always-on Bronze
stream and the 5-minute order counts; the earlier baseline, late-arrival, dedup and window proofs are in
`flink_jobs/evidence/` and recorded in [Flink](../data-platform/reference/flink.md).

Services are started in groups to fit the RAM and disk of a development machine. Do not
start the whole Compose stack when you only need to rerun one proof; the commands naming the exact
services are in each component's docs. Status and evidence are
summarized in the Data Platform status (archived in git tag `v2-archive`) and [evidence](../data-platform/evidence.md).
