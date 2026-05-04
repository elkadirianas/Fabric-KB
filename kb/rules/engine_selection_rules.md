# Engine Selection Rules

## Purpose
Microsoft Fabric offers multiple compute engines for ingestion. Choosing the wrong one
causes performance problems, unnecessary costs, or missing functionality.
This document gives the AI clear criteria for selecting the right engine per scenario.

---

## Engine 1 — Copy Activity (ADF-style)

### Best for
- Straightforward data movement with no or minimal transformation
- Any file format to any sink without needing to parse content
- Moving data between systems where both are supported connectors
- Single files or moderate file counts (up to ~100 files per run)
- When latency matters and you want to avoid Spark startup time (~30-90 seconds overhead)

### Supported transformations (limited)
- Column mapping and renaming
- Type conversion (basic)
- Adding static literal columns
- Filtering rows via source query (push-down to source)

### NOT suitable for
- Complex business logic
- Window functions, aggregations across the full dataset
- Joining multiple sources
- Schema drift requiring dynamic column handling
- Files > 10GB where Spark parallelism is needed

### Fabric-specific notes
- Copy Activity does NOT require a Spark cluster — it uses the pipeline runtime
- Fastest option for simple movement: starts in seconds
- Use "enableStaging" = false unless cross-region copy requires it

### Decision signals
```
file_count <= 100 AND transformation_complexity = "none/simple" AND size_per_file_gb < 5
→ Copy Activity
```

---

## Engine 2 — Spark Notebook (PySpark)

### Best for
- Large files (> 500MB each) where parallelism matters
- Complex transformations: joins, window functions, aggregations, deduplication at scale
- Schema evolution: reading mixed schemas across many files
- Writing optimized Delta tables (Z-ordering, OPTIMIZE, VACUUM)
- When you need full Python ecosystem (pandas, custom libraries, ML inference during ingestion)
- Processing thousands of files in a single read (spark can glob entire folders)

### Key patterns in Fabric Notebooks
- Read from Lakehouse Files: `spark.read.format("csv").load("Files/bronze/orders/")`
- Write Delta to Lakehouse Tables: `df.write.format("delta").mode("overwrite").saveAsTable("silver_orders")`
- Use `notebookutils.fs.ls()` for file listing instead of Get Metadata activity
- Parameterize notebooks with `notebookutils.notebook.run()` parameters or pipeline parameters passed via Notebook Activity

### NOT suitable for
- Small files where Spark startup cost (30-90s) dominates total runtime
- Simple copy-only operations — Copy Activity is faster and cheaper
- Interactive/ad-hoc where a user is waiting — Spark cold start adds latency

### Decision signals
```
total_size_gb > 2 OR transformation_complexity = "complex" OR file_count > 500
→ Spark Notebook
```

---

## Engine 3 — Dataflow Gen2

### Best for
- Business users or analysts building ingestion without code
- SaaS connectors not available in Copy Activity (Salesforce, Dynamics, SharePoint Lists, Google Analytics)
- Excel and multi-sheet workbook ingestion
- M-language transformations for non-engineers
- Moderate volume (< 2GB) with GUI-based transform

### NOT suitable for
- High volume (> 5GB will be slow or timeout)
- Custom Python/Spark logic
- Complex orchestration (no native looping or branching in Dataflow itself)
- Production pipelines that need deterministic performance SLAs

### Fabric-specific notes
- Dataflow Gen2 uses a mashup engine, not Spark
- Can write directly to Lakehouse Tables
- Refresh triggered via Data Pipeline using Dataflow Activity — always wrap in a pipeline for scheduling and error handling

### Decision signals
```
source_type IN ("sharepoint", "excel", "salesforce", "dynamics", "google_analytics")
OR has_gateway = true AND connector_not_in_copy_activity = true
OR technical_skill_level = "low"
→ Dataflow Gen2
```

---

## Engine 4 — Eventstream

### Best for
- Continuous/streaming sources: EventHub, Kafka, IoT Hub, Azure Service Bus
- Real-time or near-real-time ingestion (< 1 minute latency)
- Fan-out: same stream to multiple destinations simultaneously (KQL DB + Lakehouse + Reflex alert)
- Volume-based triggering (micro-batch to Lakehouse)

### NOT suitable for
- Batch file-based sources
- One-time or scheduled loads
- Complex multi-source joins (use Spark Structured Streaming in a Notebook instead)

### Fabric-specific notes
- Eventstream is a fully managed service — no cluster management
- Use "Custom endpoint" destination for Lakehouse if you need Delta format
- Eventstream → KQL Database is best for real-time dashboards
- Eventstream → Lakehouse is best for historical analysis alongside real-time

### Decision signals
```
source_type IN ("eventhub", "kafka", "iothub", "servicebus")
OR latency_requirement_minutes < 5
→ Eventstream
```

---

## Engine 5 — Fabric Mirroring

### Best for
- Continuous replication of an entire database into Fabric Lakehouse as Delta tables
- Sources: Azure SQL Database, SQL Server 2022, Cosmos DB, Snowflake
- Eliminates need for CDC pipelines — Mirroring handles it natively
- Near-zero latency replication without writing any pipeline code

### NOT suitable for
- Partial table replication (Mirroring replicates at database level)
- Sources not on the supported list
- When you need transformation during ingestion (Mirroring is raw replication only — add Notebooks downstream)

### Decision signals
```
source_type = "database"
AND source_engine IN ("azure_sql", "sqlserver_2022", "cosmos_db", "snowflake")
AND replicate_entire_database = true
AND has_cdc_requirement = true
→ Fabric Mirroring (no pipeline needed for ingestion layer)
```

---

## Combined Patterns

### Pattern: Orchestration Pipeline + Notebook
Use when you need scheduling, dependencies, error handling (pipeline) AND complex transforms (notebook).
Pipeline handles the "when and what" — Notebook handles the "how".

### Pattern: Pipeline + Copy + Notebook
Copy Activity for raw landing to Bronze, Notebook for Silver transformation.
Most common pattern for database and file sources.

### Pattern: Pipeline + Dataflow + Notebook
Dataflow for SaaS/Excel sources where Copy Activity has no connector.
Notebook for downstream Silver processing.

### Pattern: Eventstream + Notebook (Structured Streaming)
Eventstream for managed ingestion, Spark Structured Streaming Notebook for complex real-time joins or ML inference mid-stream.
