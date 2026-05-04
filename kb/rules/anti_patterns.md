# Anti-Patterns — What the AI Must Never Do

## Purpose
These are the most common mistakes in Fabric ingestion pipelines. The AI must recognize
when a scenario could tempt one of these patterns and actively avoid them.

---

## Anti-Pattern 1 — Skipping the Bronze Layer

### What it looks like
Pipeline reads from source and writes directly to a Silver Delta table.

### Why it's dangerous
- If the Silver transform has a bug, you have no raw data to replay from
- You cannot audit what data arrived from the source vs what your transform produced
- Reprocessing requires going back to the source system (may not be available, may have changed)
- Violates the medallion architecture which all downstream consumers expect

### Rule
ALWAYS land raw data in Bronze first (Lakehouse Files section, original format preserved).
THEN transform to Silver in a separate step (Notebook Activity or second pipeline).
Bronze = immutable raw copy. Silver = clean, typed, deduplicated.

---

## Anti-Pattern 2 — Row-by-Row Processing in Spark

### What it looks like
```python
# WRONG
for row in df.collect():
    process(row)

# ALSO WRONG
df.foreach(lambda row: write_to_db(row))
```

### Why it's dangerous
- `collect()` pulls the entire dataset to the driver node — causes OOM on large data
- Destroys all parallelism — Spark becomes slower than a single-threaded script
- Will timeout or fail on any dataset > a few hundred thousand rows

### Rule
Always use DataFrame operations, SQL transformations, or vectorized UDFs.
If you need to call an external system per record, use `mapPartitions()` not `foreach()`.

---

## Anti-Pattern 3 — Hardcoded Credentials

### What it looks like
```json
"typeProperties": {
  "connectionString": "Server=myserver;Database=mydb;User Id=admin;Password=P@ssw0rd123;"
}
```

### Why it's dangerous
- Credentials visible in pipeline JSON exported from Fabric
- Credentials appear in run logs and audit trails
- Password rotation requires editing every pipeline

### Rule
Always use Linked Services with Key Vault reference, Managed Identity, or
Fabric connection references. Never put passwords, tokens, or connection strings inline.

---

## Anti-Pattern 4 — Full Reload on Large Tables

### What it looks like
- A 50GB table with a `modified_at` column that is being fully reloaded every hour
- A pipeline with `DELETE FROM silver_orders; INSERT INTO silver_orders SELECT * FROM source`

### Why it's dangerous
- Wastes compute and source system load
- Causes table downtime during reload (consumers read empty or partial table)
- Increases cost dramatically at scale

### Rule
If the table has an incremental column and is > 2GB, use watermark incremental load.
Full reload is only acceptable when: no incremental column exists AND table is < 5GB.

---

## Anti-Pattern 5 — Updating Watermark Before Validating Copy Success

### What it looks like
```
CopyData → UpdateWatermark → ValidateRowCount
```

### Why it's dangerous
- If copy partially succeeded (100K of 500K rows), watermark is advanced
- Next run starts from the advanced watermark — the 400K rows are permanently lost

### Rule
Watermark update must ALWAYS be the LAST step and ONLY on success path:
```
CopyData → ValidateRowCount → UpdateWatermark
                ↓ OnFailure
           LogError (watermark NOT updated — next run will retry same window)
```

---

## Anti-Pattern 6 — Using Pipeline Variables as Persistent Storage

### What it looks like
Using a Set Variable activity to store the last watermark, expecting it to persist between runs.

### Why it's dangerous
- Pipeline variables are destroyed at the end of each pipeline run
- Next run has no memory of the previous watermark — reverts to default or null
- Results in full reload or duplicate extraction on every run

### Rule
Watermarks, last processed filenames, and any state that must survive between runs
MUST be stored in a Lakehouse Delta table (metadata store), NOT in pipeline variables.
Variables are fine for state within a single run only.

---

## Anti-Pattern 7 — No Timeout on Until/ForEach with External Calls

### What it looks like
An Until loop calling a REST API with no maximum iteration count or timeout.

### Why it's dangerous
- If the API returns has_more=true indefinitely (bug on API side), pipeline runs forever
- Consumes Fabric capacity units until manually cancelled
- Blocks other pipelines if capacity is saturated

### Rule
Every Until loop must have a maximum iteration guard:
```json
"expression": {
  "value": "@or(equals(variables('has_more'), false), greater(variables('page_count'), 1000))",
  "type": "Expression"
}
```
Always set an upper bound on iterations even if you don't expect to hit it.

---

## Anti-Pattern 8 — Schema Inference on Production Pipelines

### What it looks like
```python
df = spark.read.option("inferSchema", "true").csv(path)
```

### Why it's dangerous
- Schema inference reads the entire file to guess types — expensive on large files
- Inferred types can change between runs if data changes (e.g., "1" inferred as int one day, "1.5" inferred as double the next)
- Results in Silver table schema changes that break downstream consumers silently

### Rule
Always define explicit schemas for Silver layer reads in Spark.
Use schema inference ONLY in the profiling/discovery phase, never in production pipelines.
Store the confirmed schema in the KB metadata table after profiling.

---

## Anti-Pattern 9 — ForEach with batchCount=1 on Large File Sets

### What it looks like
Processing 1000 files sequentially with ForEach batchCount=1.

### Why it's dangerous
- Sequential processing of 1000 files × 30 seconds each = 8+ hours
- Wastes available parallelism

### Rule
Always set batchCount based on source rate limits (see partitioning_rules.md).
Default to batchCount=20 for file sources with no rate limits.
For database sources accessed through gateway, use batchCount=4-8.

---

## Anti-Pattern 10 — Writing Unpartitioned Large Delta Tables

### What it looks like
```python
df.write.format("delta").mode("overwrite").saveAsTable("silver_orders")
# 500GB table, no partitions
```

### Why it's dangerous
- Every query does a full table scan — no partition pruning possible
- Delta file statistics can only skip so much — becomes unusable at hundreds of GB
- Adding partitioning later requires full table rewrite

### Rule
Any Silver table expected to exceed 10GB must have a partition column defined.
Choose partition column based on most common query filter (see partitioning_rules.md).
