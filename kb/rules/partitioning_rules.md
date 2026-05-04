# Partitioning & Performance Rules

## Purpose
Partitioning decisions made during ingestion determine query performance for every downstream
consumer forever. A bad partition strategy is expensive to fix. The AI must apply these rules
when deciding how to write Bronze and Silver layers.

---

## Rule 1 — Always Partition Bronze by Ingestion Date

Regardless of the data's business date, Bronze must be partitioned by the date the pipeline ran.

```
Bronze partition column: ingest_date = pipeline run date (not business date)
Path pattern: Files/bronze/{source_name}/ingest_date=2024-01-15/
```

Why: If you need to reprocess a specific load, you find it by ingest_date.
Business date may not be in the file at all (e.g., a full export with no dates).

---

## Rule 2 — Partition Silver by the Most Queried Dimension

Silver partition should match how consumers query the data.

### Common choices

| Query pattern | Partition column |
|---|---|
| "give me all orders for January" | order_date (year/month) |
| "give me all events for device X" | device_id (if low cardinality) |
| "give me all records for region EU" | region_code |
| "give me today's transactions" | transaction_date |
| Mixed / unknown | year + month derived from primary timestamp |

### Default when unsure
Partition by year and month derived from the primary timestamp column.
```python
df = df.withColumn("year", year(col("event_date"))) \
       .withColumn("month", month(col("event_date")))
df.write.partitionBy("year", "month").format("delta").save(...)
```

---

## Rule 3 — Cardinality Warning

NEVER partition by a high-cardinality column.

| Column | Cardinality | Safe to partition? |
|---|---|---|
| country_code | ~200 values | Yes |
| year + month | ~60 values over 5 years | Yes |
| customer_id | millions of values | NO — creates millions of tiny folders |
| transaction_id | unique per row | NEVER |
| device_id | thousands | Marginal — profile first |

If profiling shows the desired partition column has > 5000 distinct values, do NOT partition by it.
Use it as a filter column with Delta file skipping instead (add to table properties as a Z-order column).

---

## Rule 4 — File Size Targets

Delta table performance degrades with too many small files.

| Target file size | Action |
|---|---|
| Each Parquet/Delta file: 128MB–1GB | Ideal range |
| Files < 10MB | Too small — use coalesce() or repartition() before write |
| Files > 2GB | Too large — repartition to increase parallelism |

```python
# If writing many small records, coalesce to control output file count
target_size_mb = 256
estimated_rows = df.count()
bytes_per_row = 200  # estimate from profiling
target_files = max(1, int((estimated_rows * bytes_per_row) / (target_size_mb * 1024 * 1024)))
df.repartition(target_files).write.format("delta")...
```

---

## Rule 5 — Delta Optimization (Schedule After Ingestion)

After writing to a Delta Silver table, add OPTIMIZE and VACUUM as the last step in the pipeline
if this is a daily or less frequent load.

```python
# At end of Silver Notebook
from delta.tables import DeltaTable
dt = DeltaTable.forName(spark, "silver_orders")
dt.optimize().executeZOrderBy("customer_id")  # Z-order on most filtered column
spark.sql("VACUUM silver_orders RETAIN 168 HOURS")  # 7 days retention
```

Only run OPTIMIZE daily or after bulk loads — do NOT run after every micro-batch append.

---

## Rule 6 — ForEach Parallelism Limits

When using ForEach Activity in a pipeline:

| Source system | Max batchCount | Why |
|---|---|---|
| ADLS / OneLake | 20–50 | No rate limit concern |
| SQL Server (on-prem) | 4–8 | Gateway and DB connection limits |
| REST API | 1–5 | Respect API rate limits |
| Cosmos DB | 10–20 | RU budget dependent |
| SharePoint | 1–3 | Strict throttling |

Default batchCount = 10 unless profiling data indicates rate limit constraints.
If source has documented rate limits in profiling, set batchCount to not exceed those limits.

---

## Rule 7 — Spark Partitioning for Large Reads

When reading large datasets in Spark, control parallelism with partition hints:

```python
# For JDBC sources: partition the read
df = spark.read \
    .format("jdbc") \
    .option("url", jdbc_url) \
    .option("dbtable", table_name) \
    .option("partitionColumn", "id") \
    .option("lowerBound", lower_bound) \
    .option("upperBound", upper_bound) \
    .option("numPartitions", 8) \  # Match to Spark worker cores
    .load()
```

numPartitions should be 2x the number of Spark executor cores available.
Get core count from profiling of the Fabric capacity tier.

---

## Rule 8 — When NOT to Partition

Do not add partitioning when:
- Total table size < 1GB (partitioning overhead outweighs benefit)
- Table is accessed always in full (e.g., small lookup/dimension tables)
- Write frequency is very high and partition pruning is not needed

For small tables (< 1GB), write as unpartitioned Delta and rely on Delta statistics for file skipping.
