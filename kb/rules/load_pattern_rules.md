# Load Pattern Rules

## Purpose
These rules guide the AI in choosing the correct load strategy based on source profiling signals.
Choosing the wrong load pattern is the most expensive mistake in an ingestion pipeline —
it leads to data loss, duplicates, or unnecessary full reloads.

---

## Pattern 1 — Full Load (Truncate + Reload)

### When to use
- Source has NO incremental signal (no timestamp, no sequence, no CDC)
- Source volume is small enough to reload fully within the schedule window (< 5GB is a safe rule of thumb)
- Source data can change in place (updates, deletes) with no audit trail
- First-time historical load regardless of volume

### How to implement
- Use a Copy Activity with overwrite mode OR pre-truncate the target with a Script Activity
- Land in Bronze with a run_date partition so historical runs are preserved even though Silver is overwritten
- Always write Bronze first, Silver second

### Risks to handle
- If the source query times out during full reload, you get an empty table — always validate row count > 0 before truncating Silver
- Schedule must complete before next run starts — add a pipeline exclusive lock or concurrency limit = 1

### Example signals from profiling
```json
{
  "has_incremental_column": false,
  "has_cdc": false,
  "total_rows": 200000,
  "total_size_gb": 0.8,
  "source_type": "database"
}
```

---

## Pattern 2 — Watermark-Based Incremental Load

### When to use
- Source has a reliable timestamp or sequence column (created_at, modified_at, updated_date, sequence_id)
- Source volume is large enough that full reload is not practical (> 1GB or > 1M rows)
- Source does NOT support CDC but has a maintained timestamp column
- Append-only or update-in-place sources where the timestamp reflects latest state

### How to implement
1. Read last_watermark from metadata table (Lookup Activity)
2. Query source: WHERE watermark_col > last_watermark AND watermark_col <= @utcNow()
3. Append results to Bronze
4. Merge into Silver on business key (MERGE / upsert in Notebook)
5. Update metadata table with new watermark = max(watermark_col) from this batch OR utcNow()

### Critical rules
- Use max(watermark_col) from actual data, NOT utcNow(), as the new watermark if source timestamps can lag
- Always use a closed upper bound (AND watermark_col <= @utcNow()) to avoid capturing in-flight records
- Store watermark per table_name in metadata — never use pipeline variables as the only storage
- Handle timezone: always store and compare in UTC

### Risks to handle
- Late-arriving data: records inserted with a past timestamp will be missed — schedule overlap or use a lookback window (watermark - 1 hour)
- Watermark column not indexed on source: will cause full table scans — flag this in profiling output
- Null watermark values: records with null timestamp will never be captured — add OR watermark_col IS NULL to first-time load only

### Example signals from profiling
```json
{
  "has_incremental_column": true,
  "incremental_column": "modified_at",
  "incremental_column_type": "datetime",
  "has_nulls_in_incremental_col": false,
  "total_rows": 15000000,
  "total_size_gb": 12.4,
  "source_type": "database"
}
```

---

## Pattern 3 — CDC (Change Data Capture)

### When to use
- Source database supports CDC natively (SQL Server CDC, Oracle LogMiner, PostgreSQL logical replication)
- You need to capture DELETES (watermark cannot detect deletes)
- Very high volume with frequent small changes — polling is too expensive
- Near-real-time replication requirement (< 5 min latency)
- Use Fabric Mirroring when the source is Azure SQL, SQL Server, or Cosmos DB — it is the preferred approach in Fabric

### How to implement (Fabric Mirroring — preferred)
- Enable Mirroring in Fabric Workspace for supported sources
- Mirroring handles CDC automatically and lands data as Delta tables in the Lakehouse
- Add a Notebook Activity downstream for Silver transformations only

### How to implement (manual CDC via pipeline)
1. Enable CDC on source table (DBA task, flag in profiling if not enabled)
2. Use Copy Activity with CDC source type and lsn-based extraction
3. Land CDC records (insert/update/delete operations) to Bronze as-is with operation_type column
4. Notebook Activity applies changes to Silver: process inserts/updates as upserts, process deletes as soft deletes or hard deletes per business rule

### Risks to handle
- CDC log retention: if pipeline hasn't run in X days, logs may be purged — detect and fall back to full load
- Schema changes on source break CDC — need schema change detection in profiling

### Example signals from profiling
```json
{
  "has_cdc_enabled": true,
  "source_type": "database",
  "source_engine": "sqlserver",
  "has_deletes": true,
  "replication_latency_requirement_minutes": 5
}
```

---

## Pattern 4 — Append-Only Incremental

### When to use
- Source is append-only by nature: logs, events, transactions, sensor readings, audit trails
- Records are NEVER updated or deleted after insert
- You only need to capture new records since last run

### How to implement
- Same as watermark pattern BUT no MERGE needed in Silver — use append write mode throughout
- No deduplication needed (records are immutable)
- Use sequence_id or event_timestamp as watermark
- Partition Bronze and Silver by event_date for efficient querying

### Example signals from profiling
```json
{
  "is_append_only": true,
  "has_incremental_column": true,
  "incremental_column": "event_timestamp",
  "source_type": "database",
  "update_count_7days": 0,
  "delete_count_7days": 0
}
```

---

## Pattern 5 — File-Based Incremental (New Files Only)

### When to use
- Source lands files in ADLS/S3 on a schedule
- Each file is a new batch — files are never modified after landing
- Need to process only new files since last run

### How to implement
- Use Get Metadata + Filter to list files created after last_processed_timestamp
- Store last_processed_timestamp in metadata table (by pipeline name + folder path)
- Use ForEach to process new files only
- After successful processing, update metadata with latest file timestamp or filename

### Alternative
- Use Storage Event Trigger (file created event) to trigger pipeline per file — eliminates need for watermark on files

### Example signals from profiling
```json
{
  "source_type": "file",
  "file_arrival_pattern": "scheduled_batch",
  "files_are_immutable": true,
  "file_count_per_day": 24,
  "trigger_preference": "schedule"
}
```

---

## Pattern 6 — Full Snapshot with Date Partition

### When to use
- Source sends a complete daily/weekly snapshot (full extract every time)
- You need to keep historical snapshots for point-in-time analysis
- Data is NOT large enough to make daily snapshots costly

### How to implement
- Copy full file/table to Bronze partitioned by snapshot_date = pipeline run date
- Do NOT overwrite previous Bronze partitions — each run is its own partition
- Silver can either keep all snapshots (historical analysis) or keep only latest (current state)
- Add snapshot_date column to all records

### Example signals from profiling
```json
{
  "source_type": "file",
  "file_pattern": "daily_full_extract",
  "has_incremental_column": false,
  "business_need": "point_in_time_analysis"
}
```
