# Error Handling Rules

## Purpose
Every pipeline must handle failures gracefully. Silent failures — where a pipeline appears
to succeed but data is wrong or missing — are worse than loud failures.
The AI must always include error handling in every generated pipeline.

---

## Rule 1 — Every Activity Must Have an OnFailure Path

No activity should be a dead end on failure.

```
Minimum requirement:
  Every Copy Activity → OnFailure → Log to metadata table + optional alert
  Every Notebook Activity → OnFailure → Log error + alert
  Every ForEach → If any child fails, pipeline fails → handle at pipeline level
```

### Implementation pattern
Use an IfCondition Activity at the end of the pipeline that checks a success flag,
OR use dependsOn with "Failed" condition to route to an error handler activity.

```json
{
  "name": "LogFailure",
  "type": "Script",
  "dependsOn": [
    {
      "activity": "CopyData",
      "dependencyConditions": ["Failed", "Skipped"]
    }
  ],
  "typeProperties": {
    "scripts": [{
      "text": "INSERT INTO pipeline_run_log (pipeline_name, run_id, status, error_message, run_date) VALUES ('@{pipeline().Pipeline}', '@{pipeline().RunId}', 'FAILED', '@{activity('CopyData').error.message}', '@{utcNow()}')",
      "type": "NonQuery"
    }]
  }
}
```

---

## Rule 2 — Retry Policy on All Copy and Web Activities

All Copy Activities and Web Activities must have a retry policy defined.

```json
"policy": {
  "timeout": "0.12:00:00",
  "retry": 3,
  "retryIntervalInSeconds": 60,
  "secureOutput": false,
  "secureInput": false
}
```

| Activity type | Recommended retries | Retry interval |
|---|---|---|
| Copy Activity (file) | 3 | 30 seconds |
| Copy Activity (database) | 3 | 60 seconds |
| Web Activity (API) | 5 | 120 seconds (respect rate limits) |
| Notebook Activity | 1 | 60 seconds |
| Script Activity | 2 | 30 seconds |

---

## Rule 3 — Row Count Validation Gate

After every Copy or Notebook Activity that is expected to move data, validate row count.

```
If rows_copied = 0 AND this is not expected → raise alert, do NOT update watermark
If rows_copied < expected_minimum → raise warning but continue
If rows_copied > 0 → proceed and update watermark / metadata
```

Implement as a Notebook Activity or IfCondition after the Copy Activity:

```json
{
  "name": "ValidateRowCount",
  "type": "IfCondition",
  "dependsOn": [{"activity": "CopyData", "dependencyConditions": ["Succeeded"]}],
  "typeProperties": {
    "expression": {
      "value": "@greater(activity('CopyData').output.rowsCopied, 0)",
      "type": "Expression"
    },
    "ifTrueActivities": [
      // proceed with UpdateWatermark
    ],
    "ifFalseActivities": [
      // log zero-row warning, skip watermark update, send alert
    ]
  }
}
```

---

## Rule 4 — Dead Letter Folder for File-Based Pipelines

When processing files, if a file fails processing it must be moved to a dead-letter folder
rather than left in the source folder (which would cause it to be reprocessed forever).

```
/source/landing/               ← incoming files
/source/processing/            ← files being processed (move before processing)
/source/archive/               ← successful files after processing
/source/dead_letter/           ← failed files for manual review
```

Add a Copy Activity (move to dead_letter) on the OnFailure path of each file processing activity.

---

## Rule 5 — Pipeline Timeout

Always set a pipeline-level timeout. A pipeline with no timeout can run forever and block
the next scheduled run.

```
Default pipeline timeout: 4 hours
For large batch loads: 12 hours
For micro-batch / streaming adjacent: 1 hour
```

Set in pipeline properties:
```json
"annotations": [],
"concurrency": 1,
"policy": {
  "elapsedTimeMetric": {
    "duration": "0.04:00:00"
  }
}
```

---

## Rule 6 — Concurrency = 1 for Watermark Pipelines

Any pipeline that reads and writes a watermark MUST have concurrency set to 1.
If two runs execute simultaneously, they will read the same watermark, both extract
the same data, and both try to write the same watermark back — causing duplicates.

```json
"concurrency": 1
```

---

## Rule 7 — Alerting Pattern

For production pipelines, always include an alert on failure.
In Fabric, implement via Web Activity calling a Teams webhook or Logic App endpoint.

```json
{
  "name": "SendFailureAlert",
  "type": "WebActivity",
  "dependsOn": [{"activity": "CopyData", "dependencyConditions": ["Failed"]}],
  "typeProperties": {
    "url": "@pipeline().parameters.alert_webhook_url",
    "method": "POST",
    "body": {
      "value": "@concat('{\"text\": \"Pipeline FAILED: ', pipeline().Pipeline, ' | RunId: ', pipeline().RunId, ' | Error: ', activity('CopyData').error.message, '\"}')",
      "type": "Expression"
    }
  }
}
```

Store the webhook URL in a pipeline parameter, never hardcoded.

---

## Rule 8 — Metadata Logging (Required on Every Pipeline)

Every pipeline must write a run log record regardless of success or failure.

Required columns in `pipeline_run_log`:
```
pipeline_name       string
run_id              string (pipeline().RunId)
trigger_name        string
status              string (SUCCEEDED / FAILED / PARTIAL)
rows_read           bigint
rows_written        bigint
source_name         string
target_table        string
start_time          timestamp
end_time            timestamp
error_message       string (null if success)
watermark_from      string (null if full load)
watermark_to        string (null if full load)
```

Always write this as the LAST activity in the pipeline, running on both success and failure paths.
