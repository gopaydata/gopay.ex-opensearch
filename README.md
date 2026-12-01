
# OpenSearch Extractor for Keboola

This component extracts logs from OpenSearch indexes and loads them into Keboola Storage. It supports incremental extraction using the `last_item.csv` state file and provides full control over connection and extraction parameters.

---

## ✨ Features

- ✅ Incremental extraction based on last processed timestamp and ID
- ✅ SSH tunneling support
- ✅ Automatic timezone handling (UTC → Europe/Prague)
- ✅ Selected columns transformation and renaming
- ✅ Generates two output tables (`os_output.csv` and `last_item.csv`)
- ✅ Optional daily document count table with the same filters as the extraction
- ✅ Optional parallel extraction with document count verification
- ✅ Designed for Keboola Connection (KBC)

---

## 📊 Data Flow

```text
┌────────────────────────┐
│  last_item.csv (input) │
└─────────┬──────────────┘
          │ (read)
┌─────────▼──────────────┐
│    OpenSearch Query    │
│  (incremental window)  │
└─────────┬──────────────┘
          │ (extract)
┌─────────▼──────────────┐
│   Data Transformation  │
│ (select + rename cols) │
└──────┬──────┬──────────┘
       │      │
┌──────▼──┐ ┌─▼──────────┐
│os_output│ │last_item   │
│ .csv    │ │.csv (state)│
└─────────┘ └────────────┘
```

---

## 📦 Output Files

### 1️⃣ os_output.csv

Main extracted dataset.

| Column | Description |
|--------|-------------|
| system_log_id | Unique log ID |
| system_log_type | Log type |
| date_performed | Timestamp (Europe/Prague timezone) |
| severity | Log severity |
| user_agent | User agent string |
| relevant_domain | Domain |
| relevant_domain_id | Domain ID |
| ... | Other selected columns |

Includes extracted and transformed columns, timestamp normalization, and additional fields like `problem_detail`, `result`, `is_processed`.

The file always contains the same columns in the same order. If a field is missing in all logs of a batch, the column is written empty (earlier versions left it out, which could shift the following columns).

Excluded log types: logs with `event.action` = `DAILY_PAYMENTS_LIMIT_PASSED` are not extracted.

### 2️⃣ last_item.csv

Stores the last successfully processed log to continue incrementally in the next run.

| Column | Description |
|--------|-------------|
| id | ID of the last processed log |
| timestamp | UTC timestamp |
| timestamp_cz | Local Prague timestamp |

### 3️⃣ system-log-os-daily-count.csv *(optional)*

Created only when `daily_counts.enabled` is `true`. Number of system logs per calendar day, calculated by OpenSearch with **the same filters as the extraction** (excluded log types are not counted), so it is directly comparable with `os_output`.

| Column | Description |
|--------|-------------|
| index_name | OpenSearch index |
| log_date | Calendar day in the configured time zone (default Europe/Prague) |
| source_document_count | Number of logs for the day |
| updated_at_prague | When the count was calculated (Prague time) |

The file is written with a manifest (incremental load, primary key `index_name`, `log_date`). Add an output mapping in the configuration to choose the destination table, e.g.:

```json
{
  "source": "system-log-os-daily-count.csv",
  "destination": "out.c-opensearch.system-log-os-daily-count"
}
```

---

## ⚙️ Configuration Overview

The component is row-based: connection settings (`db`, `authentication`, `scheme`, `ssh_options`) are configured once for the whole configuration, the extraction parameters below (including `daily_counts` and `parallel`) are configured for each row.

### Required Parameters
- `index_name` — OpenSearch index name.
- `batch_size` — Extraction batch size (default: 500).
- `date` — Starting date if no `last_item.csv` exists.
- `hours` — Extraction window in hours (default: 1).

### Optional Parameters
- `debug` — collect memory usage measurements (default: false).
- `daily_counts` — daily document count table, see below.
- `parallel` — parallel extraction, see below.

### Authentication
- API Key ID + API Key

### SSH (Optional)
- Supports SSH tunneling via private key.

### Input Table
You must provide `/data/in/tables/last_item.csv` before each run.

Minimal example:

```csv
id,timestamp,timestamp_cz
,,
```

---

## 🟣 Incremental Extraction Explained

The extractor uses the `last_item.csv` file to continue from the last successfully processed log.

- ✅ If `last_item.csv` exists → extraction continues from saved timestamp and ID.
- ✅ If missing or empty → extraction starts from the configured `date` parameter.
- ✅ After successful extraction, the file is automatically updated.

### Reset incremental extraction
If you want to restart the extraction from scratch:
1. Delete `last_item.csv`
2. Or set a custom `date` parameter

---

## 📅 Daily Document Counts (`daily_counts`)

| Parameter | Default | Description |
|---|---|---|
| `enabled` | `false` | Create the daily count table. |
| `days` | `30` | Number of completed calendar days to recalculate (rolling window). |
| `storage_table` | `system-log-os-daily-count` | Output file/table name. |
| `time_zone` | `Europe/Prague` | Time zone defining calendar days. |
| `include_current_day` | `false` | Include today's incomplete day. |
| `incremental` | `true` | Incremental load (JSON only). |
| `fail_on_incomplete_result` | `true` | Fail the job if the count query times out or a shard fails. |

The counts are independent of the extraction window (`hours`) – every run recalculates the last `days` days, which also captures logs that arrived late.

---

## ⚡ Parallel Extraction (`parallel`)

Splits the extraction window (from `last_item.csv` minus 5 minutes up to `hours` later) into time windows and downloads them in parallel. Useful for long windows, e.g. a daily run with `hours` = 24 or 25.

**Default behaviour is unchanged:** without the `parallel` section, or with `workers` = 1, the component uses the original single-scroll extraction. The output tables have the same structure in both modes.

| Parameter | Default | Description |
|---|---|---|
| `workers` | `1` | Number of parallel downloads. `1` = disabled. Recommended 2–4 in Keboola. |
| `window_minutes` | `60` | Length of one window; windows are aligned to whole multiples (00:00, 00:15, …). `15` balances the load well. |
| `backend` | `auto` | `auto` = threads in Keboola, processes locally; `thread`; `process` (each process needs ~100+ MB because of pandas). |
| `verify_counts` | `true` | After each window, compare the number of downloaded logs with the exact OpenSearch `count` (same filters). |
| `fail_on_count_mismatch` | `true` | Fail the job on a mismatch – incomplete data are not loaded and `last_item.csv` does not move forward. |
| `timeout_seconds` | `30` | HTTP timeout of the parallel downloads. |

Example:

```json
{
  "index_name": "app-events2g-prod",
  "hours": 25,
  "batch_size": 2000,
  "parallel": {
    "workers": 4,
    "window_minutes": 15
  }
}
```

Notes:

- Rows in `os_output.csv` are not sorted by time in parallel mode (Keboola loads them the same way).
- `last_item.csv` is written once at the end of a successful run with the newest downloaded log.
- At the end of the run the log contains a per-day summary of the count check (UTC days).
- Memory: in Keboola all downloads run in one Python process; memory grows with `workers × batch_size`, not with the amount of data.

---

## ❗ Error Handling

If the extraction fails (connection, OpenSearch error, count mismatch in parallel mode), the job fails. Earlier versions only printed the error and finished successfully with incomplete data.

---

## 💡 Best Practices

- Keep batch size reasonable (`500 - 5000`) depending on data volume.
- Use SSH when accessing secured internal OpenSearch clusters.
- Always version-control your configuration files.
- Regularly check the content of `last_item.csv` to avoid unexpected duplicates.

---

## 🐳 Development

```bash
git clone https://github.com/gopaydata/gopay.ex-opensearch.git
cd gopay.ex-opensearch
docker-compose build
docker-compose run --rm dev
```

## 🧪 Testing

```bash
docker-compose run --rm test
```

---

## 📚 Useful Links

- [OpenSearch Search API Docs](https://opensearch.org/docs/latest/api-reference/search/)
- [Keboola Component Development](https://components.keboola.com/~/components/gopay.ex-opensearch)
- [Official Repository](https://github.com/gopaydata/gopay.ex-opensearch)
