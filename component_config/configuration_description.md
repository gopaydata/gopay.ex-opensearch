
## Configuration Overview

### Connection Settings

#### Database (`db`)
- `hostname` — OpenSearch host.
- `port` — OpenSearch port.

#### Authentication (`authentication`)
- `api_key_id`
- `api_key`

#### SSH (`ssh_options`) *(optional)*
- `enabled`
- `sshHost`
- `sshPort`
- `user`
- `keys`

### Extraction Parameters (row configuration)

The component is row-based: connection settings above are shared, the following parameters are set for each row (e.g. one row per index or per use case).

- `index_name` — OpenSearch index to extract from.
- `batch_size` — Number of logs per batch (default `500`).
- `date` — Starting date (Prague time, `YYYY-MM-DDTHH:MM:SS`) if `last_item.csv` is missing or empty.
- `hours` — Defines the extraction window in hours (default `1`).
- `debug` — Collect memory usage measurements (default `false`).

Logs with `event.action` = `DAILY_PAYMENTS_LIMIT_PASSED` are excluded from the extraction.

### Daily Document Counts (`daily_counts`) *(optional, row)*

Creates a second output table with the number of logs per calendar day. The counts use **the same filters as the extraction** (excluded log types are not counted). Disabled by default.

- `enabled` — create the table (default `false`);
- `days` — completed calendar days to recalculate (default `30`);
- `storage_table` — output name (default `system-log-os-daily-count`);
- `time_zone` — default `Europe/Prague`;
- `include_current_day` — default `false`;
- `fail_on_incomplete_result` — fail the job on a timeout or failed shard (default `true`).

### Parallel Extraction (`parallel`) *(optional, row)*

Splits the extraction window into time windows and downloads them in parallel. **With `workers` = 1 (default) or without this section the component works exactly as before.**

- `workers` — number of parallel downloads (default `1` = disabled, recommended 2–4);
- `window_minutes` — window length (default `60`, `15` recommended);
- `backend` — `auto` (default: threads in Keboola, processes locally), `thread`, `process`;
- `verify_counts` — compare every window with the exact OpenSearch count (default `true`);
- `fail_on_count_mismatch` — fail the job on a mismatch (default `true`);
- `timeout_seconds` — HTTP timeout (default `30`).

```json
{
  "hours": 25,
  "batch_size": 2000,
  "parallel": {
    "workers": 4,
    "window_minutes": 15
  }
}
```

## Required Input

Upload an initial `/data/in/tables/last_item.csv`:

```csv
id,timestamp,timestamp_cz
,,
```

This file is used to track the extraction state. If it is empty, the extraction starts from `date`.

## Output

### os_output.csv
Extracted logs with transformed columns (always the same columns in the same order).

### last_item.csv
State file used for incremental extraction.

### system-log-os-daily-count.csv *(optional)*
Daily document counts (`index_name`, `log_date`, `source_document_count`, `updated_at_prague`), incremental with primary key `index_name`, `log_date`. Add an output mapping to choose the destination table.

## Error Handling

If the extraction fails, the job fails (no partial data are loaded as a successful run).
