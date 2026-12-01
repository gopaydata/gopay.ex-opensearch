import logging
import csv
import copy
import io
import json
import os
import psutil
import pandas as pd
from opensearchpy import OpenSearch
import pytz
import time
from keboola.component.base import ComponentBase
from keboola.component.exceptions import UserException

from datetime import datetime, timedelta
from client.ssh_utils import get_private_key
from sshtunnel import SSHTunnelForwarder

import re

# configuration variables
KEY_GROUP_DB = 'db'
KEY_DB_HOSTNAME = 'hostname'
KEY_DB_PORT = 'port'
KEY_QUERY = 'request_body'
KEY_INDEX_NAME = 'index_name'
KEY_STORAGE_TABLE = 'storage_table'
KEY_PRIMARY_KEYS = 'primary_keys'
KEY_INCREMENTAL = 'incremental'
KEY_GROUP_AUTH = 'authentication'
KEY_AUTH_TYPE = 'auth_type'
KEY_USERNAME = 'username'
KEY_PASSWORD = '#password'
KEY_API_KEY_ID = 'api_key_id'
KEY_API_KEY = '#api_key'
KEY_BEARER = '#bearer'
KEY_SCHEME = 'scheme'

KEY_GROUP_DATE = 'date'
KEY_DATE_APPEND = 'append_date'
KEY_DATE_FORMAT = 'format'
KEY_DATE_SHIFT = 'shift'
KEY_DATE_TZ = 'time_zone'
DATE_PLACEHOLDER = '{{date}}'
DEFAULT_DATE = 'yesterday'
DEFAULT_DATE_FORMAT = '%Y-%m-%d'
DEFAULT_TZ = 'UTC'

KEY_SSH = "ssh_options"
KEY_USE_SSH = "enabled"
KEY_SSH_KEYS = "keys"
KEY_SSH_PRIVATE_KEY = "#private"
KEY_SSH_USERNAME = "user"
KEY_SSH_TUNNEL_HOST = "sshHost"
KEY_SSH_TUNNEL_PORT = "sshPort"

KEY_DATE = "date"
KEY_HOUR = 'hours'

LOCAL_BIND_ADDRESS = "127.0.0.1"

KEY_LEGACY_SSH = 'ssh'

REQUIRED_PARAMETERS = [KEY_GROUP_DB]

RSA_HEADER = "-----BEGIN RSA PRIVATE KEY-----"

# Optional features (both disabled by default – without them the component works as before)
KEY_DAILY_COUNTS = "daily_counts"
DEFAULT_DAILY_TABLE = "system-log-os-daily-count"
KEY_PARALLEL = "parallel"
KEY_PARALLEL_WORKERS = "workers"              # 1 = original single-scroll extraction
KEY_PARALLEL_WINDOW = "window_minutes"        # length of one time window
KEY_PARALLEL_BACKEND = "backend"              # auto (Keboola = threads, local = processes) | thread | process
KEY_PARALLEL_VERIFY = "verify_counts"         # compare every window with the OpenSearch count
KEY_PARALLEL_FAIL_MISMATCH = "fail_on_count_mismatch"
KEY_PARALLEL_TIMEOUT = "timeout_seconds"

PRAGUE_TZ = pytz.timezone("Europe/Prague")
CHUNK_BYTES = 1024 * 1024  # size of CSV chunks sent from downloads to the writer

# Required columns
REQUIRED_COLUMNS = [
    "event.action", "@timestamp", "labels.system_log_severity", "source.ip", "user_agent.original",
    "user.id", "labels.relevant_domain", "labels.relevant_domain_id", "is_processed", "result", "problem_detail",
    "beat.hostname", "es_index", "host.env", "host.name", "labels.source_class_name", "log.file.path", "log.level",
    "log.logger", "message", "process.thread.name", "service.environment", "service.name", "service.node.name",
    "service.type", "user_agent.os.full", "user_agent.os.name",
]

# Log types excluded from the extraction (used by the main query and by the daily count table)
EXCLUDED_FILTERS = [
    {"term": {"event.action": "DAILY_PAYMENTS_LIMIT_PASSED"}}
]

COLUMN_RENAMES = {
    "id": "system_log_id",
    "event_action": "system_log_type",
    "timestamp": "date_performed",
    "labels_system_log_severity": "severity",
    "user_agent_original": "user_agent",
    "labels_relevant_domain": "relevant_domain",
    "labels_relevant_domain_id": "relevant_domain_id"
}

CSV_OPTIONS = {
    "index": False,
    "quoting": csv.QUOTE_ALL,  # Vše do uvozovek pro max stabilitu
    "escapechar": '\\',  # Escapování uvozovek uvnitř textu
}


def rename_column(name):
    name = name.lstrip("@_").replace(".", "_")
    return COLUMN_RENAMES.get(name, name)


# Fixed output columns – every batch is written with the same columns in the same order
OUTPUT_COLUMNS = [rename_column("_id")] + [rename_column(c) for c in REQUIRED_COLUMNS]


def extract_user_id(message):
    if not isinstance(message, str):
        return None
    match = re.search(r"U[:\[](\d+)\]?", message)
    return match.group(1) if match else None


def extract_problem_detail(message):
    if not isinstance(message, str):
        return None

    message = message.replace("\n", " ")

    match = re.search(r"R\[.*?\]\[(.*?)\](?=,?\s*IP\[)", message, re.DOTALL)

    if match:
        problem_detail = match.group(1)

        if "-eshop" in problem_detail:
            parts = problem_detail.split("-", 2)
            if len(parts) > 2:
                problem_detail = f"{parts[0]}-{parts[1]}{{{parts[2]}}}"
        else:
            problem_detail = problem_detail.replace("-", "{", 1)

        return f"{problem_detail[:-1]}}}"

    return None


def extract_result(message):
    if not isinstance(message, str):
        return None
    match = re.search(r"R\[(true|false)", message, re.IGNORECASE)
    return "1" if match and match.group(1).lower() == "true" else None


def parse_timestamps(raw):
    """
    @timestamp -> UTC datetimes. Handles mixed formats in one batch (with and without milliseconds etc.).
    Plain pd.to_datetime infers the format from the first value and silently turns values in another
    format into NaT – those rows would lose date_performed.
    """
    try:
        ts = pd.to_datetime(raw, errors="coerce", utc=True, format="ISO8601")
    except (TypeError, ValueError):  # older pandas without format="ISO8601"
        return pd.to_datetime(raw, errors="coerce", utc=True)
    missing = ts.isna() & raw.notna()
    if missing.any():
        import warnings
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            ts.loc[missing] = pd.to_datetime(raw[missing], errors="coerce", utc=True, format="mixed")
    return ts


def transform_hits(hits):
    """
    Transforms one page of OpenSearch hits into the output DataFrame
    (same logic as before; columns are always OUTPUT_COLUMNS in the same order).
    """
    df = pd.DataFrame(hits)
    if df.empty:
        return None

    df['_source'] = df['_source'].apply(lambda x: x if isinstance(x, dict) else {})
    source_expanded = pd.json_normalize(df['_source'])
    source_expanded['_index'] = df['_index']

    # Extraction logic
    if 'message' in source_expanded.columns:
        source_expanded['problem_detail'] = source_expanded['message'].apply(extract_problem_detail)
        source_expanded['result'] = source_expanded['message'].apply(extract_result)
        source_expanded['is_processed'] = ''

    # Fixed columns (a field missing in the whole batch becomes an empty column instead of shifting columns)
    filtered_data = source_expanded.reindex(columns=REQUIRED_COLUMNS)
    filtered_data.insert(0, '_id', df['_id'])

    # Timestamps
    ts_series = parse_timestamps(filtered_data["@timestamp"])
    ts_series = ts_series.apply(lambda ts: ts.tz_convert(PRAGUE_TZ) if pd.notna(ts) else ts)
    filtered_data["@timestamp"] = ts_series.dt.strftime("%Y-%m-%d %H:%M:%S.%f").str[:-3]

    # Data Cleaning (String types)
    for col in ['labels.relevant_domain_id', 'user.id']:
        values = filtered_data[col]
        # object dtype first: filling '' into a float column is deprecated in pandas 3 (same result)
        filtered_data[col] = (values.astype(object).where(values.notna(), '')
                              .astype(str).str.replace(r'\.0$', '', regex=True))

    # --- OPRAVA PRO KEBOLA CSV IMPORT ---
    # Vyčištění textových sloupců od znaků, které rozbíjejí CSV strukturu
    text_cols = filtered_data.select_dtypes(include=['object', 'string']).columns
    for col in text_cols:
        filtered_data[col] = (filtered_data[col]
                              .astype(str)
                              .str.replace(r'\n', ' ', regex=True)
                              .str.replace(r'\r', '', regex=True))

    # Renaming columns
    filtered_data = filtered_data.rename(columns=rename_column)
    return filtered_data


def build_main_query(lower_utc, upper_utc, batch_size):
    return {
        "_source": REQUIRED_COLUMNS,
        "query": {
            "bool": {
                "must": [
                    {
                        "range": {
                            "@timestamp": {
                                "gt": lower_utc,
                                "lte": upper_utc,
                                "format": "yyyy-MM-dd'T'HH:mm:ss"
                            }
                        }
                    }
                ],
                "must_not": copy.deepcopy(EXCLUDED_FILTERS)
            }
        },
        "size": batch_size,
        "sort": [{"@timestamp": "asc"}]
    }


def parse_source_timestamp(value):
    """@timestamp from _source (UTC, e.g. 2026-12-01T10:00:00.123Z) -> aware datetime or None."""
    if not isinstance(value, str):
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(pytz.utc)
    except ValueError:
        return None


def memory_info():
    try:
        return f" (memory {psutil.Process(os.getpid()).memory_info().rss / 1024 / 1024:.0f} MB)"
    except Exception:  # noqa
        return ""


# ---------------------------------------------------------------------------
# Parallel extraction by time windows (optional)
# ---------------------------------------------------------------------------
_WORKER_QUEUE = None


class _Stopped(Exception):
    """The main thread stopped the extraction (error elsewhere) – the worker should end."""


def _init_worker(queue):
    global _WORKER_QUEUE
    _WORKER_QUEUE = queue
    if not logging.getLogger().handlers:
        logging.basicConfig(level=logging.INFO)
    logging.getLogger("opensearch").setLevel(logging.WARNING)
    logging.getLogger("urllib3").setLevel(logging.CRITICAL)


def _put(q, item, stop=None):
    if stop is None:
        q.put(item)
        return
    import queue as queue_mod
    while True:
        try:
            q.put(item, timeout=1)
            return
        except queue_mod.Full:
            if stop.is_set():
                raise _Stopped()


def make_client(cfg):
    return OpenSearch(
        hosts=[{"host": cfg["host"], "port": cfg["port"]}],
        http_auth=cfg["http_auth"],
        use_ssl=True,
        verify_certs=False,
        ssl_assert_hostname=False,
        ssl_show_warn=False,
        timeout=cfg.get("timeout", 30),
        http_compress=True,
    )


def split_time_windows(lower_utc, upper_utc, window_minutes):
    """
    Splits the range (gt lower, lte upper) into windows.
    First window keeps 'gt lower', last keeps 'lte upper', boundaries in between are gte/lt – no overlaps.
    """
    fmt = "%Y-%m-%dT%H:%M:%S"
    d_from = datetime.strptime(lower_utc, fmt)
    d_to = datetime.strptime(upper_utc, fmt)
    step = timedelta(minutes=window_minutes)
    windows = []
    cur = d_from
    midnight = d_from.replace(hour=0, minute=0, second=0, microsecond=0)
    while cur < d_to:
        # windows aligned to whole multiples of window_minutes from midnight (e.g. 00:00, 00:15, …)
        aligned = midnight + step * ((cur - midnight) // step + 1)
        nxt = min(aligned, d_to)
        rng = {"format": "yyyy-MM-dd'T'HH:mm:ss"}
        if cur == d_from:
            rng["gt"] = lower_utc
        else:
            rng["gte"] = cur.strftime(fmt)
        if nxt == d_to:
            rng["lte"] = upper_utc
        else:
            rng["lt"] = nxt.strftime(fmt)
        windows.append((cur.strftime("%Y-%m-%d %H:%M"), rng))
        cur = nxt
    return windows


def extract_window_worker(label, client_cfg, index_name, rng, batch_size, verify=True, out_queue=None, stop=None):
    """Downloads one time window, transforms it and sends CSV chunks (bytes) to the writer."""
    q_out = out_queue if out_queue is not None else _WORKER_QUEUE
    query = {
        "_source": REQUIRED_COLUMNS,
        "query": {"bool": {"must": [{"range": {"@timestamp": rng}}],
                           "must_not": copy.deepcopy(EXCLUDED_FILTERS)}},
        "size": batch_size,
        "sort": ["_doc"],
        "track_total_hits": True,  # exact number of documents in the scroll snapshot (used by the count check)
    }
    doc_count = 0
    max_ts, max_ts_raw, max_id = None, None, None
    try:
        if stop is not None and stop.is_set():
            return
        client = make_client(client_cfg)
        buf = io.StringIO()
        response = client.search(body=query, index=index_name, scroll="10m",
                                 params={"filter_path": "_scroll_id,hits.total,hits.hits._id,hits.hits._index,"
                                                        "hits.hits._source"})
        scroll_id = response.get("_scroll_id")
        hits = response.get("hits", {}).get("hits", [])
        snapshot_total = response.get("hits", {}).get("total")
        if isinstance(snapshot_total, dict):
            snapshot_total = snapshot_total.get("value") if snapshot_total.get("relation", "eq") == "eq" else None
        while hits:
            data = transform_hits(hits)
            if data is not None:
                data.to_csv(buf, header=False, **CSV_OPTIONS)
                doc_count += len(data)
                for h in hits:
                    src = h.get("_source") or {}
                    ts = parse_source_timestamp(src.get("@timestamp"))
                    if ts is not None and (max_ts is None or ts > max_ts):
                        max_ts, max_ts_raw, max_id = ts, src.get("@timestamp"), h.get("_id")
            if buf.tell() >= CHUNK_BYTES:
                _put(q_out, ("data", buf.getvalue().encode("utf-8")), stop)
                buf.seek(0)
                buf.truncate()
            response = client.scroll(scroll_id=scroll_id, scroll="10m")
            scroll_id = response.get("_scroll_id", scroll_id)
            hits = response.get("hits", {}).get("hits", [])
        if buf.tell():
            _put(q_out, ("data", buf.getvalue().encode("utf-8")), stop)
        expected = None
        if verify:
            # Count from the same snapshot as the scroll – logs that arrive during the run do not cause a false
            # mismatch (they are picked up by the next run thanks to the 5-minute overlap).
            if snapshot_total is not None:
                expected = int(snapshot_total)
            else:
                expected = int(client.count(index=index_name, body={"query": query["query"]})["count"])
        _put(q_out, ("done", label, doc_count, expected, max_ts_raw, max_id), stop)
    except _Stopped:
        return
    except Exception as e:  # noqa
        import traceback
        try:
            _put(q_out, ("error", label, f"{e}\n{traceback.format_exc()}"), stop)
        except _Stopped:
            return


class Component(ComponentBase):

    def __init__(self):
        super().__init__()
        self.debug_mode = None

    @staticmethod
    def validate_params(params):
        """Validates the configuration parameters."""
        logging.info("Validating configuration parameters...")
        if KEY_GROUP_AUTH not in params:
            raise UserException(f"Missing {KEY_GROUP_AUTH} in parameters.")
        auth_params = params[KEY_GROUP_AUTH]
        if not auth_params.get(KEY_API_KEY_ID) or not auth_params.get(KEY_API_KEY):
            raise UserException("Missing API Key ID or API Key in authentication parameters.")
        if KEY_GROUP_DB not in params:
            raise UserException(f"Missing {KEY_GROUP_DB} in parameters.")
        db_params = params[KEY_GROUP_DB]
        if not db_params.get(KEY_DB_HOSTNAME) or not db_params.get(KEY_DB_PORT):
            raise UserException("Missing database hostname or port.")
        logging.info("Validation successful.")

    # kept for backward compatibility (used to be methods)
    extract_user_id = staticmethod(extract_user_id)
    extract_problem_detail = staticmethod(extract_problem_detail)
    extract_result = staticmethod(extract_result)

    def get_data_client(self, params):
        """ Fetches data from OpenSearch based on the given parameters. """
        start_time = time.time()
        logging.info("Fetching data from OpenSearch...")

        # Memory check
        def get_memory_usage():
            process = psutil.Process(os.getpid())
            memory_info = process.memory_info()
            return memory_info.rss / 1024 / 1024

        max_memory_usage = 0
        memory_measurements = []
        memory_points = []

        # Memory refresh and report
        def log_memory_usage(step_name=None):
            if not getattr(self, "debug_mode", False):
                return
            nonlocal max_memory_usage
            current_memory = get_memory_usage()
            memory_measurements.append(current_memory)
            if step_name:
                memory_points.append((step_name, current_memory))
            max_memory_usage = max(max_memory_usage, current_memory)
            return current_memory

        log_memory_usage("initialization")

        # Authentication parameters
        auth_params = params.get(KEY_GROUP_AUTH, {})
        username = auth_params.get(KEY_API_KEY_ID)
        password = auth_params.get(KEY_API_KEY)

        # Extract parameters
        param_date = params.get(KEY_DATE, '2025-01-01T00:00:00')
        param_hours = int(params.get(KEY_HOUR, 1))
        index_name = params.get(KEY_INDEX_NAME)
        batch_size = int(params.get("batch_size", 500))

        print(f"Increment {param_hours} hour(s)")
        print(f"Index name: {index_name}")
        print(f"Batch size: {batch_size}")

        # OpenSearch connection settings
        local_host = 'os.gopay.com'
        local_port = '443'

        if hasattr(self, "ssh_tunnel") and self.ssh_tunnel.is_active:
            logging.info("OK - Tunnel is active.")
            local_host, local_port = self.ssh_tunnel.local_bind_address
        else:
            logging.warning("SSH tunnel is not active or not configured.")

        parallel = params.get(KEY_PARALLEL, {}) or {}
        client_cfg = {
            "host": local_host,
            "port": local_port,
            "http_auth": (username, password),
            "timeout": int(parallel.get(KEY_PARALLEL_TIMEOUT, 30)),
        }

        # OpenSearch client initialization
        client = OpenSearch(
            hosts=[{"host": local_host, "port": local_port}],
            http_auth=(username, password),
            use_ssl=True,
            verify_certs=False,
            ssl_assert_hostname=False,
            ssl_show_warn=False,
            timeout=30,
            http_compress=True,
        )
        log_memory_usage("after_client_init")

        # Optional daily document count table (same filters as the main query)
        daily_settings = params.get(KEY_DAILY_COUNTS, {}) or {}
        if daily_settings.get("enabled", False):
            self.write_daily_counts(client, index_name, daily_settings)

        # File paths
        csv_file = self.create_out_table_definition("os_output.csv")
        out_table_path = csv_file.full_path
        last_item_path = os.path.join(os.path.dirname(out_table_path), "last_item.csv")
        in_table_path = "../data/in/tables/last_item.csv"

        logging.info(f"{in_table_path} exists: {os.path.exists(in_table_path)}")

        last_id = None
        last_timestamp = None

        if os.path.exists(in_table_path):
            try:
                last_item_df = pd.read_csv(in_table_path, dtype=str)
                if not last_item_df.empty:
                    last_id = last_item_df.iloc[0]["id"]
                    last_timestamp = last_item_df.iloc[0]["timestamp_cz"]
                    print(f"Continuing from last timestamp: {last_timestamp} (ID: {last_id})")
            except Exception as e:
                print(f"Error reading last_item.csv: {e}")

        if not last_timestamp or not isinstance(last_timestamp, str):
            last_timestamp = f"{param_date}"

        # Time range setup
        prague_tz = PRAGUE_TZ
        last_timestamp_dt = datetime.strptime(last_timestamp, "%Y-%m-%dT%H:%M:%S")
        last_timestamp_dt = prague_tz.localize(last_timestamp_dt)
        last_timestamp_dt_minus = last_timestamp_dt - timedelta(minutes=5)
        last_timestamp_utc = last_timestamp_dt_minus.astimezone(pytz.utc).strftime("%Y-%m-%dT%H:%M:%S")
        upper_timestamp_dt = (last_timestamp_dt + timedelta(hours=param_hours)).replace(second=0, microsecond=0)
        upper_timestamp_utc = upper_timestamp_dt.astimezone(pytz.utc).strftime("%Y-%m-%dT%H:%M:%S")

        log_memory_usage("after_time_setup")

        workers = int(parallel.get(KEY_PARALLEL_WORKERS, 1) or 1)
        if workers > 1:
            try:
                self.extract_parallel(client_cfg, index_name, batch_size, last_timestamp_utc, upper_timestamp_utc,
                                      out_table_path, last_item_path, workers, parallel)
            finally:
                print(f"\n⏱️  Data extraction completed in {time.time() - start_time:.2f} seconds")
            return

        query = build_main_query(last_timestamp_utc, upper_timestamp_utc, batch_size)

        scroll_time = "10m"
        file_exists = os.path.exists(out_table_path)
        batch_counter = 0
        total_saved = 0

        try:
            response = client.search(
                body=query,
                index=index_name,
                scroll=scroll_time,
                params={"filter_path": "_scroll_id,hits.hits._id,hits.hits._index,hits.hits._source"}
            )
            scroll_id = response.get("_scroll_id")
            hits = response.get("hits", {}).get("hits", [])
            log_memory_usage("after_initial_search")

            while hits:
                batch_counter += 1
                filtered_data = transform_hits(hits)

                if filtered_data is not None:
                    # Safe CSV Save
                    filtered_data.to_csv(
                        out_table_path,
                        mode='a',
                        header=not file_exists,
                        chunksize=1000,
                        encoding='utf-8',
                        **CSV_OPTIONS
                    )

                    file_exists = True
                    total_saved += len(filtered_data)

                    last_id = str(filtered_data['system_log_id'].iloc[-1])
                    last_source = hits[-1].get("_source") or {}
                    last_timestamp = last_source.get("@timestamp")

                    del filtered_data

                if batch_counter % 100 == 0 or batch_counter == 1:
                    print(f"Saved {total_saved:,} rows to file {out_table_path}".replace(",", " "))

                response = client.scroll(scroll_id=scroll_id, scroll=scroll_time)
                hits = response.get("hits", {}).get("hits", [])

                if last_id and last_timestamp:
                    last_timestamp_dt = datetime.strptime(last_timestamp, "%Y-%m-%dT%H:%M:%S.%fZ").replace(
                        tzinfo=pytz.utc)
                    last_timestamp_cz = last_timestamp_dt.astimezone(prague_tz).strftime("%Y-%m-%dT%H:%M:%S")
                    last_item_df = pd.DataFrame(
                        [{"id": last_id, "timestamp": last_timestamp, "timestamp_cz": last_timestamp_cz}])
                    last_item_df.to_csv(last_item_path, index=False)

            print(f"Finished processing. Total records saved: {total_saved:,}".replace(",", " "))

        except Exception as e:
            print(f"Data extraction failed: {e}")
            raise UserException(f"Data extraction failed: {e}") from e
        finally:
            end_time = time.time()
            print(f"\n⏱️  Data extraction completed in {end_time - start_time:.2f} seconds")

    # -----------------------------------------------------------------------
    def extract_parallel(self, client_cfg, index_name, batch_size, lower_utc, upper_utc,
                         out_table_path, last_item_path, workers, settings):
        """Downloads the range in parallel time windows; one writer appends to os_output.csv."""
        window_minutes = int(settings.get(KEY_PARALLEL_WINDOW, 60))
        verify = bool(settings.get(KEY_PARALLEL_VERIFY, True))
        backend = str(settings.get(KEY_PARALLEL_BACKEND, "auto")).lower()
        if backend not in ("auto", "thread", "process"):
            raise UserException("parallel.backend must be one of: auto, thread, process.")
        if backend == "auto":
            backend = "thread" if os.environ.get("KBC_PROJECTID") else "process"

        windows = split_time_windows(lower_utc, upper_utc, window_minutes)
        print(f"Parallel extraction: {len(windows)} window(s) of {window_minutes} min (UTC), "
              f"{workers} worker(s), backend {backend}, range gt {lower_utc} lte {upper_utc} (UTC)")

        file_exists = os.path.exists(out_table_path)
        out = open(out_table_path, "ab")
        if not file_exists:
            hb = io.StringIO()
            pd.DataFrame(columns=OUTPUT_COLUMNS).to_csv(hb, header=True, **CSV_OPTIONS)
            out.write(hb.getvalue().encode("utf-8"))

        def create_pool(kind):
            if kind == "thread":
                import queue as queue_mod
                import threading
                from concurrent.futures import ThreadPoolExecutor
                ev = threading.Event()
                q = queue_mod.Queue(maxsize=workers * 2)
                return ThreadPoolExecutor(max_workers=workers), q, ev, {"out_queue": q, "stop": ev}
            import multiprocessing
            from concurrent.futures import ProcessPoolExecutor
            ctx = multiprocessing.get_context("spawn")
            q = ctx.Queue(maxsize=workers * 2)
            return (ProcessPoolExecutor(max_workers=workers, mp_context=ctx, initializer=_init_worker,
                                        initargs=(q,)), q, None, {})

        pool, queue, stop, extra = create_pool(backend)

        def submit_all():
            return [pool.submit(extract_window_worker, label, client_cfg, index_name, rng, batch_size, verify,
                                **extra) for label, rng in windows]

        total, done = 0, 0
        checks = []
        best_ts, best_raw, best_id = None, None, None
        failed = True
        try:
            try:
                futures = submit_all()
            except OSError as e:
                if backend != "process":
                    raise
                # e.g. Windows + virtualenv: a new Python process cannot be started -> use threads
                logging.warning(f"Cannot start worker processes ({e}); falling back to threads.")
                pool.shutdown(wait=False, cancel_futures=True)
                backend = "thread"
                pool, queue, stop, extra = create_pool(backend)
                futures = submit_all()
            while done < len(windows):
                try:
                    msg = queue.get(timeout=30)
                except Exception:  # queue empty – check whether a worker crashed
                    for fut in futures:
                        if fut.done() and fut.exception():
                            raise UserException(f"Worker failed: {fut.exception()}")
                    continue
                if msg[0] == "data":
                    out.write(msg[1])
                elif msg[0] == "done":
                    _, label, cnt, expected, ts_raw, doc_id = msg
                    done += 1
                    total += cnt
                    checks.append((label, expected, cnt))
                    ts = parse_source_timestamp(ts_raw)
                    if ts is not None and (best_ts is None or ts > best_ts):
                        best_ts, best_raw, best_id = ts, ts_raw, doc_id
                    if expected is not None and expected != cnt:
                        logging.warning(f"COUNT MISMATCH in window {label}: OpenSearch {expected}, downloaded {cnt}.")
                    print(f"Window {label} finished ({cnt} docs) – {done}/{len(windows)} windows, "
                          f"{total:,} docs.{memory_info()}".replace(",", " "))
                elif msg[0] == "error":
                    raise UserException(f"Extraction of window {msg[1]} failed: {msg[2]}")
            failed = False
        finally:
            out.close()
            if failed:
                if stop is not None:
                    stop.set()
                    pool.shutdown(wait=True, cancel_futures=True)
                else:
                    for proc in list(getattr(pool, "_processes", {}).values()):
                        proc.terminate()
                    pool.shutdown(wait=False, cancel_futures=True)
            else:
                pool.shutdown(wait=True)

        print(f"Finished processing. Total records saved: {total:,}".replace(",", " "))

        if verify:
            self._report_counts(checks, settings)

        # last_item.csv – the newest downloaded document (written only after a successful run)
        if best_raw and best_id:
            last_cz = best_ts.astimezone(PRAGUE_TZ).strftime("%Y-%m-%dT%H:%M:%S")
            pd.DataFrame([{"id": str(best_id), "timestamp": best_raw, "timestamp_cz": last_cz}]).to_csv(
                last_item_path, index=False)
            print(f"last_item.csv updated: {last_cz} (ID: {best_id})")

    @staticmethod
    def _report_counts(checks, settings):
        days = {}
        bad = []
        for label, expected, cnt in checks:
            d = days.setdefault(label[:10], [0, 0])
            d[0] += expected
            d[1] += cnt
            if expected != cnt:
                bad.append(f"{label} (expected {expected}, got {cnt})")
        print("Count check per day (UTC; OpenSearch vs. downloaded):")
        for day in sorted(days):
            exp, got = days[day]
            print(f"  {day}: expected {exp:>12,}  downloaded {got:>12,}  diff {got - exp:>+8,}  "
                  f"{'OK' if exp == got else 'MISMATCH'}".replace(",", " "))
        if bad:
            msg = (f"Count check failed for {len(bad)} window(s): " + "; ".join(bad) +
                   ". The run is not complete.")
            if settings.get(KEY_PARALLEL_FAIL_MISMATCH, True):
                raise UserException(msg)
            logging.warning(msg)
        else:
            print("Count check OK – all windows match OpenSearch.")

    # -----------------------------------------------------------------------
    @staticmethod
    def build_daily_counts_query(settings):
        try:
            days = int(settings.get("days", 30))
        except (TypeError, ValueError):
            raise UserException("daily_counts.days must be an integer.")
        if days < 1:
            raise UserException("daily_counts.days must be greater than zero.")
        time_zone = settings.get("time_zone", "Europe/Prague")
        if settings.get("include_current_day", False):
            start_offset = days - 1
            range_start = "now/d" if start_offset == 0 else f"now-{start_offset}d/d"
            range_end, bound_max = "now+1d/d", "now/d"
        else:
            range_start, range_end, bound_max = f"now-{days}d/d", "now/d", "now-1d/d"
        return {
            "size": 0,
            "query": {
                "bool": {
                    "filter": [{"range": {"@timestamp": {"gte": range_start, "lt": range_end,
                                                         "time_zone": time_zone}}}],
                    "must_not": copy.deepcopy(EXCLUDED_FILTERS)
                }
            },
            "aggs": {
                "logs_by_day": {
                    "date_histogram": {
                        "field": "@timestamp",
                        "calendar_interval": "day",
                        "time_zone": time_zone,
                        "format": "yyyy-MM-dd",
                        "min_doc_count": 0,
                        "extended_bounds": {"min": range_start, "max": bound_max},
                        "hard_bounds": {"min": range_start, "max": range_end}
                    }
                }
            }
        }

    def write_daily_counts(self, client, index_name, settings):
        """Second output table: number of documents per day, with the same filters as the main query."""
        table_name = (settings.get("storage_table") or DEFAULT_DAILY_TABLE).strip()
        if table_name in ("os_output", "os_output.csv", "last_item", "last_item.csv"):
            raise UserException("daily_counts.storage_table must differ from os_output and last_item.")
        file_name = table_name if table_name.endswith(".csv") else f"{table_name}.csv"
        query = self.build_daily_counts_query(settings)
        print(f"Loading daily document counts for index '{index_name}'.")
        logging.info(f"Daily count query: {json.dumps(query)}")
        response = client.search(index=index_name, body=query, request_cache=False)

        shards = response.get("_shards", {})
        timed_out = bool(response.get("timed_out", False))
        failed_shards = int(shards.get("failed", 0) or 0)
        if timed_out or failed_shards > 0:
            message = (f"Daily count query returned an incomplete result: timed_out={timed_out}, "
                       f"failed_shards={failed_shards}.")
            if settings.get("fail_on_incomplete_result", True):
                raise UserException(message)
            logging.warning(message)
        try:
            buckets = response["aggregations"]["logs_by_day"]["buckets"]
        except KeyError as exc:
            raise UserException("Daily count response does not contain aggregations.logs_by_day.buckets.") from exc

        table = self.create_out_table_definition(file_name, primary_key=["index_name", "log_date"],
                                                 incremental=settings.get("incremental", True))
        updated_at = datetime.now(PRAGUE_TZ).isoformat()
        with open(table.full_path, "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["index_name", "log_date", "source_document_count", "updated_at_prague"])
            for b in buckets:
                w.writerow([index_name, b["key_as_string"], b["doc_count"], updated_at])
        self.write_manifest(table)
        print(f"Daily count table {file_name} prepared: {len(buckets)} days, "
              f"{sum(int(b['doc_count']) for b in buckets):,} documents.".replace(",", " "))

    def _create_and_start_ssh_tunnel(self, params):
        """Sets up and starts the SSH tunnel."""
        try:
            logging.info("Validating SSH parameters...")
            ssh_params = params.get(KEY_SSH)
            ssh_username = ssh_params.get(KEY_SSH_USERNAME)
            private_key = ssh_params.get(KEY_SSH_KEYS, {}).get(KEY_SSH_PRIVATE_KEY)
            ssh_tunnel_host = ssh_params.get(KEY_SSH_TUNNEL_HOST)
            ssh_tunnel_port = ssh_params.get(KEY_SSH_TUNNEL_PORT, 22)
            db_params = params.get(KEY_GROUP_DB)
            db_hostname = db_params.get(KEY_DB_HOSTNAME)
            db_port = int(db_params.get(KEY_DB_PORT))

            is_valid, error_message = self.is_valid_rsa(private_key)
            if not is_valid:
                raise UserException(f"Invalid RSA key: {error_message}")

            self.ssh_tunnel = SSHTunnelForwarder(
                ssh_address_or_host=(ssh_tunnel_host, ssh_tunnel_port),
                ssh_username=ssh_username,
                ssh_pkey=get_private_key(private_key, None),
                remote_bind_address=(db_hostname, db_port),
                local_bind_address=(LOCAL_BIND_ADDRESS, 0)
            )
            self.ssh_tunnel.start()
            logging.info("SSH tunnel established.")

        except Exception as e:
            logging.error(f"Failed to start SSH tunnel: {e}")
            raise UserException(f"Failed to establish SSH tunnel: {e}")

    @staticmethod
    def is_valid_rsa(rsa_key):
        if not rsa_key.startswith(RSA_HEADER):
            return False, "RSA key header missing."
        return True, ""

    def run(self):
        """Main execution logic."""
        self.validate_configuration_parameters(REQUIRED_PARAMETERS)
        params = self.configuration.parameters
        self.validate_params(params)
        self.debug_mode = params.get("debug", False)

        logging.getLogger("opensearch").setLevel(logging.WARNING)
        logging.getLogger("urllib3").setLevel(logging.CRITICAL)

        ssh_tunnel_started = False
        try:
            if params.get(KEY_SSH, {}).get(KEY_USE_SSH, False):
                self._create_and_start_ssh_tunnel(params)
                ssh_tunnel_started = True

            self.get_data_client(params)
        except Exception as e:
            logging.error(f"Unexpected error: {str(e)}")
            raise
        finally:
            if ssh_tunnel_started and hasattr(self, "ssh_tunnel") and self.ssh_tunnel.is_active:
                self.ssh_tunnel.stop()


if __name__ == "__main__":
    try:
        logging.basicConfig(level=logging.INFO)
        comp = Component()
        comp.execute_action()
    except UserException as exc:
        logging.exception(exc)
        exit(1)
    except Exception as exc:
        logging.exception(exc)
        exit(2)
