#!/usr/bin/env python3
import argparse
import hashlib
import io
import json
import os
import re
import subprocess
import tempfile
import time
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

GCS_BUCKET = "aptos-indexer-data-parquet-mainnet"
GCS_PREFIX = "objects-postgres-archive/v1"
FIRST_VERSION = 144_201_952
LAST_VERSION = 6_328_209_743
MAX_ROWS = 1_000_000
MAX_BYTES = 100 * 1024 * 1024
MAX_SECONDS = 600
PAGE_ROWS = 16_384

SCHEMA = pa.schema([
    ("transaction_version", pa.int64()),
    ("write_set_change_index", pa.int64()),
    ("object_address", pa.string()),
    ("owner_address", pa.string()),
    ("state_key_hash", pa.string()),
    ("guid_creation_num", pa.string()),
    ("allow_ungated_transfer", pa.bool_()),
    ("is_deleted", pa.bool_()),
    ("inserted_at", pa.string()),
    ("untransferrable", pa.bool_()),
])
COLUMNS = ", ".join(
    f"{name}::text AS {name}" if name in {"guid_creation_num", "inserted_at"} else name
    for name in SCHEMA.names
)
ARCHIVE = {
    "format": "aptos-postgres-objects-v1",
    "network": "mainnet",
    "source": "postgres.public.objects",
    "key": SCHEMA.names[:2],
    "columns": {field.name: str(field.type) for field in SCHEMA},
    "text_encodings": {"guid_creation_num": "postgres-numeric", "inserted_at": "postgres-iso-timestamp"},
}


def json_bytes(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def remaining(deadline, cap):
    seconds = deadline - time.time()
    if seconds <= 0:
        raise TimeoutError("canary deadline reached")
    return min(seconds, cap)


class LocalStore:
    def __init__(self, root):
        self.root = root

    def get(self, name, deadline):
        remaining(deadline, MAX_SECONDS)
        try:
            return (self.root / name).read_bytes(), None
        except FileNotFoundError:
            return None

    def create(self, name, data, deadline):
        remaining(deadline, MAX_SECONDS)
        target = self.root / name
        target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        fd, temporary = tempfile.mkstemp(dir=target.parent)
        try:
            with os.fdopen(fd, "wb") as out:
                out.write(data)
                out.flush()
                os.fsync(out.fileno())
            try:
                os.link(temporary, target)
            except FileExistsError:
                pass
        finally:
            os.unlink(temporary)


class GcsStore:
    def __init__(self):
        from google.api_core.exceptions import PreconditionFailed
        from google.cloud import storage

        self.bucket = storage.Client().bucket(GCS_BUCKET)
        self.prefix = GCS_PREFIX
        self.precondition_failed = PreconditionFailed

    def get(self, name, deadline):
        blob = self.bucket.get_blob(f"{self.prefix}/{name}", timeout=remaining(deadline, 15), retry=None)
        if blob is None:
            return None
        if blob.size > (MAX_BYTES if name.endswith(".parquet") else 64 * 1024):
            raise ValueError(f"existing {name} exceeds the allowed object size")
        data = blob.download_as_bytes(
            if_generation_match=blob.generation, timeout=remaining(deadline, 15), retry=None
        )
        return data, str(blob.generation)

    def create(self, name, data, deadline):
        blob = self.bucket.blob(f"{self.prefix}/{name}")
        try:
            blob.upload_from_string(
                data, if_generation_match=0, timeout=remaining(deadline, 15), retry=None,
                content_type="application/vnd.apache.parquet" if name.endswith(".parquet") else "application/json",
            )
        except self.precondition_failed:
            pass


class BatchStore:
    def __init__(self, archive_store, start, end, run_id):
        self.archive_store = archive_store
        self.prefix = f"ranges/{start:010d}-{end:010d}/{run_id}"

    def get(self, name, deadline):
        return self.archive_store.get(f"{self.prefix}/{name}", deadline)

    def create(self, name, data, deadline):
        self.archive_store.create(f"{self.prefix}/{name}", data, deadline)


def publish(store, name, data, deadline):
    store.create(name, data, deadline)
    found = store.get(name, deadline)
    if found is None or found[0] != data:
        raise ValueError(f"existing {name} does not match expected content")
    return found[1]


def read_replica(query, deadline):
    sql = rf"""
      BEGIN READ ONLY;
      SET LOCAL statement_timeout = '10s';
      SET LOCAL lock_timeout = '1s';
      SET LOCAL max_parallel_workers_per_gather = 0;
      SET LOCAL datestyle = 'ISO, YMD';
      SELECT pg_is_in_recovery() AS replica \gset
      \echo :replica
      \if :replica
      {query}
      SELECT pg_is_in_recovery();
      \endif
      ROLLBACK;
    """
    output = subprocess.run(
        ["psql", "-X", "-w", "-qAt", "-v", "ON_ERROR_STOP=1", "-d", "postgres"],
        input=sql, text=True, stdout=subprocess.PIPE, check=True,
        timeout=remaining(deadline, 15), env={**os.environ, "PGCONNECT_TIMEOUT": "5"},
    ).stdout.splitlines()
    if len(output) < 2 or output[0] != "t" or output[-1] != "t":
        raise ValueError("expected a PostgreSQL read replica throughout the query")
    return output[1:-1]


def fetch_rows(start, end, after, limit, deadline):
    after_sql = "" if after is None else f"AND (transaction_version, write_set_change_index) > ({after[0]}, {after[1]})"
    output = read_replica(f"""
      SELECT row_to_json(page) FROM (
          SELECT {COLUMNS} FROM public.objects
          WHERE pg_is_in_recovery() AND transaction_version BETWEEN {start} AND {end} {after_sql}
          ORDER BY transaction_version, write_set_change_index LIMIT {limit}
      ) page;
    """, deadline)
    return [json.loads(line) for line in output]


def count_rows(start, end, deadline):
    return int(read_replica(f"""
      SELECT count(*) FROM public.objects
      WHERE pg_is_in_recovery() AND transaction_version BETWEEN {start} AND {end};
    """, deadline)[0])


def key(row):
    return row["transaction_version"], row["write_set_change_index"]


def validate_keys(keys, start, end, after, limit):
    if (not keys or len(keys) > limit or keys != sorted(set(keys))
            or not start <= keys[0][0] <= keys[-1][0] <= end
            or (after is not None and keys[0] <= after)):
        raise ValueError("page has invalid keys or row count")


def resume_page(store, page_name, checkpoint, after, start, end, limit, deadline):
    page = store.get(page_name, deadline)
    if page is None:
        raise ValueError(f"checkpoint references missing {page_name}")
    data, generation = page
    keys = [key(row) for row in read_page(data, columns=SCHEMA.names[:2])]
    validate_keys(keys, start, end, after, limit)
    if checkpoint != page_record(page_name, data, keys, generation):
        raise ValueError(f"checkpoint does not match {page_name}")
    return keys[-1], len(keys), len(data)


def read_page(data, columns=None):
    parquet = pq.ParquetFile(io.BytesIO(data))
    if not parquet.schema_arrow.equals(SCHEMA):
        raise ValueError("Parquet schema does not match archive contract")
    return parquet.read(columns=columns, use_threads=False).to_pylist()


def page_record(name, data, keys, generation):
    return dict(file=name, bytes=len(data), rows=len(keys), first=list(keys[0]),
                last=list(keys[-1]), sha256=sha256(data), generation=generation)


def run(store, start, end, fetch=fetch_rows, count_source=count_rows, deadline=None):
    deadline = time.time() + MAX_SECONDS if deadline is None else deadline
    config = dict(schema=1, start=start, end=end, page_rows=PAGE_ROWS,
                  max_rows=MAX_ROWS, max_parquet_bytes=MAX_BYTES, max_seconds=MAX_SECONDS)
    current = store.get("run.json", deadline)
    if current is None:
        store.create("run.json", json_bytes(dict(config, deadline=deadline)), deadline)
        current = store.get("run.json", deadline)
    if current is None:
        raise ValueError("run metadata was not persisted")
    metadata = json.loads(current[0])
    if metadata != dict(config, deadline=metadata.get("deadline")):
        raise ValueError("run configuration changed; use a new run ID")
    deadline = min(deadline, metadata["deadline"])
    total_rows = total_bytes = page_number = 0
    after = None
    reason = "row_limit"
    finished = store.get("result.json", deadline)
    while total_rows < MAX_ROWS:
        limit = min(PAGE_ROWS, MAX_ROWS - total_rows)
        name = f"page-{page_number:06d}"
        page_name, checkpoint_name = name + ".parquet", name + ".json"
        saved = store.get(checkpoint_name, deadline)
        if saved:
            after, count, size = resume_page(store, page_name, json.loads(saved[0]), after, start, end, limit, deadline)
        elif finished:
            break
        else:
            rows = fetch(start, end, after, limit, deadline)
            if not rows:
                reason = "range_complete"
                break
            keys = [key(row) for row in rows]
            validate_keys(keys, start, end, after, limit)
            out = io.BytesIO()
            pq.write_table(pa.Table.from_pylist(rows, schema=SCHEMA), out, compression="zstd")
            data = out.getvalue()
            if total_bytes + len(data) > MAX_BYTES:
                reason = "byte_limit"
                break
            if read_page(data) != rows:
                raise ValueError("Parquet row verification failed")
            generation = publish(store, page_name, data, deadline)
            checkpoint = page_record(page_name, data, keys, generation)
            publish(store, checkpoint_name, json_bytes(checkpoint), deadline)
            after, count, size = keys[-1], len(keys), len(data)
            print(json_bytes(checkpoint).decode(), flush=True)
        total_rows += count
        total_bytes += size
        page_number += 1
        if total_bytes > MAX_BYTES:
            raise ValueError("persisted pages exceed the byte budget")
        if count < limit:
            reason = "range_complete"
            break
    result = dict(start=start, end=end, rows=total_rows, parquet_bytes=total_bytes,
                  pages=page_number, last=list(after) if after else None, reason=reason,
                  source_rows=None)
    if finished:
        prior = json.loads(finished[0])
        if prior.get("reason") not in {"row_limit", "byte_limit", "range_complete"}:
            raise ValueError("invalid completion reason")
        expected_count = total_rows if prior["reason"] == "range_complete" else None
        if prior != dict(result, reason=prior["reason"], source_rows=expected_count):
            raise ValueError("result does not match verified pages")
        return prior
    if reason == "range_complete":
        result["source_rows"] = count_source(start, end, deadline)
        if result["source_rows"] != total_rows:
            raise ValueError("archive row count does not match the source range")
    publish(store, "result.json", json_bytes(result), deadline)
    return result


def add_batch_arguments(parser):
    parser.add_argument("--start", type=int, required=True)
    parser.add_argument("--end", type=int, required=True)
    parser.add_argument("--run-id", required=True)
    output = parser.add_mutually_exclusive_group(required=True)
    output.add_argument("--gcs", action="store_true")
    output.add_argument("--local-dir", type=Path)


def parse_batch_arguments(parser):
    args = parser.parse_args()
    if not FIRST_VERSION <= args.start <= args.end <= LAST_VERSION:
        parser.error("range must be inside the known historical Mainnet objects span")
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,62}", args.run_id):
        parser.error("run ID must be 1–63 lowercase letters, digits or hyphens, starting alphanumeric")
    store = GcsStore() if args.gcs else LocalStore(args.local_dir)
    return args, store, BatchStore(store, args.start, args.end, args.run_id)


def main():
    parser = argparse.ArgumentParser(description="Export a bounded range to the historical objects archive.")
    add_batch_arguments(parser)
    args, archive, batch = parse_batch_arguments(parser)
    deadline = time.time() + MAX_SECONDS
    publish(archive, "archive.json", json_bytes(ARCHIVE), deadline)
    print(json_bytes(run(batch, args.start, args.end, deadline=deadline)).decode(), flush=True)


if __name__ == "__main__":
    main()
