import argparse
import json
import os
import tempfile
import time
from pathlib import Path

from export import (
    ARCHIVE,
    MAX_BYTES,
    MAX_ROWS,
    MAX_SECONDS,
    add_batch_arguments,
    json_bytes,
    key,
    page_record,
    parse_batch_arguments,
    read_page,
    validate_keys,
)


def require(store, name, deadline):
    result = store.get(name, deadline)
    if result is None:
        raise ValueError(f"missing required archive file: {name}")
    return result


def verify(archive, batch, start, end, output=None):
    deadline = time.time() + MAX_SECONDS
    if json.loads(require(archive, "archive.json", deadline)[0]) != ARCHIVE:
        raise ValueError("unsupported archive contract")
    run = json.loads(require(batch, "run.json", deadline)[0])
    result = json.loads(require(batch, "result.json", deadline)[0])
    if (run.get("schema") != 1 or (run.get("start"), run.get("end")) != (start, end)
            or (result.get("start"), result.get("end")) != (start, end)):
        raise ValueError("range metadata does not match the requested batch")
    if result.get("reason") != "range_complete":
        raise ValueError("capped batch is not a complete archive range")
    limit, page_count = run["page_rows"], result["pages"]
    if (not 1 <= limit <= MAX_ROWS or not 0 <= page_count <= (MAX_ROWS + limit - 1) // limit
            or result["source_rows"] != result["rows"]):
        raise ValueError("invalid range totals")
    total_rows = total_bytes = 0
    after = None
    for index in range(page_count):
        base = f"page-{index:06d}"
        name = base + ".parquet"
        checkpoint = json.loads(require(batch, base + ".json", deadline)[0])
        data, generation = require(batch, name, deadline)
        rows = read_page(data)
        keys = [key(row) for row in rows]
        validate_keys(keys, start, end, after, limit)
        if checkpoint != page_record(name, data, keys, generation):
            raise ValueError(f"checkpoint does not match {name}")
        total_rows += len(keys)
        total_bytes += len(data)
        after = keys[-1]
        if total_rows > MAX_ROWS or total_bytes > MAX_BYTES:
            raise ValueError("batch exceeds archive verification limits")
        if output is not None:
            for row in rows:
                output.write(json_bytes(row) + b"\n")
    if (total_rows, total_bytes, list(after) if after else None) != (
        result["rows"], result["parquet_bytes"], result["last"],
    ):
        raise ValueError("result does not match verified archive pages")
    return result


def verify_to_file(archive, batch, start, end, target):
    if target.exists():
        raise FileExistsError(target)
    fd, temporary = tempfile.mkstemp(dir=target.parent)
    try:
        with os.fdopen(fd, "wb") as out:
            result = verify(archive, batch, start, end, output=out)
            out.flush()
            os.fsync(out.fileno())
        os.link(temporary, target)
        return result
    finally:
        os.unlink(temporary)


def main():
    parser = argparse.ArgumentParser(description="Verify a complete historical objects archive range.")
    add_batch_arguments(parser)
    parser.add_argument("--restore-jsonl", type=Path, help="Write verified rows to a new local restore file.")
    args, archive, batch = parse_batch_arguments(parser)
    if args.restore_jsonl is None:
        result = verify(archive, batch, args.start, args.end)
    else:
        result = verify_to_file(archive, batch, args.start, args.end, args.restore_jsonl)
    print(json_bytes(result).decode(), flush=True)


if __name__ == "__main__":
    main()
