# Historical objects Parquet archive

The exporter adds one bounded, verified version range at a time from the Mainnet read replica. The first cloud batch uses the same format and reader as later batches. It does not change Postgres, backfill history, or touch `current_objects`. Limits are one reader, 1 million rows, 100 MiB of Parquet and 10 minutes per batch; the Job must also enforce a 600-second active deadline. A restart does not reset the deadline.

Source connection uses libpq's `PGHOST`, `PGPORT` and `PGUSER` supplied by the Job; database and relation are fixed to `postgres.public.objects`. On GKE, use an approved IAM-authenticated connection to the Tokyo regular read pool and dedicated Workload Identity credentials. The process rejects a primary. Cloud mode uses Application Default Credentials and the proposed durable root `gs://aptos-indexer-data-parquet-mainnet/objects-postgres-archive/v1/`. That root is **not approved for writes yet**; the earlier approval covered the canary prefix. The runtime identity needs create/get only under the approved root, not delete or list. Do not run cloud mode from a laptop.

```sh
python scripts/objects_archive_canary/export.py \
  --start 6328207696 --end 6328209743 --run-id local-smoke --local-dir /tmp/objects-archive
python scripts/objects_archive_canary/verify.py \
  --start 6328207696 --end 6328209743 --run-id local-smoke --local-dir /tmp/objects-archive \
  --restore-jsonl /tmp/objects-restore.jsonl
python -m unittest discover -s scripts/objects_archive_canary -p 'test_*.py'
```

`job.yaml.tmpl` is a draft, not a deployable manifest. Render the exporter image from its CI-built digest and the Auth Proxy image from its approved digest. Supply the IAM database username for the dedicated canary service account and a new short run ID. The draft uses the Tokyo `regularpri` PSC endpoint and the last 20,000 versions of the historical `objects` relation. Verify the database identity's actual access, storage prefix grants, and load abort procedure before deploying.

`archive.json` defines the source, composite key, and v1 schema. Batch files live under `ranges/<start>-<end>/<run-id>/`, with zero-padded ten-digit inclusive version bounds. Each page checkpoint records rows, key boundaries, SHA-256, and GCS generation. A retry uses the same bounds, run ID, and image digest; an uncheckpointed file is reused only if it matches the source page byte-for-byte.

`result.json` marks a range complete only after the exporter exhausts the range and matches an independent Postgres count. A cap or timeout never certifies a complete range. The verifier rereads committed pages, checks the schema, page hashes and generations, and rejects partial ranges. `--restore-jsonl` writes a new local file only after all checks pass. PostgreSQL `numeric` and timestamp values use text encodings to preserve precision on restore. This certifies individual batches, not complete coverage of the historical table.
