"""Convierte un dump .tar.zst en Parquet y lo deja en GCS (staging).

Fase 4a: GCS (tar.zst) -> Parquet.
La carga a BigQuery es la Fase 4b.

Uso:
    .venv\\Scripts\\python.exe ingest\\dump_to_parquet.py 2826
    .venv\\Scripts\\python.exe ingest\\dump_to_parquet.py --all
    .venv\\Scripts\\python.exe ingest\\dump_to_parquet.py --all --local

--local lee data/raw/<id>.tar.zst en vez de GCS: no paga salida de datos y
sirve para depurar, pero el pipeline real lee del lago.
"""
import argparse
import datetime as dt
import json
import os
import sys
import tarfile
import time
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import zstandard as zstd
from google.api_core.exceptions import NotFound
from google.cloud import storage

ROOT = Path(__file__).resolve().parent.parent
SOURCE_PREFIX = "raw/listenbrainz/incremental"
OUT_PREFIX = "staging/parquet"
LOCAL_OUT = ROOT / "data" / "staging" / "parquet"

SCHEMA = pa.schema([
    ("user_name", pa.string()),
    ("timestamp", pa.timestamp("s", tz="UTC")),
    ("recording_msid", pa.string()),
    ("track_name", pa.string()),
    ("artist_name", pa.string()),
    ("release_name", pa.string()),
    ("duration_ms", pa.int64()),
    ("submission_client", pa.string()),
    ("recording_mbid", pa.string()),
    ("dump_id", pa.string()),
])
COLUMNS = [field.name for field in SCHEMA]


def load_env():
    path = ROOT / ".env"
    if not path.is_file():
        sys.exit(f"ERROR: no existe {path}\nCopia .env.example a .env y rellenalo.")
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


def require(name):
    value = os.environ.get(name)
    if not value:
        sys.exit(f"ERROR: falta la variable {name} en .env")
    return value


def resolve_credentials():
    raw = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
    if not raw:
        return
    path = Path(raw)
    if not path.is_absolute():
        path = (ROOT / path).resolve()
    if not path.is_file():
        sys.exit(f"ERROR: no existe el JSON de credenciales en {path}")
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = str(path)


def as_int(value):
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def build_table(cols):
    arrays = []
    for field in SCHEMA:
        values = cols[field.name]
        if field.name == "timestamp":
            arrays.append(pa.array(values, type=pa.int64()).cast(pa.timestamp("s", tz="UTC")))
        else:
            arrays.append(pa.array(values, type=field.type))
    return pa.Table.from_arrays(arrays, schema=SCHEMA)


def convert(fileobj, dump_id, out_path, batch_size):
    writer = pq.ParquetWriter(out_path, SCHEMA, compression="snappy")
    cols = {name: [] for name in COLUMNS}
    rows = 0
    members = 0
    ts_min = ts_max = None
    started = time.time()

    try:
        with zstd.ZstdDecompressor().stream_reader(fileobj) as rd:
            with tarfile.open(fileobj=rd, mode="r|") as tar:
                for member in tar:
                    if not member.isfile() or not member.name.endswith(".listens"):
                        continue

                    members += 1
                    fh = tar.extractfile(member)
                    if fh is None:
                        continue

                    for raw in fh:
                        raw = raw.strip()
                        if not raw:
                            continue

                        record = json.loads(raw)
                        metadata = record.get("track_metadata") or {}
                        extra = metadata.get("additional_info") or {}
                        ts = record.get("timestamp")

                        cols["user_name"].append(record.get("user_name"))
                        cols["timestamp"].append(ts)
                        cols["recording_msid"].append(record.get("recording_msid"))
                        cols["track_name"].append(metadata.get("track_name"))
                        cols["artist_name"].append(metadata.get("artist_name"))
                        cols["release_name"].append(metadata.get("release_name"))
                        cols["duration_ms"].append(as_int(extra.get("duration_ms")))
                        cols["submission_client"].append(extra.get("submission_client"))
                        cols["recording_mbid"].append(extra.get("recording_mbid"))
                        cols["dump_id"].append(dump_id)

                        rows += 1
                        if ts is not None:
                            ts_min = ts if ts_min is None else min(ts_min, ts)
                            ts_max = ts if ts_max is None else max(ts_max, ts)

                        if rows % batch_size == 0:
                            writer.write_table(build_table(cols))
                            for values in cols.values():
                                values.clear()

                        if rows % 2_000_000 == 0:
                            print(f"  {rows:,} filas ({int(time.time() - started)}s)", flush=True)

        if cols["user_name"]:
            writer.write_table(build_table(cols))
            for values in cols.values():
                values.clear()
    finally:
        writer.close()

    return {"rows": rows, "members": members, "ts_min": ts_min, "ts_max": ts_max}


def discover_dumps(client, bucket):
    iterator = client.list_blobs(bucket, prefix=SOURCE_PREFIX + "/", delimiter="/")
    list(iterator)
    return sorted(p.rstrip("/").rsplit("/", 1)[-1] for p in iterator.prefixes)


def main():
    ap = argparse.ArgumentParser(description="Convierte dumps .tar.zst a Parquet.")
    ap.add_argument("dump_ids", nargs="*", help="ids de dump (p.ej. 2826)")
    ap.add_argument("--all", action="store_true", help="todos los dumps del lago")
    ap.add_argument("--local", action="store_true", help="lee data/raw en vez de GCS")
    ap.add_argument("--force", action="store_true", help="reconvierte aunque el Parquet exista")
    ap.add_argument("--batch-size", type=int, default=200_000)
    a = ap.parse_args()

    load_env()
    project = require("GCP_PROJECT_ID")
    bucket_name = require("GCS_BUCKET")
    resolve_credentials()

    client = storage.Client(project=project)
    bucket = client.bucket(bucket_name)

    if a.dump_ids:
        ids = a.dump_ids
    elif a.local:
        ids = sorted(p.name.replace(".tar.zst", "")
                     for p in (ROOT / "data" / "raw").glob("*.tar.zst"))
    else:
        ids = discover_dumps(client, bucket)

    if not ids:
        sys.exit("ERROR: no se encontro ningun dump")

    LOCAL_OUT.mkdir(parents=True, exist_ok=True)

    print(f"Proyecto : {project}")
    print(f"Bucket   : gs://{bucket_name}")
    print(f"Origen   : {'LOCAL (data/raw)' if a.local else 'GCS'}")
    print(f"Dumps    : {', '.join(ids)}")
    print()

    converted = skipped = failed = 0

    for dump_id in ids:
        dest = f"{OUT_PREFIX}/{dump_id}.parquet"
        out_blob = bucket.blob(dest)
        out_path = LOCAL_OUT / f"{dump_id}.parquet"

        print(f"[{dump_id}]")

        if not a.force:
            try:
                out_blob.reload()
                print(f"  ya existe gs://{bucket_name}/{dest} -> se omite (usa --force)")
                skipped += 1
                continue
            except NotFound:
                pass

        if a.local:
            source = ROOT / "data" / "raw" / f"{dump_id}.tar.zst"
            if not source.is_file():
                print(f"  ERROR: no existe {source}")
                failed += 1
                continue
            handle = source.open("rb")
        else:
            src_blob = bucket.blob(f"{SOURCE_PREFIX}/{dump_id}/{dump_id}.tar.zst")
            try:
                src_blob.reload()
            except NotFound:
                print(f"  ERROR: no existe gs://{bucket_name}/{src_blob.name}")
                failed += 1
                continue
            print(f"  origen: gs://{bucket_name}/{src_blob.name} ({src_blob.size / 1e6:.1f} MB)")
            handle = src_blob.open("rb")

        try:
            stats = convert(handle, dump_id, out_path, a.batch_size)
        finally:
            handle.close()

        if stats["rows"] == 0:
            print("  ERROR: el dump no tiene filas (puede ser un dump vacio)")
            failed += 1
            continue

        print(f"  filas             : {stats['rows']:,}")
        print(f"  miembros .listens : {stats['members']}")
        print(f"  parquet local     : {out_path.stat().st_size / 1e6:.1f} MB")
        if stats["ts_min"]:
            lo = dt.datetime.fromtimestamp(stats["ts_min"], dt.timezone.utc)
            hi = dt.datetime.fromtimestamp(stats["ts_max"], dt.timezone.utc)
            print(f"  rango temporal    : {lo:%Y-%m-%d} -> {hi:%Y-%m-%d}")

        out_blob.upload_from_filename(
            str(out_path),
            content_type="application/vnd.apache.parquet",
            timeout=600,
        )
        print(f"  subido            : gs://{bucket_name}/{dest}")
        converted += 1

    print()
    print(f"Resumen: {converted} convertidos, {skipped} omitidos, {failed} errores")
    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()