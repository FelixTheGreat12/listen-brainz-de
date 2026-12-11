"""Carga los Parquet de staging en BigQuery y los fusiona en raw_listens.

Fase 4b: GCS (Parquet) -> BigQuery.

Uso:
    .venv\\Scripts\\python.exe ingest\\load_to_bigquery.py 2826
    .venv\\Scripts\\python.exe ingest\\load_to_bigquery.py --all

Idempotente: cada dump se carga en una tabla de staging que se trunca, y
despues un MERGE inserta solo las filas que no estaban ya. Reejecutar el
mismo dump inserta 0 filas.

El MERGE se ejecuta ano a ano porque BigQuery limita a 4000 las particiones
que puede modificar una sola sentencia DML, y estos datos abarcan mas de
8000 dias distintos.
"""
import argparse
import os
import sys
import time
from pathlib import Path

from google.api_core.exceptions import NotFound
from google.cloud import bigquery, storage

ROOT = Path(__file__).resolve().parent.parent
PARQUET_PREFIX = "staging/parquet"

TARGET = "raw_listens"
STAGING = "stg_raw_listens"

BQ_SCHEMA = [
    bigquery.SchemaField("user_name", "STRING"),
    bigquery.SchemaField("timestamp", "TIMESTAMP"),
    bigquery.SchemaField("recording_msid", "STRING"),
    bigquery.SchemaField("track_name", "STRING"),
    bigquery.SchemaField("artist_name", "STRING"),
    bigquery.SchemaField("release_name", "STRING"),
    bigquery.SchemaField("duration_ms", "INTEGER"),
    bigquery.SchemaField("submission_client", "STRING"),
    bigquery.SchemaField("recording_mbid", "STRING"),
    bigquery.SchemaField("dump_id", "STRING"),
]

COLUMNS = [field.name for field in BQ_SCHEMA]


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


def ensure_tables(client, project, dataset):
    """Crea raw_listens (particionada + clusterizada) y recrea el staging.

    El staging NO se particiona a proposito: un load job de BigQuery no puede
    escribir en mas de 4000 particiones, y este dump toca ~8000 dias distintos.
    Se clusteriza por timestamp para que el MERGE por ano pode bloques.
    """
    target_id = f"{project}.{dataset}.{TARGET}"

    try:
        client.get_table(target_id)
        print(f"  tabla destino ya existe: {target_id}")
    except NotFound:
        table = bigquery.Table(target_id, schema=BQ_SCHEMA)
        table.time_partitioning = bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.DAY,
            field="timestamp",
        )
        table.clustering_fields = ["artist_name"]
        client.create_table(table)
        print(f"  tabla creada: {target_id}")
        print("    particion: DATE(timestamp)   cluster: artist_name")

    staging_id = f"{project}.{dataset}.{STAGING}"
    client.delete_table(staging_id, not_found_ok=True)

    staging = bigquery.Table(staging_id, schema=BQ_SCHEMA)
    staging.clustering_fields = ["timestamp"]
    client.create_table(staging)

    return target_id, staging_id


def load_parquet(client, uri, staging_id):
    config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        schema=BQ_SCHEMA,
    )
    job = client.load_table_from_uri(uri, staging_id, job_config=config)
    job.result()
    return client.get_table(staging_id).num_rows


def merge_by_year(client, target_id, staging_id):
    """MERGE en tandas anuales para no superar el limite de 4000 particiones."""
    bounds = list(client.query(
        f"SELECT EXTRACT(YEAR FROM MIN(timestamp)) AS lo, "
        f"EXTRACT(YEAR FROM MAX(timestamp)) AS hi FROM `{staging_id}`"
    ).result())[0]

    if bounds.lo is None:
        return 0

    first, last = int(bounds.lo), int(bounds.hi)
    print(f"  MERGE por ano: {first} -> {last} ({last - first + 1} tandas)")

    cols = ", ".join(COLUMNS)
    values = ", ".join(f"S.{c}" for c in COLUMNS)
    total = 0

    for year in range(first, last + 1):
        start = f"{year}-01-01"
        end = f"{year + 1}-01-01"

        sql = f"""
            MERGE `{target_id}` AS T
            USING (
                SELECT * FROM `{staging_id}`
                WHERE timestamp >= TIMESTAMP('{start}')
                  AND timestamp <  TIMESTAMP('{end}')
            ) AS S
            ON  T.user_name      = S.user_name
            AND T.timestamp      = S.timestamp
            AND T.recording_msid = S.recording_msid
            AND T.timestamp >= TIMESTAMP('{start}')
            AND T.timestamp <  TIMESTAMP('{end}')
            WHEN NOT MATCHED THEN
              INSERT ({cols})
              VALUES ({values})
        """

        job = client.query(sql)
        job.result()
        inserted = job.num_dml_affected_rows or 0
        total += inserted
        if inserted:
            print(f"    {year}: +{inserted:,}")

    return total


def discover_dumps(storage_client, bucket):
    iterator = storage_client.list_blobs(bucket, prefix=PARQUET_PREFIX + "/")
    names = []
    for blob in iterator:
        name = blob.name.rsplit("/", 1)[-1]
        if name.endswith(".parquet"):
            names.append(name.replace(".parquet", ""))
    return sorted(names)


def main():
    ap = argparse.ArgumentParser(description="Carga Parquet en BigQuery con MERGE.")
    ap.add_argument("dump_ids", nargs="*", help="ids de dump (p.ej. 2826)")
    ap.add_argument("--all", action="store_true", help="todos los Parquet del staging")
    a = ap.parse_args()

    load_env()
    project = require("GCP_PROJECT_ID")
    bucket_name = require("GCS_BUCKET")
    dataset = require("BQ_DATASET")
    resolve_credentials()

    storage_client = storage.Client(project=project)
    bucket = storage_client.bucket(bucket_name)
    client = bigquery.Client(project=project)

    ids = a.dump_ids or discover_dumps(storage_client, bucket)
    if not ids:
        sys.exit("ERROR: no hay Parquet en el staging de GCS")

    print(f"Proyecto : {project}")
    print(f"Bucket   : gs://{bucket_name}")
    print(f"Dataset  : {dataset}")
    print(f"Dumps    : {', '.join(ids)}")
    print()

    target_id, staging_id = ensure_tables(client, project, dataset)
    print()

    failed = 0
    for dump_id in ids:
        uri = f"gs://{bucket_name}/{PARQUET_PREFIX}/{dump_id}.parquet"
        print(f"[{dump_id}]")
        print(f"  origen: {uri}")

        try:
            blob = bucket.blob(f"{PARQUET_PREFIX}/{dump_id}.parquet")
            blob.reload()
            print(f"  tamano: {blob.size / 1e6:.1f} MB")
        except NotFound:
            print("  ERROR: no existe el Parquet en GCS")
            failed += 1
            continue

        started = time.time()
        try:
            staged = load_parquet(client, uri, staging_id)
            print(f"  cargadas en staging : {staged:,}  ({int(time.time() - started)}s)")

            started = time.time()
            inserted = merge_by_year(client, target_id, staging_id)
            print(f"  insertadas en destino: {inserted:,}  ({int(time.time() - started)}s)")

            total = client.get_table(target_id).num_rows
            print(f"  total en {TARGET}: {total:,}")
        except Exception as exc:
            print(f"  ERROR: {type(exc).__name__}: {exc}")
            failed += 1

        print()

    print(f"Resumen: {len(ids) - failed} dumps procesados, {failed} errores")
    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()