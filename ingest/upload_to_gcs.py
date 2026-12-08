"""Sube los dumps .tar.zst locales al bucket de GCS (zona de aterrizaje).

Uso:
    .venv\\Scripts\\python.exe ingest\\upload_to_gcs.py
    .venv\\Scripts\\python.exe ingest\\upload_to_gcs.py --dry-run
    .venv\\Scripts\\python.exe ingest\\upload_to_gcs.py data\\raw\\2826.tar.zst --force

Es idempotente: si el objeto ya esta en GCS con el mismo tamano y md5, no lo
resube. Los dumps son inmutables, asi que mismo id => mismo contenido.
"""
import argparse
import base64
import hashlib
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from google.api_core.exceptions import NotFound
from google.cloud import storage

ROOT = Path(__file__).resolve().parent.parent
ZSTD_MAGIC = b"\x28\xb5\x2f\xfd"


def load_env():
    """Carga .env de la raiz del repo. Las variables ya definidas en el
    entorno tienen prioridad (util para CI o para probar valores)."""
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
    """Convierte la ruta relativa del .env en absoluta.

    Sin esto, el script solo funciona si lo lanzas desde la raiz del repo:
    la libreria de Google resuelve GOOGLE_APPLICATION_CREDENTIALS respecto
    al directorio actual, no al del script.
    """
    raw = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
    if not raw:
        print("AVISO: sin GOOGLE_APPLICATION_CREDENTIALS, se usaran las credenciales por defecto.")
        return

    path = Path(raw)
    if not path.is_absolute():
        path = (ROOT / path).resolve()
    if not path.is_file():
        sys.exit(f"ERROR: no existe el JSON de credenciales en {path}")
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = str(path)


def md5_base64(path):
    h = hashlib.md5()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(8 * 1024 * 1024), b""):
            h.update(chunk)
    return base64.b64encode(h.digest()).decode("ascii")


def check_zstd(path):
    with path.open("rb") as fh:
        magic = fh.read(4)
    if magic != ZSTD_MAGIC:
        raise ValueError(f"no es un fichero zstd (magic {magic.hex()})")


def upload(blob, path):
    """Sube en un hilo y va imprimiendo latidos, para que no parezca colgado."""
    start = time.time()
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(
            blob.upload_from_filename,
            str(path),
            content_type="application/zstd",
            checksum="md5",
            timeout=600,
        )
        while not future.done():
            time.sleep(10)
            print(f"    ... {int(time.time() - start)}s", flush=True)
        future.result()
    return time.time() - start


def main():
    ap = argparse.ArgumentParser(description="Sube dumps .tar.zst a GCS.")
    ap.add_argument("paths", nargs="*", help="ficheros (por defecto data/raw/*.tar.zst)")
    ap.add_argument("--dry-run", action="store_true", help="ensena que haria sin subir")
    ap.add_argument("--force", action="store_true", help="resube aunque ya exista")
    ap.add_argument("--prefix", default="raw/listenbrainz/incremental",
                    help="prefijo dentro del bucket")
    a = ap.parse_args()

    load_env()
    project = require("GCP_PROJECT_ID")
    bucket_name = require("GCS_BUCKET")
    resolve_credentials()

    if a.paths:
        files = [Path(p) for p in a.paths]
    else:
        files = sorted((ROOT / "data" / "raw").glob("*.tar.zst"))

    if not files:
        sys.exit("ERROR: no hay ficheros .tar.zst en data/raw")

    print(f"Proyecto : {project}")
    print(f"Bucket   : gs://{bucket_name}")
    print(f"Ficheros : {len(files)}")
    if a.dry_run:
        print("Modo     : DRY-RUN (no se sube nada)")
    print()

    client = storage.Client(project=project)
    bucket = client.bucket(bucket_name)

    uploaded = skipped = failed = 0
    started = time.time()

    for path in files:
        dump_id = path.name.replace(".tar.zst", "")

        if not path.is_file():
            print(f"[{dump_id}] ERROR: no existe {path}")
            failed += 1
            continue

        size = path.stat().st_size
        try:
            check_zstd(path)
        except ValueError as exc:
            print(f"[{dump_id}] ERROR: {exc}")
            failed += 1
            continue

        dest = f"{a.prefix}/{dump_id}/{path.name}"
        print(f"[{dump_id}] {path.name}  ({size / 1e6:.1f} MB)")
        print(f"  destino: gs://{bucket_name}/{dest}")

        blob = bucket.blob(dest)
        blob.metadata = {"dump_id": dump_id, "origen": "listenbrainz-public-dump"}

        try:
            blob.reload()
            exists = True
        except NotFound:
            exists = False

        if exists and not a.force:
            same_size = blob.size == size
            local_md5 = md5_base64(path)
            same_md5 = (blob.md5_hash == local_md5) if blob.md5_hash else None

            if same_size and same_md5 is not False:
                motivo = "tamano y md5" if same_md5 else "tamano"
                print(f"  ya existe y coincide ({motivo}) -> se omite")
                skipped += 1
                continue

            print(f"  existe pero no coincide (remoto {blob.size} B, local {size} B) -> se resube")

        if a.dry_run:
            print("  [dry-run] se subiria")
            continue

        try:
            elapsed = upload(blob, path)
        except NotFound:
            print("  ERROR 404: el bucket no existe o el SA no tiene acceso. Revisa GCS_BUCKET.")
            failed += 1
            continue
        except Exception as exc:
            print(f"  ERROR: {type(exc).__name__}: {exc}")
            failed += 1
            continue

        print(f"  subido en {elapsed:.0f}s")
        uploaded += 1

    print()
    print("Resumen")
    print(f"  subidos  : {uploaded}")
    print(f"  omitidos : {skipped}")
    print(f"  errores  : {failed}")
    print(f"  total    : {int(time.time() - started)}s")

    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()