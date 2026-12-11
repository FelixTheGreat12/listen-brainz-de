"""Descarga los dumps incrementales de ListenBrainz y verifica su sha256.

Uso:
    python ingest/download_dumps.py                 # los MAX_DUMPS mas recientes
    python ingest/download_dumps.py --ids 2820,2824,2826
    python ingest/download_dumps.py --list
    python ingest/download_dumps.py --ids 2826 --force

Los ficheros se guardan como data/raw/<id>.tar.zst, que es el nombre que
esperan upload_to_gcs.py y dump_to_parquet.py.

Idempotente: si el fichero local ya existe con el mismo tamano que el remoto,
se omite. Con --force se vuelve a descargar.

El indice del origen es un listado Apache, asi que se resuelve por HTTP:
primero la carpeta (lleva fecha y hora en el nombre) y despues el .tar.zst
que hay dentro. No se puede construir la URL concatenando el id.
"""
import argparse
import hashlib
import os
import re
import sys
import time
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parent.parent
BASE = "https://data.metabrainz.org/pub/musicbrainz/listenbrainz/incremental"
OUT = ROOT / "data" / "raw"

FOLDER_RE = re.compile(
    r'href="(listenbrainz-dump-(\d+)-(\d{8})-(\d{6})-incremental)/"'
)
FILE_RE = re.compile(r'href="([^"]+\.tar\.zst)"')

CHUNK = 8 * 1024 * 1024
TIMEOUT = (15, 120)


def load_env():
    path = ROOT / ".env"
    if not path.is_file():
        return
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


def get(url, **kwargs):
    """GET con reintentos: el origen corta conexiones de vez en cuando."""
    last = None
    for attempt in range(3):
        try:
            response = requests.get(url, timeout=TIMEOUT, **kwargs)
            if response.status_code == 200:
                return response
            last = f"HTTP {response.status_code}"
        except requests.RequestException as exc:
            last = f"{type(exc).__name__}: {exc}"
        time.sleep(2 * (attempt + 1))
    raise RuntimeError(f"no se pudo descargar {url} ({last})")


def discover():
    """Devuelve {id: carpeta} quedandose con la version mas reciente."""
    html = get(BASE + "/").text
    found = {}
    for folder, dump_id, date, clock in FOLDER_RE.findall(html):
        stamp = f"{date}{clock}"
        current = found.get(dump_id)
        if current is None or stamp > current[0]:
            found[dump_id] = (stamp, folder)
    return {dump_id: value[1] for dump_id, value in found.items()}


def resolve_file(folder):
    """Nombre real del .tar.zst dentro de la carpeta (no el -spark-)."""
    html = get(f"{BASE}/{folder}/").text
    for name in FILE_RE.findall(html):
        if "-spark-" in name:
            continue
        return name
    raise RuntimeError(f"no hay .tar.zst en {folder}")


def remote_size(url):
    response = requests.head(url, timeout=TIMEOUT, allow_redirects=True)
    response.raise_for_status()
    return int(response.headers.get("Content-Length", 0))


def expected_sha(url):
    text = get(url).text.strip()
    if not text:
        raise RuntimeError(f"sha256 vacio en {url}")
    return text.split()[0].lower()


def download(url, dest, size, sha_url):
    expected = expected_sha(sha_url)
    digest = hashlib.sha256()
    tmp = dest.with_suffix(dest.suffix + ".part")

    print(f"  descargando {size / 1e9:.2f} GB  ->  {dest}")
    started = time.time()
    done = 0
    with get(url, stream=True) as response, tmp.open("wb") as fh:
        for chunk in response.iter_content(chunk_size=CHUNK):
            if not chunk:
                continue
            fh.write(chunk)
            digest.update(chunk)
            done += len(chunk)
            if done % (512 * 1024 * 1024) < CHUNK:
                print(f"    {done / 1e9:.2f} GB ({int(time.time() - started)}s)", flush=True)

    actual = digest.hexdigest()
    if actual != expected:
        tmp.unlink(missing_ok=True)
        raise RuntimeError(f"sha256 no coincide\n  esperado {expected}\n  obtenido {actual}")

    tmp.replace(dest)
    dest.with_suffix(dest.suffix + ".sha256").write_text(actual + "\n", encoding="utf-8")
    print(f"  sha256 OK ({actual[:16]}...) en {int(time.time() - started)}s")


def main():
    ap = argparse.ArgumentParser(description="Descarga dumps incrementales de ListenBrainz.")
    ap.add_argument("--ids", help="ids separados por comas (p.ej. 2820,2824,2826)")
    ap.add_argument("--list", action="store_true", help="solo muestra lo disponible")
    ap.add_argument("--force", action="store_true", help="redescarga aunque exista")
    a = ap.parse_args()

    load_env()

    print(f"Indice  : {BASE}/")
    folders = discover()
    if not folders:
        sys.exit("ERROR: no se encontro ningun dump en el indice")

    if a.list:
        latest = sorted(folders, key=int)[-10:]
        print(f"Dumps   : {len(folders)} disponibles (ultimos 10)\n")
        for dump_id in latest:
            name = resolve_file(folders[dump_id])
            url = f"{BASE}/{folders[dump_id]}/{name}"
            size = remote_size(url)
            local = OUT / f"{dump_id}.tar.zst"
            mark = "local" if local.is_file() else "     "
            print(f"  {dump_id:>6}  {size / 1e9:6.2f} GB  {mark}  {folders[dump_id]}")
        return

    if a.ids:
        ids = [part.strip() for part in a.ids.split(",") if part.strip()]
    else:
        max_dumps = int(os.environ.get("MAX_DUMPS", "3"))
        ids = sorted(folders, key=int)[-max_dumps:]

    missing = [dump_id for dump_id in ids if dump_id not in folders]
    if missing:
        # Un dump antiguo puede haber desaparecido del indice pero seguir en
        # local (o ya estar en GCS). Si el fichero existe, no es un error.
        sin_fichero = [
            dump_id for dump_id in missing
            if not (OUT / f"{dump_id}.tar.zst").is_file()
        ]
        if sin_fichero:
            sys.exit(f"ERROR: no existen en el indice: {', '.join(sin_fichero)}")
        print(f"AVISO: fuera del indice, se usa la copia local: {', '.join(missing)}")
        ids = [dump_id for dump_id in ids if dump_id in folders]

    OUT.mkdir(parents=True, exist_ok=True)
    print(f"Dumps   : {', '.join(ids)}")
    print(f"Destino : {OUT}\n")

    skipped = downloaded = 0
    for dump_id in ids:
        folder = folders[dump_id]
        name = resolve_file(folder)
        url = f"{BASE}/{folder}/{name}"
        size = remote_size(url)
        dest = OUT / f"{dump_id}.tar.zst"

        print(f"[{dump_id}] {name}")

        if dest.is_file() and not a.force:
            local_size = dest.stat().st_size
            if local_size == size:
                print(f"  ya existe y coincide ({local_size / 1e9:.2f} GB) -> se omite")
                skipped += 1
                continue
            print(f"  existe pero no coincide (local {local_size} B, remoto {size} B) -> se redescarga")

        try:
            download(url, dest, size, url + ".sha256")
            downloaded += 1
        except Exception as exc:
            print(f"  ERROR: {type(exc).__name__}: {exc}")
            sys.exit(1)
        print()

    print(f"Resumen: {downloaded} descargados, {skipped} omitidos")


if __name__ == "__main__":
    main()