"""Mide el solape de listens entre dos dumps incrementales de ListenBrainz.

Uso:
    .venv\\Scripts\\python.exe ingest\\overlap.py data\\raw\\2824.tar.zst data\\raw\\2826.tar.zst

Para una prueba rapida (segundos):
    .venv\\Scripts\\python.exe ingest\\overlap.py data\\raw\\2824.tar.zst data\\raw\\2826.tar.zst --max-rows 300000 --out "$env:TEMP\\solape_smoke.md"

La clave comparada es la misma que usara el MERGE:
    (user_name, timestamp, recording_msid)

Cada clave se reduce a un uint64 con blake2b (determinista, no el hash()
de Python que cambia en cada proceso). Con ~24 M de claves por dump, la
probabilidad de colision es del orden de 1e-19: despreciable.

Lee los .tar.zst en streaming, sin descomprimir a disco.
"""
import argparse
import datetime as dt
import hashlib
import json
import sys
import tarfile
from array import array

import numpy as np
import zstandard as zstd


def progress(msg):
    print(msg, file=sys.stderr, flush=True)


def key_hash(user, ts, msid):
    raw = f"{user}|{ts}|{msid}".encode("utf-8", "replace")
    return int.from_bytes(hashlib.blake2b(raw, digest_size=8).digest(), "little")


def start_epoch(meta):
    s = meta.get("START_TIMESTAMP")
    if not s:
        return None
    return dt.datetime.fromisoformat(s).timestamp()


def load_dump(path, max_rows=0):
    """Devuelve (hashes uint64, timestamps uint32, meta, filas_leidas)."""
    hashes = array("Q")
    stamps = array("I")
    meta = {}
    n = 0
    stop = False

    with open(path, "rb") as fh, zstd.ZstdDecompressor().stream_reader(fh) as rd:
        with tarfile.open(fileobj=rd, mode="r|") as tar:
            for m in tar:
                if not m.isfile():
                    continue

                f = tar.extractfile(m)
                if f is None:
                    continue

                if not m.name.endswith(".listens"):
                    meta[m.name.rsplit("/", 1)[-1]] = (
                        f.read().decode("utf-8", "replace").strip()
                    )
                    continue

                for raw in f:
                    raw = raw.strip()
                    if not raw:
                        continue

                    r = json.loads(raw)
                    ts = r.get("timestamp")
                    hashes.append(
                        key_hash(
                            r.get("user_name") or "",
                            ts,
                            r.get("recording_msid") or "",
                        )
                    )
                    stamps.append(int(ts) if ts else 0)
                    n += 1

                    if n % 2_000_000 == 0:
                        progress(f"  {path}: {n:,} filas")
                    if max_rows and n >= max_rows:
                        stop = True
                        break

                if stop:
                    break

    progress(f"  {path}: {n:,} filas (fin)")
    return (
        np.frombuffer(hashes, dtype=np.uint64).copy(),
        np.frombuffer(stamps, dtype=np.uint32).copy(),
        meta,
        n,
    )


def mask_in(values, sorted_ref):
    """Boolean mask: que valores de `values` estan en el array ordenado `sorted_ref`."""
    if sorted_ref.size == 0:
        return np.zeros(values.size, dtype=bool)
    idx = np.clip(np.searchsorted(sorted_ref, values), 0, sorted_ref.size - 1)
    return sorted_ref[idx] == values


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("path_a", help="dump de referencia (p.ej. 2824)")
    ap.add_argument("path_b", help="dump nuevo (p.ej. 2826)")
    ap.add_argument("--out", default="docs/solape.md")
    ap.add_argument("--max-rows", type=int, default=0,
                    help="corta cada dump tras N filas (0 = todas)")
    a = ap.parse_args()

    progress(f"Leyendo A: {a.path_a}")
    a_hash, a_ts, a_meta, a_rows = load_dump(a.path_a, a.max_rows)
    progress(f"Leyendo B: {a.path_b}")
    b_hash, b_ts, b_meta, b_rows = load_dump(a.path_b, a.max_rows)

    for label, meta in (("A", a_meta), ("B", b_meta)):
        seq = meta.get("SCHEMA_SEQUENCE")
        if seq not in (None, "1"):
            progress(f"AVISO: SCHEMA_SEQUENCE de {label} = {seq!r} (se esperaba '1')")

    a_unique = np.unique(a_hash)
    b_unique = np.unique(b_hash)
    inter = np.intersect1d(a_unique, b_unique, assume_unique=True)

    a_start = start_epoch(a_meta)
    b_start = start_epoch(b_meta)

    a_in = mask_in(a_hash, inter)
    b_in = mask_in(b_hash, inter)

    a_inter_rows = int(a_in.sum())
    b_inter_rows = int(b_in.sum())

    a_pre = int((a_in & (a_ts.astype(np.float64) < a_start)).sum()) if a_start else 0
    b_pre = int((b_in & (b_ts.astype(np.float64) < b_start)).sum()) if b_start else 0

    union = a_unique.size + b_unique.size - inter.size
    naive_rows = a_rows + b_rows
    dup_rows = naive_rows - union

    def pct(num, den):
        return f"{100 * num / den:.2f}%" if den else "n/a"

    partial = f"MUESTRA PARCIAL (--max-rows {a.max_rows:,})" if a.max_rows else "dumps completos"

    lines = [
        "# Solape entre dumps incrementales",
        "",
        f"- A: `{a.path_a}`",
        f"- B: `{a.path_b}`",
        f"- Modo: {partial}",
        f"- Ventana A: {a_meta.get('START_TIMESTAMP', 'n/a')} -> {a_meta.get('END_TIMESTAMP', 'n/a')}",
        f"- Ventana B: {b_meta.get('START_TIMESTAMP', 'n/a')} -> {b_meta.get('END_TIMESTAMP', 'n/a')}",
        "",
        "## Volumen",
        "",
        "| | A | B |",
        "|---|---|---|",
        f"| Filas leidas | {a_rows:,} | {b_rows:,} |",
        f"| Claves unicas | {a_unique.size:,} | {b_unique.size:,} |",
        "",
        "## Solape",
        "",
        f"- Claves en ambos dumps: **{inter.size:,}**",
        f"- Porcentaje de A que ya esta en B: **{pct(inter.size, a_unique.size)}**",
        f"- Porcentaje de B que ya estaba en A: **{pct(inter.size, b_unique.size)}**",
        "",
        "## Naturaleza del solape",
        "",
        "| | filas en el solape | de ellas, backfill (timestamp < START) |",
        "|---|---|---|",
        f"| A | {a_inter_rows:,} | {a_pre:,} ({pct(a_pre, a_inter_rows)}) |",
        f"| B | {b_inter_rows:,} | {b_pre:,} ({pct(b_pre, b_inter_rows)}) |",
        "",
        "## Consecuencia para la carga",
        "",
        f"- Union real de ambos dumps: **{union:,}** claves",
        f"- Un `INSERT` ingenuo (A + B sin deduplicar) escribiria **{naive_rows:,}** filas",
        f"- Filas duplicadas que crearia ese `INSERT`: **{dup_rows:,}** ({pct(dup_rows, naive_rows)})",
        "",
    ]

    if dup_rows > 0:
        lines += [
            f"Conclusion: un `INSERT` ingenuo duplicaria {dup_rows:,} filas. La carga",
            "entre dumps debe ser un `MERGE` sobre",
            "`(user_name, timestamp, recording_msid)`, no un `INSERT`.",
        ]
    else:
        lines += [
            "Conclusion: no se ha observado solape entre estas dos entradas.",
            "Si el modo es parcial, esto no dice nada del dump completo: la muestra",
            "solo cubre las primeras filas de cada fichero.",
        ]

    if a.max_rows:
        lines += [
            "",
            f"> Aviso: muestra parcial de {a.max_rows:,} filas por dump. Los porcentajes",
            "> no son extrapolables al dump completo.",
        ]

    out = "\n".join(lines) + "\n"
    with open(a.out, "w", encoding="utf-8") as fh:
        fh.write(out)
    print(out)


if __name__ == "__main__":
    main()
