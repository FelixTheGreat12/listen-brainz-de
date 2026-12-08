"""Explora un dump incremental de ListenBrainz y escribe docs/exploracion.md.

Uso:
    .venv\\Scripts\\python.exe ingest\\explore_dump.py data\\raw\\incremental.tar.zst

Lee el .tar.zst en streaming (no descomprime a disco) y solo procesa los
miembros *.listens. Los demas miembros del tar (SCHEMA_SEQUENCE,
START_TIMESTAMP, END_TIMESTAMP, COPYING) se leen como metadatos.
"""
import argparse
import datetime as dt
import json
import tarfile
from collections import Counter

import zstandard as zstd


def fmt_ts(x):
    return dt.datetime.fromtimestamp(x, dt.UTC).strftime("%Y-%m-%d %H:%M")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("path")
    ap.add_argument("--out", default="docs/exploracion.md")
    ap.add_argument("--dedupe-limit", type=int, default=3_000_000,
                    help="filas sobre las que calcular duplicados (0 = desactivar)")
    ap.add_argument("--max-rows", type=int, default=0,
                    help="corta tras N filas (0 = todas)")
    a = ap.parse_args()

    n = 0
    late = 0
    dups = 0
    bytes_read = 0
    capped = False
    seen = set()
    keys = Counter()
    tm_keys = Counter()
    nulls = Counter()
    artists = Counter()
    users = Counter()
    months = Counter()
    members = []
    meta = {}
    t_min = t_max = None
    stop = False

    with open(a.path, "rb") as fh, zstd.ZstdDecompressor().stream_reader(fh) as rd:
        with tarfile.open(fileobj=rd, mode="r|") as tar:
            for m in tar:
                if not m.isfile():
                    continue

                members.append((m.name, m.size))
                f = tar.extractfile(m)
                if f is None:
                    continue

                if not m.name.endswith(".listens"):
                    meta[m.name.rsplit("/", 1)[-1]] = (
                        f.read().decode("utf-8", "replace").strip()
                    )
                    continue

                start_epoch = None
                if meta.get("START_TIMESTAMP"):
                    start_epoch = dt.datetime.fromisoformat(
                        meta["START_TIMESTAMP"]
                    ).timestamp()

                for raw in f:
                    line = raw.strip()
                    if not line:
                        continue

                    r = json.loads(line)
                    n += 1
                    bytes_read += len(raw) + 1
                    keys.update(r.keys())

                    md = r.get("track_metadata") or {}
                    ai = md.get("additional_info") or {}
                    tm_keys.update(md.keys())

                    for name, val in (
                        ("user_name", r.get("user_name")),
                        ("artist_name", md.get("artist_name")),
                        ("release_name", md.get("release_name")),
                        ("duration_ms", ai.get("duration_ms")),
                        ("recording_mbid", ai.get("recording_mbid")),
                    ):
                        if val in (None, ""):
                            nulls[name] += 1

                    if md.get("artist_name"):
                        artists[md["artist_name"]] += 1
                    if r.get("user_name"):
                        users[r["user_name"]] += 1

                    ts = r.get("timestamp")
                    if ts is not None:
                        t_min = ts if t_min is None else min(t_min, ts)
                        t_max = ts if t_max is None else max(t_max, ts)
                        months[fmt_ts(ts)[:7]] += 1
                        if start_epoch is not None and ts < start_epoch:
                            late += 1

                    if a.dedupe_limit and not capped:
                        h = hash((r.get("user_name"), ts, r.get("recording_msid")))
                        if h in seen:
                            dups += 1
                        else:
                            seen.add(h)
                        if n >= a.dedupe_limit:
                            capped = True
                            seen.clear()

                    if a.max_rows and n >= a.max_rows:
                        stop = True
                        break

                if stop:
                    break

    raw_bytes = sum(s for _, s in members)
    listens = [(k, s) for k, s in members if k.endswith(".listens")]

    def pct(c):
        return f"{100 * c / n:.2f}%" if n else "n/a"

    out = [
        "# Exploracion del dump incremental",
        "",
        f"- Fichero: `{a.path}`",
        f"- Ventana del dump (START): {meta.get('START_TIMESTAMP', 'n/a')}",
        f"- Ventana del dump (END): {meta.get('END_TIMESTAMP', 'n/a')}",
        f"- Miembros `.listens`: {', '.join(f'{k} ({v/1e9:.2f} GB)' for k, v in listens) or 'ninguno'}",
        "",
        "## Volumen",
        "",
        f"- Filas: **{n:,}**",
        f"- Bytes descomprimidos del tar: {raw_bytes/1e9:.2f} GB",
        f"- Bytes medios por fila: {bytes_read/n:,.0f}" if n else "- Bytes medios por fila: n/a",
        "",
        "## Tiempo",
        "",
        f"- `timestamp` min: {fmt_ts(t_min)} (UTC)" if t_min else "- `timestamp` min: sin datos",
        f"- `timestamp` max: {fmt_ts(t_max)} (UTC)" if t_max else "- `timestamp` max: sin datos",
        f"- Filas anteriores al START del dump (backfill / llegada tardia): "
        f"**{late:,}** ({pct(late)})",
        "",
        "## Calidad",
        "",
        f"- Usuarios distintos: {len(users):,}",
        f"- Nulos: user_name {pct(nulls['user_name'])}, artist_name {pct(nulls['artist_name'])}, "
        f"release_name {pct(nulls['release_name'])}, duration_ms {pct(nulls['duration_ms'])}, "
        f"recording_mbid {pct(nulls['recording_mbid'])}",
        f"- Duplicados `(user_name, timestamp, recording_msid)`: {dups:,} "
        f"({'sobre primeras ' + format(a.dedupe_limit, ',') + ' filas' if capped else 'sobre todo el dump'})",
        "",
        "## Top 10 artistas",
        "",
        "| artista | listens |",
        "|---|---|",
        *[f"| {k} | {v:,} |" for k, v in artists.most_common(10)],
        "",
        "## Claves presentes (nivel raiz)",
        "",
        *[f"- `{k}`: {v:,} ({100*v/n:.1f}%)" for k, v in keys.most_common()],
        "",
        "## Claves presentes (`track_metadata`)",
        "",
        *[f"- `{k}`: {v:,} ({100*v/n:.1f}%)" for k, v in tm_keys.most_common()],
        "",
        "## Distribucion por mes de escucha",
        "",
        *[f"- {k}: {v:,}" for k, v in sorted(months.items())],
    ]

    with open(a.out, "w", encoding="utf-8") as fh_out:
        fh_out.write("\n".join(out) + "\n")
    print("\n".join(out))


if __name__ == "__main__":
    main()
