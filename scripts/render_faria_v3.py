"""Renderiza uma Release fixada no CI. Requer pasta de volume nova."""
import argparse
from bisect import bisect_right
from collections import defaultdict
import gzip
import hashlib
import json
from pathlib import Path
import shutil
import sqlite3
import tempfile

from render_publication_from_shards import write_dicts

VOL = "faria-v3"
PREFIX = "faria-v3:faria-1962:"


def require(value, label):
    if not value:
        raise ValueError(label)


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def write(path, obj):
    path.write_text(json.dumps(obj, ensure_ascii=False, separators=(",", ":")), encoding="utf8")


def render(db, manifest, folder):
    require(db.execute("pragma integrity_check").fetchone()[0] == "ok", "integrity_check")
    require(not db.execute("pragma foreign_key_check").fetchall(), "foreign_key_check")
    for table in ("verbete", "forma", "acepcao", "nota", "referencia", "alias", "remissao", "rota"):
        require(db.execute(f"select count(*) from {table}").fetchone()[0] == manifest["counts"][table], table)
    forms, aliases, links, notes, refs = (defaultdict(list) for _ in range(5))
    for key, form in db.execute("select verbete,forma from forma order by principal desc,ordem,id"):
        forms[key].append(form)
    for key, form in db.execute("select destino,forma from alias order by id"):
        aliases[key].append(form)
    for key, target, label in db.execute("select verbete,destino,alvo from remissao order by id"):
        links[key].append([target, label])
    for key, target, label, form in db.execute(
        "select origem,destino,componente,forma from rota order by id,ordem"
    ):
        require(target is None or target in forms, "Destino da rota")
        if key in forms:
            links[key].append([target, label])
        elif target and form and form not in aliases[target]:
            aliases[target].append(form)
    for key, text in db.execute("select verbete,texto from nota order by ordem,id"):
        notes[key].append(text)
    for key, ref, quote, translation in db.execute(
        "select verbete,localizador,citacao,traducao from referencia order by ordem,id"
    ):
        refs[key].append([ref, quote, translation])

    articles = []
    for row in db.execute("select * from verbete order by ordem"):
        key = row["id"]
        require(row["lema"] and row["transcricao"] and forms[key], key)
        articles.append(dict(
            id=key, volume_id=VOL, page_num=row["pagina_pdf"],
            lemmas=list(dict.fromkeys([row["lema"], *forms[key]])),
            homografo=row["homografo"], morfologia=row["morfologia"],
            definicao=row["transcricao"] if row["exibir_transcricao"] else row["definicao"],
            raw_text=row["transcricao"], etimologia=row["etimologia"],
            notas="\n".join(notes[key]), variantes_busca=aliases[key],
            remissoes=links[key], referencias=refs[key],
        ))
    count = manifest["block_size"]
    require(count == 250 and len(articles) == manifest["counts"]["verbete"], "tamanho")
    folder.mkdir()
    (folder / "meta").mkdir()
    write_dicts(VOL, folder, [dict(e, lemmas=e["lemmas"]+e["variantes_busca"]) for e in articles])
    blocks, starts, positions, exceptions = [], [], [], {}
    for i in range(0, len(articles), count):
        group = articles[i:i+count]
        first = group[0]["id"]
        if not starts or first > starts[-1]:
            starts.append(first)
            positions.append(len(blocks))
        name = f"meta/{VOL}-block-{len(blocks)+1:05d}.json"
        write(folder / name, group)
        blocks.append(dict(file=name, count=len(group), start_idx=i+1, end_idx=i+len(group)))
    for i, entry in enumerate(articles):
        key = entry["id"]
        j = bisect_right(starts, key)-1
        if j < 0 or positions[j] != i//count:
            exceptions[key] = i//count
    lookup = dict(prefix=PREFIX, starts=[s.removeprefix(PREFIX) for s in starts],
                  indices=positions, exceptions=exceptions)
    pages = [e["page_num"] for e in articles]
    meta = dict(volume_id=VOL, title=manifest["titulo"], page_min=min(pages), page_max=max(pages))
    write(folder / "meta" / (VOL+".json"), dict(meta, blocks=blocks, ranges=lookup))
    write(folder / "proveniencia.json", manifest)
    return dict(meta, meta_url=f"data/{VOL}/meta/{VOL}.json", blocks_prefix=f"data/{VOL}/",
                citations=False, release=manifest["tag"])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--assets", type=Path, required=True)
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--tag", required=True)
    parser.add_argument("--manifest-sha256", required=True)
    args = parser.parse_args()
    manifest_file = args.assets / "faria-v3.manifest.json"
    require(digest(manifest_file) == args.manifest_sha256, "SHA-256 do manifesto")
    m = json.loads(manifest_file.read_bytes())
    require(m["tag"] == args.tag and m["volume"] == VOL and m["format"] == "faria-distribuicao-1", "versão")
    archive = args.assets / "faria-v3.sqlite.gz"
    require(digest(archive) == m["gzip_sha256"], "SHA-256 do arquivo")
    catalog = args.data / "volumes.json"
    volumes = json.loads(catalog.read_bytes())
    require(not (args.data/VOL).exists() and all(v.get("volume_id",v.get("id")) != VOL for v in volumes), "volume existente")
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "db.sqlite"
        with gzip.open(archive,"rb") as inp, path.open("xb") as out:
            shutil.copyfileobj(inp, out)
        require(path.stat().st_size == m["sqlite_bytes"] and digest(path) == m["sqlite_sha256"], "SHA-256 SQLite")
        db = sqlite3.connect(path.as_uri()+"?mode=ro&immutable=1", uri=True)
        db.row_factory = sqlite3.Row
        db.execute("pragma trusted_schema=off")
        db.execute("pragma query_only=on")
        volumes.append(render(db, m, args.data / VOL))
        db.close()
    write(catalog, volumes)


if __name__ == "__main__":
    main()
