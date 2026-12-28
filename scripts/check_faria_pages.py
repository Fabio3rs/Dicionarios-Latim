"""Barreiras de integridade antes do upload do Pages."""
from bisect import bisect_right
import json
from pathlib import Path
import sys


def read(path):
    return json.loads(path.read_bytes())


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def verify(dist):
    files = [p for p in dist.rglob("*") if p.is_file()]
    size = sum(f.stat().st_size for f in files)
    require(size < 1_000_000_000, "Tamanho do Pages")
    for p in files:
        require(not any(s in p.suffixes for s in (".sqlite", ".sqlite3", ".db", ".pdf", ".ndjson", ".sql", ".jsonl")), p)
    catalog = read(dist/"data/volumes.json")
    require([v["volume_id"] for v in catalog] == ["faria", "faria-v3"], "Catálogo inesperado")
    n = 0
    for v in catalog:
        root = dist/v["blocks_prefix"]
        meta = read(dist/v["meta_url"])
        if v["volume_id"] == "faria":
            legacy = read(root/"lookup/faria-id-to-block.json")
        else:
            ranges = meta["ranges"]
            bounds = [ranges["prefix"] + i if i.startswith("p") else i for i in ranges["starts"]]
            require(bounds == sorted(set(bounds)), "Faixas fora de ordem")
        seen = set()
        links = set()
        for i, b in enumerate(meta["blocks"]):
            rows = read(root/b["file"])
            require(len(rows) == b["count"], "Tamanho de bloco")
            for pos, item in enumerate(rows):
                key = item["id"]
                require(key not in seen, key)
                seen.add(key)
                if v["volume_id"] == "faria":
                    require(legacy[key] == dict(block_file=b["file"], idx_in_block=pos), key)
                else:
                    j = bisect_right(bounds, key)-1
                    block = ranges["exceptions"].get(key, ranges["indices"][j] if j >= 0 else None)
                    require(block == i and item["definicao"].strip(), key)
                    links.update(target for target, label in item["remissoes"] if target)
        require(links <= seen, "Link sem destino")
        if v["volume_id"] == "faria-v3":
            require(len(seen) == read(root/"proveniencia.json")["counts"]["verbete"], "Total v3")
        else:
            require(len(seen) == len(legacy), "Total v2")
        n += len(seen)
    actual = read(dist/"pagefind/pagefind-entry.json")["languages"]["pt"]["page_count"]
    require(actual == n, "Divergência no Pagefind")
    print(json.dumps(dict(pagefind=n, bytes=size, files=len(files))))


if __name__ == "__main__":
    verify(Path(sys.argv[1]))
