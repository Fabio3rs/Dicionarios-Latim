"""Valida o pacote de citações antes de habilitá-lo no volume do Faria 1962."""
import hashlib
import json
from pathlib import Path
import sys
import tarfile


def require(ok, detail):
    if not ok:
        raise ValueError(detail)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def install(assets, data, tag, expected, dictionary_hash):
    raw = (assets / "faria-v3-citations-manifest.json").read_bytes()
    require(sha(raw) == expected, "Manifesto de citações")
    manifest = json.loads(raw)
    require(manifest["release_tag"] == tag, "Tag de citações")
    root = data / "faria-v3"
    inputs = manifest["inputs"]
    require(dictionary_hash == inputs["dictionary_manifest_sha256"],
            "Versão incompatível do Faria")
    archive = assets / "faria-v3-citations-web.tar.gz"
    require(sha(archive.read_bytes()) == manifest["artifacts"][archive.name]["sha256"], archive)
    blocks = sorted((root / "meta").glob("faria-v3-block-*.json"))
    prefix = "data/faria-v3/"
    index = prefix + "citations.json"
    paths = {index} | {prefix + "citations/" + b.name for b in blocks}
    with tarfile.open(archive, "r:gz") as tar:
        members = tar.getmembers()
        require(len(members) == len(paths) and all(m.isfile() for m in members)
                and {m.name for m in members} == paths, "Arquivos inesperados")
        files = {m.name: tar.extractfile(m).read() for m in members}
    require(sha(files[index]) == inputs["citation_index_sha256"], index)
    spec = json.loads(files[index])
    require(spec["shards"] == [b.name for b in blocks] and len(blocks) == inputs["citation_shards"],
            "Blocos incompatíveis")
    require(spec["provenance"]["citations_database_sha256"] ==
            manifest["artifacts"]["faria-v3-citations.sqlite"]["sha256"], "Banco de citações")
    seen = set()
    for block in blocks:
        items = {e["id"] for e in json.loads(block.read_bytes())}
        obj = json.loads(files[prefix + "citations/" + block.name])
        require(obj["block"] == block.name and set(obj["entries"]) <= items, block)
        for records in obj["entries"].values():
            for r in records:
                text = r["passage"]["text"]
                require(r["status"] == "exact" and r["attestations"] and text.strip()
                        and sha(text.encode()) == r["passage"]["text_sha256"]
                        and r["claim_key"] not in seen, r["claim_key"])
                seen.add(r["claim_key"])
    require(len(seen) == manifest["metrics"]["published_citations"], "Total de citações")
    catalog = data / "volumes.json"
    volumes = json.loads(catalog.read_bytes())
    volume, = [v for v in volumes if v["volume_id"] == "faria-v3"]
    require(volume["release"] == inputs["dictionary_tag"], "Tag do dicionário")
    require(not (root / "citations.json").exists(), "Índice já instalado")
    (root / "citations").mkdir()
    for name, payload in files.items():
        (root / name.removeprefix(prefix)).write_bytes(payload)
    volume.update(citations=True, citations_release=tag)
    catalog.write_text(json.dumps(volumes, ensure_ascii=False, separators=(",", ":")))
    print(f"Faria v3 · {len(seen)} citações em {len(blocks)} blocos")


if __name__ == "__main__":
    install(Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3], sys.argv[4], sys.argv[5])
