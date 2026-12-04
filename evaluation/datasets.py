"""Loads retrieval datasets in BEIR format (corpus.jsonl, queries.jsonl, qrels) and downloads public BEIR sets."""
import csv
import io
import json
import logging
import urllib.request
import zipfile
from pathlib import Path
from typing import Dict, Optional

from pydantic import BaseModel

logger = logging.getLogger("EvalDatasets")

REPO_ROOT = Path(__file__).resolve().parent.parent
BUILTIN_DIR = Path(__file__).resolve().parent / "data"
DOWNLOAD_DIR = REPO_ROOT / "data" / "beir"  # gitignored
BEIR_URL = "https://public.ukp.informatik.tu-darmstadt.de/thakur/BEIR/datasets/{name}.zip"
BEIR_DATASETS = {"scifact", "nfcorpus", "fiqa", "arguana", "scidocs"}


class Dataset(BaseModel):
    """A retrieval benchmark: documents, questions, and which documents answer each question."""
    name: str
    corpus: Dict[str, str]  # doc_id -> text (title + body)
    queries: Dict[str, str]  # query_id -> text
    qrels: Dict[str, Dict[str, int]]  # query_id -> {doc_id: relevance}
    query_kinds: Dict[str, str] = {}  # query_id -> label (e.g. keyword / paraphrase), if the dataset has one


def _read_jsonl(path: Path):
    with path.open(encoding="utf-8") as f:
        for line in f:
            if line.strip():
                yield json.loads(line)


def _read_qrels(path: Path) -> Dict[str, Dict[str, int]]:
    qrels: Dict[str, Dict[str, int]] = {}
    with path.open(encoding="utf-8") as f:
        for row in csv.DictReader(f, delimiter="\t"):
            qrels.setdefault(row["query-id"], {})[row["corpus-id"]] = int(row["score"])
    return qrels


def load_beir_dir(path: Path, name: Optional[str] = None, split: str = "test") -> Dataset:
    """Reads a BEIR folder. Qrels come from `qrels/{split}.tsv`, or `qrels.tsv` for the built-in sets."""
    qrels_path = path / "qrels" / f"{split}.tsv"
    if not qrels_path.exists():
        qrels_path = path / "qrels.tsv"
    qrels = _read_qrels(qrels_path)

    corpus = {}
    for doc in _read_jsonl(path / "corpus.jsonl"):
        title, text = doc.get("title", "").strip(), doc.get("text", "").strip()
        corpus[str(doc["_id"])] = f"{title}\n{text}" if title else text

    queries, kinds = {}, {}
    for q in _read_jsonl(path / "queries.jsonl"):
        qid = str(q["_id"])
        if qid in qrels:  # BEIR ships queries for every split; keep only the judged ones
            queries[qid] = q["text"]
            if "kind" in q:
                kinds[qid] = q["kind"]
    return Dataset(name=name or path.name, corpus=corpus, queries=queries, qrels=qrels, query_kinds=kinds)


def download_beir(name: str, dest: Path = DOWNLOAD_DIR) -> Path:
    """Downloads and unzips a public BEIR dataset into `data/beir/{name}` (skipped if already there)."""
    target = dest / name
    if (target / "corpus.jsonl").exists():
        return target
    dest.mkdir(parents=True, exist_ok=True)
    url = BEIR_URL.format(name=name)
    logger.info("Downloading %s ...", url)
    with urllib.request.urlopen(url, timeout=120) as resp:
        data = resp.read()
    with zipfile.ZipFile(io.BytesIO(data)) as zf:
        for member in zf.namelist():
            # Refuse paths that would escape the destination folder
            resolved = (dest / member).resolve()
            if not str(resolved).startswith(str(dest.resolve())):
                raise ValueError(f"Unsafe path in archive: {member}")
        zf.extractall(dest)
    return target


def load_dataset(name: str, split: str = "test") -> Dataset:
    """`mini` (built in), a BEIR name such as `scifact` (downloaded on first use), or a path to a BEIR folder."""
    builtin = BUILTIN_DIR / name
    if builtin.is_dir():
        return load_beir_dir(builtin, name=name, split=split)
    if name in BEIR_DATASETS:
        return load_beir_dir(download_beir(name), name=name, split=split)
    path = Path(name)
    if path.is_dir():
        return load_beir_dir(path, split=split)
    raise ValueError(f"Unknown dataset {name!r}: use 'mini', one of {sorted(BEIR_DATASETS)}, or a BEIR folder path")
