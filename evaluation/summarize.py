"""Prints markdown tables from evaluation/results/*.json (retrieval runs and the ANN benchmark).

    python -m evaluation.summarize
"""
import json
from pathlib import Path

RESULTS_DIR = Path(__file__).resolve().parent / "results"
MODE_ORDER = ["vector", "hybrid", "vector-rerank", "hybrid-rerank"]


def retrieval_table(dataset: str) -> str:
    rows = []
    for path in sorted(RESULTS_DIR.glob(f"{dataset}-*.json")):
        r = json.loads(path.read_text())
        rows.append(r)
    rows.sort(key=lambda r: (r.get("index_type", "flat"), r.get("chunking", ""), MODE_ORDER.index(r["mode"])))
    if not rows:
        return ""
    first = rows[0]
    lines = [
        f"**{dataset}**: {first['documents']:,} docs, {first['metrics']['queries']} queries, "
        f"{first['shards']} shards (rf={first['replication_factor']}), {first['candidates']} chunk candidates per query",
        "",
        "| retrieval | chunking | index | Recall@1 | Recall@5 | Recall@10 | MRR@10 | nDCG@10 | p50 latency |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    best = max(r["metrics"]["ndcg@10"] for r in rows)
    for r in rows:
        m = r["metrics"]
        ndcg = f"**{m['ndcg@10']:.3f}**" if m["ndcg@10"] == best else f"{m['ndcg@10']:.3f}"
        lines.append(
            f"| {r['mode'].replace('-', ' + ')} | {r.get('chunking', '?')} | {r.get('index_type', 'flat')} | "
            f"{m['recall@1']:.3f} | {m['recall@5']:.3f} | {m['recall@10']:.3f} | {m['mrr@10']:.3f} | {ndcg} | "
            f"{r['retrieval_latency_ms']['p50']:.0f} ms |"
        )
    return "\n".join(lines)


def ann_table() -> str:
    out = []
    for path in sorted(RESULTS_DIR.glob("ann-*.json")):
        data = json.loads(path.read_text())
        a = data["args"]
        out += [
            f"**ANN** ({a['size']:,} vectors × 384 dims, {a['queries']} queries, k={a['k']}, 1 thread)",
            "",
            "| index | efSearch | build | p50 | p95 | recall@10 vs exact |",
            "|---|---|---|---|---|---|",
        ]
        for r in data["rows"]:
            out.append(f"| {r['index']} | {r['ef_search'] or '–'} | {r['build_s']} s | {r['p50_ms']} ms | {r['p95_ms']} ms | "
                       f"{r['recall@10_vs_exact']:.3f} |")
    return "\n".join(out)


if __name__ == "__main__":
    for ds in ("scifact", "mini"):
        table = retrieval_table(ds)
        if table:
            print(table, end="\n\n")
    print(ann_table())
