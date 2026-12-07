"""Runs several shard nodes in one Python process.

Each shard keeps its own servicer, FAISS/BM25 index, gRPC listener (and chaos control port) and snapshot file, so
the cluster behaves the same as with one process per shard; only the interpreter is shared. This saves ~80 MB per
extra shard, which is what lets the whole demo cluster fit on a 512 MB free host (deploy/render/).

    python shard_node/multi_shard.py shard_0=50051 shard_1=50052 shard_2=50053 [--snapshot-dir DIR]
"""
import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

import argparse
import asyncio
import logging
import signal
from typing import List, Tuple

from shared.config import config
from shard_node.shard_service import serve

logger = logging.getLogger("MultiShard")


def parse_specs(specs: List[str]) -> List[Tuple[str, int]]:
    """Parses `shard_id=port` arguments; rejects duplicates and bad ports."""
    out: List[Tuple[str, int]] = []
    for spec in specs:
        shard_id, sep, port = spec.partition("=")
        if not sep or not shard_id or not port.isdigit():
            raise ValueError(f"Invalid shard spec '{spec}', expected shard_id=port")
        out.append((shard_id, int(port)))
    if len({s for s, _ in out}) != len(out) or len({p for _, p in out}) != len(out):
        raise ValueError("Shard ids and ports must be unique")
    return out


async def run(shards: List[Tuple[str, int]], snapshot_dir: str) -> None:
    """Serves every shard until SIGINT/SIGTERM, then shuts all of them down (final snapshots included)."""
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except (NotImplementedError, RuntimeError):
            pass
    logger.info(f"Starting {len(shards)} shards in one process: {', '.join(f'{s}:{p}' for s, p in shards)}")
    await asyncio.gather(*(serve(shard_id, port, snapshot_dir, stop=stop) for shard_id, port in shards))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description="Run several Distributed RAG shard nodes in one process")
    parser.add_argument("shards", nargs="+", help="shard_id=port, e.g. shard_0=50051")
    parser.add_argument("--snapshot-dir", type=str, default=config.SNAPSHOT_DIR,
                        help="Directory for {shard_id}.npz snapshots (default: SNAPSHOT_DIR; empty = in-memory only)")
    args = parser.parse_args()
    asyncio.run(run(parse_specs(args.shards), args.snapshot_dir))
