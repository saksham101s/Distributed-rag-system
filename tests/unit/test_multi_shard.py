"""shard_node/multi_shard.py: several shards share one process but keep separate stores and listeners."""
import asyncio
import socket

import grpc
import pytest

from proto_gen import vector_service_pb2, vector_service_pb2_grpc
from shard_node.multi_shard import parse_specs
from shard_node.shard_service import serve


def test_parse_specs():
    assert parse_specs(["shard_0=50051", "shard_1=50052"]) == [("shard_0", 50051), ("shard_1", 50052)]
    for bad in (["shard_0"], ["shard_0=abc"], ["s=1", "s=2"], ["a=1", "b=1"]):
        with pytest.raises(ValueError):
            parse_specs(bad)


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


async def test_two_shards_in_one_process_answer_and_stop_together():
    ports = {"shard_a": _free_port(), "shard_b": _free_port()}
    stop = asyncio.Event()
    tasks = [asyncio.create_task(serve(sid, port, snapshot_dir="", stop=stop)) for sid, port in ports.items()]
    try:
        for sid, port in ports.items():
            async with grpc.aio.insecure_channel(f"127.0.0.1:{port}") as ch:
                stub = vector_service_pb2_grpc.VectorStoreServiceStub(ch)
                resp = None
                for _ in range(50):
                    try:
                        resp = await stub.HealthCheck(vector_service_pb2.HealthCheckRequest(client_id="t"), timeout=1)
                        break
                    except grpc.aio.AioRpcError:
                        await asyncio.sleep(0.05)
                assert resp is not None, f"{sid} never answered HealthCheck"
                assert resp.shard_id == sid and resp.healthy
    finally:
        stop.set()
        await asyncio.wait_for(asyncio.gather(*tasks), timeout=10)
