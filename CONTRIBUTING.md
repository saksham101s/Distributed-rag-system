# Contributing

Issues and pull requests are welcome. For anything bigger than a small fix,
open an issue first so we can agree on the approach.

## Setup

```bash
python -m venv .venv && . .venv/bin/activate
pip install --extra-index-url https://download.pytorch.org/whl/cpu torch -r requirements.txt
(cd frontend && npm install)
```

## Before you open a pull request

```bash
python -m pytest tests/unit tests/integration   # must pass
python tests/chaos/chaos_test.py                # if you touched shards, repair or replication
(cd frontend && npm run typecheck && npm test)  # if you touched the UI
```

If a change affects retrieval, run `python -m evaluation.run_eval --dataset mini`
and include the before/after numbers in the pull request.

## Conventions

- Run everything from the repo root.
- gRPC code is imported from `proto_gen/`. After regenerating, fix the import in
  `vector_service_pb2_grpc.py` to `from proto_gen import ...`.
- Type hints, pydantic models, short docstrings.
- If you change a flow, API, proto or setting, update
  [docs/ARCHITECTURE.md](./docs/ARCHITECTURE.md); if you fix or find a gap,
  update [docs/KNOWN_ISSUES.md](./docs/KNOWN_ISSUES.md).
