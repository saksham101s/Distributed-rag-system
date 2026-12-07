# The whole demo cluster in one 512 MB container (Render free tier): Redis, 3 shards in one process,
# the coordinator with ONNX embeddings and the mock LLM, and the built UI. Build from the repo root:
#   docker build -f deploy/render/Dockerfile -t rag-demo .
FROM node:22-slim AS ui
WORKDIR /ui
COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci
COPY frontend/ ./
RUN npm run build

FROM python:3.12-slim
RUN apt-get update && apt-get install -y --no-install-recommends redis-server curl && rm -rf /var/lib/apt/lists/*
ENV PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 FASTEMBED_CACHE_PATH=/opt/fastembed
WORKDIR /app
COPY requirements-shard.txt ./
COPY deploy/render/requirements.txt deploy/render/requirements.txt
RUN pip install -r deploy/render/requirements.txt
# Bake the ONNX MiniLM model into the image so a cold start doesn't download it
RUN python -c "from fastembed import TextEmbedding; TextEmbedding('sentence-transformers/all-MiniLM-L6-v2', cache_dir='/opt/fastembed')"
COPY . .
COPY --from=ui /ui/dist frontend/dist
ENV EMBEDDING_BACKEND=onnx EMBEDDING_THREADS=1 EMBEDDING_BATCH_SIZE=16 FAISS_THREADS=1 MALLOC_ARENA_MAX=2 LLM_PROVIDER=mock CHAOS_ENABLED=true \
    RATE_LIMIT_PER_MINUTE=120 MAX_REQUEST_MB=2 EMBED_CACHE_SIZE=2000 \
    SHARD_NODES=shard_0=127.0.0.1:50051,shard_1=127.0.0.1:50052,shard_2=127.0.0.1:50053 \
    REDIS_HOST=127.0.0.1 REDIS_PORT=6379 PORT=10000
EXPOSE 10000
CMD ["bash", "deploy/render/start.sh"]
