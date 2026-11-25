FROM eclipse-temurin:17-jre-noble

ARG PYSPARK_VERSION=4.3.0

RUN apt-get update \
 && apt-get install -y --no-install-recommends python3.12 python3.12-venv \
 && rm -rf /var/lib/apt/lists/*

# Runtime dependencies come from the lockfile; the weir package itself is mounted at
# /workspace and found through PYTHONPATH, so nothing is installed in editable mode.
COPY pyproject.toml uv.lock /tmp/lock/
RUN python3.12 -m venv /opt/venv \
 && /opt/venv/bin/pip install --no-cache-dir --upgrade pip uv \
 && cd /tmp/lock \
 && /opt/venv/bin/uv export --frozen --no-dev --no-emit-project --no-hashes -o /tmp/requirements.txt \
 && /opt/venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt \
 && /opt/venv/bin/pip install --no-cache-dir "pyspark==${PYSPARK_VERSION}" pytest hypothesis \
 && rm -rf /tmp/lock /tmp/requirements.txt

ENV PATH=/opt/venv/bin:$PATH \
    PYTHONPATH=/workspace/src

WORKDIR /workspace
