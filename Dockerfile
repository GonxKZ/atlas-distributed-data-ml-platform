# One image for every Python process of Atlas. Only the order changes: `docker run atlas demo`, `docker run atlas config check`.
# It has the same folders as a clone, because the data contracts, the schemas and the dbt project are read from there.

FROM ghcr.io/astral-sh/uv:0.12.16@sha256:adc68cd785ca65ea25c0611043b0a00b4ea3a22e1b54102fc084406d888082ee AS uv

FROM python:3.12-slim-trixie@sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76 AS build
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_NO_CACHE=1 UV_PYTHON_DOWNLOADS=never
WORKDIR /opt/atlas
COPY pyproject.toml uv.lock README.md LICENSE ./
RUN uv sync --frozen --no-dev --no-install-project
COPY src src
RUN uv sync --frozen --no-dev

FROM python:3.12-slim-trixie@sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76 AS runtime
# LightGBM is linked to OpenMP. Debian only keeps the last version of a package, so a fixed one would stop the build one day.
# The lists of packages stay in memory and never reach the image. Nothing is installed here with pip, so it goes too.
# hadolint ignore=DL3008
RUN --mount=type=tmpfs,target=/var/lib/apt/lists \
    apt-get update \
    && apt-get install --yes --no-install-recommends libgomp1 \
    && pip uninstall --yes pip \
    && useradd --uid 10001 --no-create-home --home-dir /tmp atlas \
    && install --directory --owner atlas /data
WORKDIR /opt/atlas
COPY --from=build /opt/atlas ./
COPY contracts contracts
COPY schemas schemas
COPY transform transform
# No library says anything about whoever uses this image. src/atlas/__init__.py switches the same things off.
ENV DO_NOT_TRACK=1 \
    DBT_SEND_ANONYMOUS_USAGE_STATS=false \
    DAGSTER_DISABLE_TELEMETRY=yes \
    MLFLOW_DISABLE_TELEMETRY=true \
    MLFLOW_DISABLE_AGENT_HINT=1
ENV PATH=/opt/atlas/.venv/bin:$PATH PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 HOME=/tmp ATLAS_RUNTIME_HOME=/data
ARG COMMIT=unknown
ENV ATLAS_MODELS_GIT_COMMIT=$COMMIT
USER 10001
# Most orders do one thing and end. Whoever keeps one running says in Compose how to know that it is well.
HEALTHCHECK NONE
ENTRYPOINT ["atlas"]

# The same, with what the suites of tests/stack need. It is never published.
FROM runtime AS test
USER 0
COPY --from=uv /uv /usr/local/bin/uv
RUN UV_NO_CACHE=1 UV_LINK_MODE=copy uv sync --frozen
COPY tests tests
USER 10001
ENTRYPOINT ["pytest", "-p", "no:cacheprovider"]
