# settlement-worker's Compose image (D-167): the package installed non-editable under the pinned environment
# (constraints.txt, D-031), without the dev extra (no test dependencies). Base tag pinned like D-027; upgrades are
# explicit PRs.
FROM python:3.13.18-slim-trixie

ENV PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1 PYTHONDONTWRITEBYTECODE=1
RUN groupadd --system worker && useradd --system --gid worker --no-create-home --shell /usr/sbin/nologin worker
WORKDIR /app
COPY pyproject.toml constraints.txt ./
COPY src ./src
RUN pip install -c constraints.txt . && rm -rf /app/src /app/build

# Last, so a new sha rebuilds only this layer. Empty (a dirty tree) logs version "unknown" plus version_unknown
# {reason: unset} (D-159).
ARG GIT_SHA=""
ENV GIT_SHA=${GIT_SHA}

USER worker
# The metrics port (not published; WORKER_METRICS_HOST=0.0.0.0 inside the container, D-029).
EXPOSE 8000
# Exec form: python is PID 1 and its SIGTERM handler requests the stop (D-091, D-179).
ENTRYPOINT ["python", "-m", "settlement_worker"]
