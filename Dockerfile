# syntax=docker/dockerfile:1
#
# VS Agent Runtime: the `vsrt` command with the PostgreSQL driver, the HTTP API
# and console, and the crypto and OpenTelemetry extras.
#
# This image holds no handlers. Build your own image FROM it and copy your
# application module into /app (see deploy/example-app and docs/deploy.md).

FROM python:3.12-slim AS build

ENV PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /src
COPY pyproject.toml README.md LICENSE ./
COPY src ./src

# Everything is installed into one directory, which is all the final stage takes.
# Every dependency ships a binary wheel, so no compiler is needed.
RUN python -m venv /opt/vsrt \
 && /opt/vsrt/bin/pip install ".[postgres,http,crypto,otel]"


FROM python:3.12-slim

LABEL org.opencontainers.image.title="VS Agent Runtime" \
      org.opencontainers.image.description="Durable execution runtime for agents and backends" \
      org.opencontainers.image.source="https://github.com/vouchagent/VS-Agent-Runtime" \
      org.opencontainers.image.licenses="Apache-2.0"

RUN groupadd --gid 10001 vsrt \
 && useradd --uid 10001 --gid 10001 --no-create-home --home-dir /app --shell /usr/sbin/nologin vsrt \
 && mkdir -p /app /data \
 && chown 10001:10001 /app /data

COPY --from=build /opt/vsrt /opt/vsrt

ENV PATH="/opt/vsrt/bin:${PATH}" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

# `vsrt worker app:rt` and `vsrt serve app:rt` import the module from the
# working directory.
WORKDIR /app
USER 10001:10001
EXPOSE 8080

# `vsrt worker` and `vsrt serve` both stop cleanly on SIGTERM, the signal a
# container runtime sends: a worker hands its work back before it leaves.

ENTRYPOINT ["vsrt"]
CMD ["--help"]
