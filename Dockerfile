FROM python:3.12.10-slim AS base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONHASHSEED=0 \
    PYTHONPATH=/app/src

WORKDIR /app

RUN groupadd --gid 10001 onix && \
    useradd --uid 10001 --gid onix --create-home --shell /bin/bash onix

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY pyproject.toml .
COPY src/ ./src/
COPY scripts/ ./scripts/
COPY db/ ./db/

RUN mkdir -p /app/storage/downloads /app/storage/extracted /app/storage/archive /app/storage/logs && \
    chmod +x /app/scripts/docker_entrypoint.sh && \
    chown -R onix:onix /app


FROM base AS tools

RUN apt-get update && \
    apt-get install -y --no-install-recommends default-mysql-client && \
    rm -rf /var/lib/apt/lists/*

USER onix

ENTRYPOINT ["/app/scripts/docker_entrypoint.sh"]
CMD ["python", "scripts/upgrade_schema.py", "--help"]


FROM base AS dummy-ftp

COPY requirements-dev.txt .
RUN pip install --no-cache-dir -r requirements-dev.txt

USER onix

ENTRYPOINT ["/app/scripts/docker_entrypoint.sh"]
CMD ["python", "scripts/dummy_ftp_server.py"]


FROM base AS runtime

USER onix

ENTRYPOINT ["/app/scripts/docker_entrypoint.sh"]

HEALTHCHECK --interval=60s --timeout=10s --start-period=15s --retries=3 \
    CMD ["sh", "-c", "python -m onix_automation.main healthcheck; rc=$?; [ $rc -eq 0 ] || [ $rc -eq 1 ]"]

CMD ["python", "-m", "onix_automation.main", "daemon"]
