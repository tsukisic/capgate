FROM ghcr.io/astral-sh/uv:0.12.23 AS uv
FROM python:3.12.15-slim-bookworm
WORKDIR /app
COPY --from=uv /uv /usr/local/bin/uv
COPY kb/pyproject.toml kb/uv.lock ./
RUN uv sync --locked --no-dev --no-install-project
COPY kb/kb_service/ kb_service/
COPY kb/generated/ generated/
RUN mkdir /data && chown 65532:65532 /data
ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONPATH=/app/generated \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1
USER 65532:65532
ENTRYPOINT ["python", "-m", "kb_service"]
