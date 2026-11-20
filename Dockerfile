# Rate limiter application image: python -m srpr.app (configuration via environment, see README).
# Debian-based slim image on purpose: valkey-glide has no wheels for musl (Alpine).
FROM python:3.13.18-slim

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never

WORKDIR /app

# uv is mounted only for the RUN steps that need it, so it does not end up in the image.
# Dependencies first, so a code change does not reinstall them.
COPY pyproject.toml uv.lock ./
RUN --mount=from=ghcr.io/astral-sh/uv:0.11.12,source=/uv,target=/bin/uv \
    --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev --no-install-project

COPY README.md ./
COPY src ./src
RUN --mount=from=ghcr.io/astral-sh/uv:0.11.12,source=/uv,target=/bin/uv \
    --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev --no-editable

# Non-root user. UID 1000 is the usual first user on the host, so decision logs written to the
# bind-mounted results directory (./results mounted as /results) stay owned by that user.
RUN useradd --uid 1000 --no-create-home app && mkdir /results && chown app /results
USER app

ENV PATH="/app/.venv/bin:$PATH" \
    RESULTS_DIR=/results
EXPOSE 8080
CMD ["python", "-m", "srpr.app"]
