ARG PYTHON_BASE_IMAGE=public.ecr.aws/docker/library/python:3.12-slim-bookworm
FROM ${PYTHON_BASE_IMAGE} AS build
WORKDIR /build
ENV PIP_DISABLE_PIP_VERSION_CHECK=1 \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    UV_PYTHON_DOWNLOADS=never
COPY pyproject.toml uv.lock README.md ./
COPY src/ src/
RUN python -m pip install --no-cache-dir uv==0.13.9 \
    && uv sync --locked --no-dev --no-editable \
    && /opt/venv/bin/python -m minibank train --output /opt/minibank/model.json

FROM ${PYTHON_BASE_IMAGE} AS app
ENV PATH="/opt/venv/bin:${PATH}" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    MINIBANK_MODEL_PATH=/opt/minibank/model.json
RUN groupadd --system --gid 10001 minibank \
    && useradd --system --uid 10001 --gid minibank --no-create-home minibank
WORKDIR /app
COPY --from=build /opt/venv /opt/venv
COPY --from=build /opt/minibank /opt/minibank
USER minibank
HEALTHCHECK --interval=10s --timeout=3s --start-period=10s \
    CMD ["/opt/venv/bin/python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/-/ready', timeout=2).close()"]
ENTRYPOINT ["/opt/venv/bin/python", "-m", "minibank"]
CMD ["--help"]
