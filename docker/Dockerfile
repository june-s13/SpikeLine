# Pipeline image: the `vct` CLI (ingest, dbt, quality, publish, streaming) and the dashboard.
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    VCT_RAW_DIR=/data/raw \
    VCT_LAKE_DIR=/data/lake \
    VCT_REPORTS_DIR=/data/lake/reports

WORKDIR /opt/vct
RUN useradd --create-home --uid 1000 vct

# Dependencies first, so code edits do not invalidate the dependency layer.
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install -e ".[streaming,dashboard]"

COPY config ./config
COPY dbt ./dbt
COPY dashboard ./dashboard
RUN mkdir -p /data/lake && chown -R vct:vct /data /opt/vct

USER vct
ENTRYPOINT ["vct"]
CMD ["run"]
