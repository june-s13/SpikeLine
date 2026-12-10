# Airflow 3 image with the pipeline package installed, so DAG tasks call the same code as the CLI.
FROM apache/airflow:3.4.0-python3.12

ENV VCT_RAW_DIR=/data/raw \
    VCT_LAKE_DIR=/data/lake \
    VCT_REPORTS_DIR=/data/lake/reports \
    AIRFLOW__CORE__DAGS_FOLDER=/opt/vct/dags \
    AIRFLOW__CORE__LOAD_EXAMPLES=False

USER root
RUN mkdir -p /data/lake && chown -R airflow:root /data
COPY --chown=airflow:root pyproject.toml README.md /opt/vct/
COPY --chown=airflow:root src /opt/vct/src
COPY --chown=airflow:root config /opt/vct/config
COPY --chown=airflow:root dbt /opt/vct/dbt
COPY --chown=airflow:root dags /opt/vct/dags

USER airflow
# Keep Airflow pinned while adding the project and dbt to its environment.
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -e /opt/vct
