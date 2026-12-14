# Image runtime pipeline: Airflow 3.4.0 + dependensi pipeline + dbt di venv terpisah.
# Kode tidak disalin ke image; repo di-mount ke /opt/airflow/project oleh docker-compose.
FROM apache/airflow:3.4.0

# Versi dikunci ke constraints resmi Airflow 3.4.0 (Python 3.13) supaya tidak bentrok.
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt pytest==9.2.0 \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.13.txt"

# dbt dipasang di venv sendiri karena dependensinya berbeda dari Airflow.
RUN python -m venv /home/airflow/.dbt-venv \
    && /home/airflow/.dbt-venv/bin/pip install --no-cache-dir \
       dbt-core==1.12.8 dbt-duckdb==1.11.1 duckdb==2.0.0
ENV DBT_BIN=/home/airflow/.dbt-venv/bin/dbt

# Diletakkan paling akhir: SHA berubah setiap commit, jadi layer di atasnya tetap memakai cache.
ARG GIT_SHA=lokal
LABEL org.opencontainers.image.title="pipeline-harga-pangan" \
      org.opencontainers.image.revision="${GIT_SHA}"
ENV PIPELINE_VERSION=${GIT_SHA}
