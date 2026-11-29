FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
COPY dbt ./dbt
RUN pip install --no-cache-dir -e . && useradd -m lake && mkdir /lake && chown lake /lake
ENV CDC_DBT_DIR=/app/dbt
USER lake
VOLUME /lake
ENTRYPOINT ["cdc-lakehouse"]
