FROM python:3.12-slim

WORKDIR /app

RUN useradd --create-home --shell /bin/bash appuser

COPY dataset_ingestion/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir --upgrade pip \
 && pip install --no-cache-dir -r requirements.txt

COPY dataset_ingestion/ /app/dataset_ingestion/
COPY bigquery/ /app/bigquery/

RUN chown -R appuser:appuser /app
USER appuser

CMD ["python", "-m", "dataset_ingestion.main"]
