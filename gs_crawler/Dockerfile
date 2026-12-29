FROM python:3.12-slim

WORKDIR /app

RUN useradd --create-home --shell /bin/bash appuser

COPY gs_crawler/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir --upgrade pip \
 && pip install --no-cache-dir -r requirements.txt

COPY gs_crawler/ /app/gs_crawler/
# author_search: the materialize and wikidata modes rebuild the app's name index.
COPY author_search/ /app/author_search/
COPY shared/ /app/shared/
COPY bigquery/gs_statistics/ /app/bigquery/gs_statistics/

RUN chown -R appuser:appuser /app
USER appuser

CMD ["python", "-m", "gs_crawler.main"]
