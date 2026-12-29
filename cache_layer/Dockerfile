FROM python:3.12-slim

WORKDIR /app

RUN useradd --create-home --shell /bin/bash appuser

COPY cache_layer/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir --upgrade pip \
 && pip install --no-cache-dir -r requirements.txt

COPY cache_layer/ /app/cache_layer/
COPY shared/ /app/shared/
# On-demand GS profile crawls (DATA_SOURCE=gs)
COPY gs_crawler/ /app/gs_crawler/

RUN chown -R appuser:appuser /app
USER appuser

EXPOSE 8081
ENV PORT=8081

CMD ["sh", "-c", "exec gunicorn --workers 1 --threads 8 --timeout 300 --bind 0.0.0.0:${PORT:-8081} cache_layer.main:app"]
