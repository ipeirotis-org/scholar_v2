FROM python:3.12-slim

WORKDIR /app

RUN useradd --create-home --shell /bin/bash appuser

COPY frontend/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir --upgrade pip \
 && pip install --no-cache-dir -r requirements.txt

# Copy all component packages (frontend imports author_search and shared)
COPY frontend/ /app/frontend/
COPY author_search/ /app/author_search/
COPY shared/ /app/shared/

RUN chown -R appuser:appuser /app
USER appuser

EXPOSE 8080
ENV PORT=8080

# Single worker with threads so the in-memory ~300K author search index is loaded once per instance.
CMD ["sh", "-c", "exec gunicorn --workers 1 --threads 8 --timeout 60 --bind 0.0.0.0:${PORT:-8080} frontend.main:app"]
