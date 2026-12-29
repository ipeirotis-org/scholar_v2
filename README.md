# PiP Score — Percentile- & Age-Based Research Impact Analysis

Live web application: [pip-score.org](https://www.pip-score.org/)  
Methodology overview: [The PiP-AUC score for research](https://www.behind-the-enemy-lines.com/2024/01/the-pip-auc-score-for-research.html) · Paper workspace in [`paper/`](paper/README.md)

## System Architecture

* **Frontend (`frontend/` + `author_search/`)**: Flask app served via Gunicorn on Google Cloud Run. Reads exclusively from Firestore cache (never queries BigQuery on request) and renders interactive Plotly.js charts client-side. Includes an in-memory ~300K-name author search index with exact and fuzzy matching.
* **Cache Layer (`cache_layer/`)**: Private Cloud Run service triggered via Cloud Tasks (`cache-priority` and `cache-batch` queues). Queries BigQuery (`gs_statistics` in live Google Scholar mode, or `statistics` in frozen Semantic Scholar rollback mode) and populates Firestore cache collections. Crawls unknown Google Scholar profiles on demand via SerpApi.
* **Google Scholar Crawler (`gs_crawler/`)**: Cloud Run Job running on Cloud Scheduler to refresh stale Google Scholar profiles via SerpApi, ingest new scholars from Wikidata and co-author graphs, rebuild `gs_statistics` distribution tables, refresh homepage featured authors, and publish the weekly public CSV export.
* **Analytics SQL (`bigquery/`)**: BigQuery view and distribution-table DAGs (`gs_statistics/` for live GS mode, `statistics/` for frozen S2 mode).
* **Shared Utilities (`shared/`)**: Canonical Firestore collection constants, author-ID patterns, and BigQuery table-reference helpers shared across services.

See [`CLAUDE.md`](CLAUDE.md) and [`docs/architecture-gs-crawler.md`](docs/architecture-gs-crawler.md) for detailed architecture and operations notes.

## Development & Testing

Each service has its own `requirements.txt` and `tests/` suite. Run linting and tests with:

```bash
ruff check frontend cache_layer gs_crawler author_search shared dataset_ingestion ingestion
pytest frontend/tests/
pytest cache_layer/tests/
pytest gs_crawler/tests/
pytest author_search/tests/
pytest dataset_ingestion/tests/
pytest ingestion/tests/
```
