# CLAUDE.md — ipeirotis-org/scholar_v2

## Purpose

PiP Score is a distributed system for analyzing research impact using percentile-based, age-aware metrics. It implements the **PiP-AUC (Percentile-in-Percentile Area Under Curve)** scoring methodology using **Semantic Scholar** bulk datasets (200M papers, 2.4B citations, 102M authors) and serves an interactive Flask web app at [pip-score.org](https://www.pip-score.org/).

### What is PiP-AUC?

PiP-AUC combines citation quality with publication productivity into a single 0-to-1 score:

1. **Citation percentiles**: Each paper is ranked against all papers published in the same year. These percentiles stabilize within ~3 years of publication, enabling early impact assessment.
2. **Publication volume percentiles**: An author's paper count is compared against all S2 authors *at the same career stage* (years since first publication), with an `active_authors` benchmark (hindex≥3, pubs≥3) for meaningful differentiation.
3. **The PiP chart**: Papers are sorted by citation percentile (Y-axis, descending) and plotted against the author's publication count percentile (X-axis). Both axes range 0–1.
4. **AUC score**: The area under this curve, read as a step function: each paper's citation percentile y_k is held from x_(k-1) to x_k, so PiP-AUC = Σ y_k (x_k − x_(k−1)) (step form since 2026-11-04; it was trapezoidal before, 0.002 higher at the median). Equivalently, productivity percentile × a weighted mean of the paper percentiles. A PiP-AUC of 0.6 ~ top 25%; 0.8 ~ top 10% (S2 population). With Google Scholar data (`DATA_SOURCE=gs`), percentiles are relative to the profiled GS authors (~16K, mostly faculty), so the scale is lower: ~0.22 median, ~0.40 top 25%, ~0.58 top 10% (2026-11).

All author metrics (h-index, citations, i10-index) are also percentile-ranked by cohort (year of first publication).

### PiP (primary score since 2026-11-14)

In GS mode the headline score is **PiP** (`pip_score`, tau = 0.5), the indicator of the paper in `paper/`; PiP-AUC
stays as a legacy chart tab. Each cited work falls into one of 40 citation-percentile classes (thresholds
theta_j = j/40). At each threshold, the author's *standing* g_j is the share of active peers with the same career
start who have fewer works at or above it, plus half the share with exactly as many (a tie counts one half, also when
the author has none; since 2026-11-16, it counted zero before). PiP averages g_j over the top half of the thresholds
(j = 20..39). With ties at one half the peers' standings average 0.5 at every threshold, so the mean PiP of a cohort
is 0.5 and a score sits close to its own cohort percentile (within 0.05 for 98% of active GS authors).
`gs_statistics.dist_pip_thresholds` holds the peers' count distributions, `stats_author_pip_scores_current` the
scores and the 40-point standing curve (`pip_standing_json`), `dist_pip_scores` the score percentiles.

In GS mode each author also gets one of 11 field groups (from their GS interests, else their co-authors'), and an
author field page (`/field?author_id=...&field=...`, linked from the results page) ranks the PiP-AUC score and the
four conventional metrics among active authors in one field with a similar career start, starting on the author's
own field with a picker for the other 10 (`gs_statistics.author_fields`, `dist_pip_auc_scores_field`;
`field_group`, `field_source` and `field_percentiles_json` on `ranked_author_pip_scores_current`,
`field_metric_percentiles_json` on `ranked_author_current`).
The scores themselves are not field-normalized yet (see TASKS.md "Field-specific normalization").

See the [blog post](https://www.behind-the-enemy-lines.com/2024/01/the-pip-auc-score-for-research.html) for the full methodology.

> **Data source (2026-11-03):** the live app serves Google Scholar profile data (`DATA_SOURCE=gs`, see
> [`docs/architecture-gs-crawler.md`](docs/architecture-gs-crawler.md)). The S2 pipeline below is frozen: no new
> fetches, kept for rollback (`DATA_SOURCE=s2`).
> Name search covers the profiled GS authors, ~123K unprofiled people whose GS ID is on Wikidata
> (`gs_data.wikidata_authors`, reloaded monthly) and ~190K unprofiled co-authors from profiled authors' pages
> (from every snapshot: SerpApi lists only 20 co-authors a profile, the legacy crawls the full lists).
> Misspelled names get approximate matches from that index; a name it does not have is looked up live on
> Google Scholar through SerpApi (one paid search each, at most 25 a day), and a pasted profile URL always works.

## Task Tracking

All current and planned tasks are tracked in [`TASKS.md`](TASKS.md). Check there for planned features and next steps.

## Literature verification

Citation checks for the paper in `paper/` are recorded in [`literature/verifications.md`](literature/verifications.md),
a dated, append-only ledger written by the citation-needed skill. Read it before re-checking a citation: entries there
can be reused under the skill's rules. The exact text of every source read is archived in the private bucket
`gs://scholar-version2-literature/sources/` (public access prevention enforced). This repo is public, so source PDFs
and other copies of papers never go into it.

## Architecture

```
scholar_v2/
├── frontend/                     # Flask web application (Cloud Run) — reads Firestore only
│   ├── main.py                   # App entry point
│   ├── app.py                    # Flask app factory with security headers
│   ├── routes.py                 # Routes: /, /search, /results, /field, /featured, /publication, /download, /data, /help, /api/*
│   ├── cache.py                  # Read-only Firestore cache client
│   ├── queue_client.py           # Enqueue cache-miss tasks to priority queue
│   ├── visitor.py                # Query-log visitor fields: user agent, hashed IP, referrer, bot flag
│   ├── formatting.py             # Plain-language percentile wording for the results page
│   ├── config.py                 # Config with env var overrides
│   ├── templates/                # Jinja2 HTML templates
│   ├── static/                   # CSS, JS assets
│   ├── Dockerfile                # Python 3.12-slim, Flask on port 8080
│   └── tests/
├── cache_layer/                  # Cloud Run service: BigQuery → Firestore cache population
│   ├── main.py                   # HTTP entry points for priority + batch queues + admin
│   ├── cache_service.py          # Orchestration: dispatch by request type
│   ├── bigquery_client.py        # Read-only BigQuery queries (S2-backed views)
│   ├── cache_writer.py           # Write-only Firestore client
│   ├── config.py                 # Config with env var overrides
│   ├── Dockerfile                # Python 3.12-slim
│   └── tests/
├── gs_crawler/                   # Cloud Run Job: Google Scholar profiles via SerpApi → gs_data (DATA_SOURCE=gs)
│   ├── main.py                   # Modes: refresh (twice a day, budgeted) / authors / percentiles / materialize / deploy / wikidata / honors / honor_discovery / featured / dataset_stats / export
│   ├── serpapi_client.py         # SerpApi Scholar Author API + response validation
│   ├── crawler.py, parser.py     # Profile pagination; pages → snapshot rows
│   ├── writer.py, scheduler.py   # GCS raw + BigQuery load; refresh selection within budget (on-demand, new from Wikidata (honor holders first) and co-author lists, stalest)
│   ├── materialize.py            # gs_statistics views / dist tables (deploy_order.txt)
│   ├── honors.py                 # Wikidata honors (academies, society fellowships, prizes): every holder → gs_data.wikidata_honor_holders; those with a GS ID → gs_data.wikidata_honors, for crawl priority
│   ├── honors_registry.py, .csv  # The honors tracked: kind, field, roster source, the awarding body's own count
│   ├── honor_coverage.py         # Honor coverage ledger (how much of each roll is in the dataset) → /data + gs_data.honor_coverage
│   ├── honor_discovery.py        # Discovery report: honors the registry lacks (Wikidata census + leads on file) → gs_data.honor_candidates
│   ├── honors_reviewed.py, .csv  # Honors looked at and not in the registry: leads from web searches, rejections with the reason
│   ├── featured.py               # Homepage featured authors (most-read Wikipedia articles) → Firestore
│   ├── dataset_stats.py          # Public GS dataset statistics & freshness dashboard (/data) → Firestore
│   ├── export.py                 # Public CSV of author-level statistics (/data download), rewritten weekly
│   └── tests/
├── dataset_ingestion/            # Cloud Run Job: monthly S2 dataset ingestion + materialization
│   ├── main.py                   # Job entry point (full/diff/auto modes)
│   ├── s2_api_client.py          # S2 Datasets API client (releases, file URLs, diffs)
│   ├── downloader.py             # Parallel S3→GCS streaming (4-8 workers)
│   ├── loader.py                 # BigQuery bulk load + derived table materialization
│   ├── materialize_tables.py     # Selective analytics DAG materialization (6 levels, 17 tables)
│   ├── diff_updater.py           # Incremental diff application (DELETE+MERGE)
│   ├── config.py                 # Config with env var overrides
│   └── tests/
├── ingestion/                    # Cloud Function: GCS → BigQuery batch load (legacy)
│   ├── batch_load.py             # Streaming, chunking, dead-letter handling
│   ├── dedup_views.sql           # author_latest + pub_latest dedup views
│   ├── config.py                 # Config with env var overrides
│   └── tests/
├── author_search/                # Author search library (used by frontend, not a standalone service)
│   ├── search_service.py         # In-memory name index: exact and approximate matching, load/save
│   ├── gs_search_client.py       # Live Google Scholar profile lookup by name (SerpApi), GS mode
│   ├── bigquery_client.py        # Loads the names for the in-memory index
│   ├── cache.py                  # Firestore: live-lookup cache and daily counter, index documents
│   ├── config.py                 # Config with env var overrides
│   └── tests/
├── bigquery/                     # SQL view definitions (8-level DAG)
│   ├── gs_data/                  # GS profile snapshot tables, latest views, legacy seed
│   ├── gs_statistics/            # GS (profiles-only) versions of the non-temporal views
│   ├── statistics/               # Stats, dist tables, ranked views (Levels 1–7)
│   └── coauthor_network/         # Co-author graph views
├── scripts/                      # One-off utility scripts (honor_rolls/: society fellows → gs_data.honor_rolls + crawl queue)
├── docs/                         # Architecture docs, analytics docs
└── .github/workflows/            # CI/CD (Cloud Run + Cloud Functions)
```

## Data Flow

```
1. INGEST: Monthly Cloud Scheduler (1st of month, 02:00 UTC) — PAUSED since 2026-11-02 (no new S2 fetches;
           existing s2_data stays as-is; GS data comes from gs_crawler)
             → dataset_ingestion Cloud Run Job
             → Download S2 dataset diffs from S2 S3 → GCS
             → BigQuery bulk load (papers, citations, authors)
             → Materialize derived tables (author_paper_bridge, author_paper_stats,
               paper_citations_by_year)
             → Materialize analytics DAG (6 levels, 17 tables: app-facing,
               dist tables, and substitution targets — intermediate views left as views)

2. ANALYZE: BigQuery SQL views compute:
             → Publication citation percentiles (by pub_year cohort)
             → Author metric percentiles (by year_of_first_pub cohort, two benchmarks:
               all_authors + active_authors)
             → PiP-AUC inputs (interpolated num_papers_percentile per pub)
             → PiP-AUC score (step-form AUC) + its percentile
             → Temporal metrics (h-index, citations over time) [materialized daily]

3. CACHE:  Cache Layer (Cloud Run) populates Firestore from BigQuery
             → Triggered by: priority queue (frontend cache miss)
                             batch queue (scheduled warming, full rebuild)
             → Writes structured data to Firestore cache collections
             → Cache is fully disposable — can be rebuilt from BigQuery

4. SERVE:  Flask app reads from Firestore cache only (no direct BigQuery)
             → Author never cached: enqueues priority task → waiting page that polls
               `/api/author/<id>/status` and opens the profile as soon as it is stored
             → Author cached but marked stale (freshness document deleted after a crawl or a
               percentile rebuild): the stored profile is served at once with a "being updated" note,
               and a refresh is enqueued in the background (at most one per author per 5 minutes per instance)
             → Plotly.js renders interactive charts client-side from structured JSON data
             → HTML templates render with Plotly chart containers

5. SEARCH: Author search runs in the frontend Cloud Run service (in-memory):
             → In-memory index of ~360K prominent S2 authors (reloaded from Firestore every 6h; Firestore index rebuilt from BQ on bootstrap/manual trigger)
             → Filtered to hindex >= 20, citedby > 5000
             → Instant substring matching, sorted by citation count
             → S2 API fallback for less-known researchers (102M authors) — off by default since
               2026-11-02 (S2_SEARCH_FALLBACK=true re-enables)
             → Results cached in Firestore (24h TTL)
           In GS mode (live): ~307K names, loaded in the background at instance start from a
           gzip-JSON copy in Firestore (version checked every 6h)
             → A query inspects only the names containing its longest word (~10 ms)
             → No exact match: approximate matches (misspellings, dropped initials), marked "fuzzy"
             → Still nothing, on a full search: live Google Scholar lookup via SerpApi
               (GS_LIVE_SEARCH; cached 7 days, capped by GS_LIVE_SEARCH_DAILY_LIMIT, not for crawlers)
             → Pressing Enter opens `/search?q=...`: the full list of matches as a page. Its
               "Search Google Scholar" button posts to the same page; the live lookup runs only on
               that POST (started automatically when the index has no match at all)
             → Searches and profile views are logged to `v3_query_log` with user agent, hashed IP,
               referrer and a bot flag
             → The homepage's recent-authors list takes a profile only after its page has been
               visible in a browser for 5 seconds (signed token posted to `/api/recent_author`)
```

## BigQuery Analytics Framework

> Full details: [`docs/architecture-analytics-details.md`](docs/architecture-analytics-details.md)

### Data sources

All analytics views read from the `s2_data` dataset (Semantic Scholar bulk datasets):
- `s2_data.papers` (233M rows): corpusid, title, year, citationcount, authors, externalids, venue
- `s2_data.citations` (5.6B rows): citationid, citingcorpusid, citedcorpusid, isinfluential
- `s2_data.authors` (102M rows): authorid, name, affiliations, papercount, citationcount, hindex
- `s2_data.author_paper_bridge` (derived): authorid → corpusid mapping
- `s2_data.author_paper_stats` (derived): authorid, total_publications, i10_index, year_of_first_pub
- `s2_data.paper_citations_by_year` (derived): per-paper citation counts by citing year

### Key design pattern: Stats → Distributions → Ranked (per metric family)

Every metric family follows: **stats** (raw values) → **dist** (PERCENT_RANK) → **ranked** (cheap JOIN). The full DAG has **7 topological levels** (1–7). 17 tables across 6 levels are materialized monthly after ingestion by `materialize_tables.py` — only app-facing tables, dist tables, and substitution targets. Intermediate views are left as views.

### Benchmark populations

Author-level distribution tables include two benchmarks:
- `all_authors` — full S2 population (~99.5M)
- `active_authors` — hindex≥3 AND total_publications≥3 (meaningful differentiation)

Ranked views default to `active_authors` for user-facing percentiles.

### View DAG (topological levels)

| Level | Views/Tables | Purpose |
|-------|-------------|---------|
| 1 | `base_author_publications`, `stats_publication_current`, `stats_publication_citations_temporal`, `coauthor_network`, **`dist_publication_citations`** ᵀ, **`dist_author_metrics`** ᵀ | Foundation: raw data only |
| 2 | `stats_author_current`, `intermediate_author_publication_state_temporal`, `coauthors_to_add`, `ranked_publication_current`, **`dist_publication_citations_temporal`** ᵀ | Derived stats + first ranked + first temporal dist |
| 3 | `stats_author_metrics_temporal_view`, `stats_author_publication_pip_inputs_current`, `ranked_author_current`, `ranked_publication_citations_temporal` | Temporal stats + PiP inputs + more ranked |
| 4 | `stats_author_pip_scores_current`, **`dist_pip_auc_scores`** ᵀ, **`dist_author_metrics_temporal`** ᵀ | PiP scores + PiP dist + temporal author dist |
| 5 | `ranked_author_pip_scores_current`, `ranked_author_metrics_temporal`, `stats_author_pip_scores_temporal_view` | PiP ranked + temporal ranked + temporal PiP stats |
| 6 | **`dist_pip_auc_scores_temporal`** ᵀ | Temporal PiP distribution |
| 7 | `ranked_author_pip_scores_temporal` | Temporal PiP ranked |

17 of the views/tables above are selectively materialized monthly during ingestion — only app-facing tables, dist tables, and substitution targets. Intermediate views (`base_author_publications`, `stats_publication_current`, `intermediate_author_publication_state_temporal`, `ranked_author_pip_scores_temporal`) are left as live views. Stats and ranked views get `_table` suffixed counterparts; distribution tables (marked ᵀ) are materialized in-place as `dist_*`.

### Materialization schedule

| What | Schedule | Rationale |
|------|----------|-----------|
| S2 dataset ingestion + full DAG materialization | **Monthly** (1st of month, 02:00 UTC) | S2 releases weekly diffs; monthly is sufficient for citation percentiles |
| 17 tables (app-facing + dist + substitution targets) | **Monthly** (during ingestion) | Materialized by `materialize_tables.py` in topological DAG order (6 levels) |
| Views (all non-materialized) | **Live** (kept for dev/debugging) | App queries use materialized `_table` versions via `USE_MATERIALIZED_TABLES` flag |

## Tech Stack

- **Flask** on Google Cloud Run
- **Semantic Scholar** bulk datasets (200M papers, 2.4B citations, 102M authors)
- **GCP**: Cloud Run (frontend + cache layer + dataset ingestion), Cloud Functions (ingestion), Firestore, BigQuery, Cloud Storage, Cloud Tasks
- **Plotly.js** for visualization (client-side interactive charts)
- **pandas / numpy** for data manipulation
- **Docker** (Python 3.12-slim)

## Key Infrastructure

- **GCP Project**: `scholar-version2`
- **BigQuery Datasets**: `s2_data` (S2 raw tables + derived), `statistics` (analytics views), `scholar_raw_data` (legacy)
- **GCS Bucket**: `scholar_data_share` (prefixes: `s2_datasets/`, `bq_load_temp/`; publicly readable). Holds the
  /data download `all_authors_stats.csv` (one row per profiled GS author, 23 columns, rewritten by
  `gs_crawler/export.py` in the weekly materialize run) and its earlier copies under `archive/`
- **Cloud Tasks Queues**: `cache-priority`, `cache-batch` (location: `northamerica-northeast1`)
- **Cloud Scheduler**: `s2-monthly-ingestion` (monthly 1st of month, 02:00 UTC; **paused** 2026-11-02), `gs-daily-refresh` (04:17 and 16:17 UTC), `gs-weekly-materialize` (Mon 05:47 UTC), `gs-daily-percentiles` (other days, 05:47 UTC), `gs-monthly-wikidata` (3rd, 03:41 UTC)

## CI/CD

- **deploy-frontend.yml**: Push to `main` → Docker build → deploy Cloud Run frontend (`us-central1`)
- **deploy-dataset-ingestion.yml**: S2 dataset ingestion job (manual dispatch only; keeps `s2-monthly-ingestion` paused)
- **deploy-gs-crawler.yml**: Google Scholar crawler job + refresh / percentile rebuild / weekly materialize schedulers
- **deploy-ingestion.yml**: Deploy GCS→BQ ingestion function
- **deploy-infrastructure.yml**: Cloud Tasks queues + Cloud Scheduler jobs
- **bigquery-views.yml**: Deploy analytics SQL views in topological DAG order (views kept for dev/debugging)
- **bigquery-materialize-all.yml**: Fallback monthly materialization (safety net if ingestion job's materialization fails)

## Development Notes

- **Config** in each component's `config.py` — supports env var overrides for all settings
- **Firestore caching** in the Flask app uses timestamp comparison: cache is invalidated when the author's latest data is newer than the cache entry
- **Stale author profiles (GS mode)**: `gs_crawler/cache_invalidate.py` deletes only an author's `v3_author_freshness`
  document after a crawl or a percentile rebuild. The stored `v3_author_stats` / `v3_author_pub_stats` /
  `v3_author_temporal` documents stay and are served until the cache layer rewrites them. All four are deleted only
  for profiles that are gone (`purge=True`) and by the one-off `invalidate_missing_pip` migration. Until 2026-12-17
  the daily rebuild deleted all four for every author, so the first visitor to each profile each day got the
  "Author Data Processing" page.
- **Honor holders (GS mode, since 2027-01-02)**: fellows and academy members are brought in ahead of other new
  authors. `gs_data.wikidata_honors` (82 honors from Wikidata, ~13K people with a GS ID, reloaded in the monthly
  `wikidata` run) puts its holders first in the scheduler's Wikidata tier. Business-school societies are almost
  absent from Wikidata, so their rolls (INFORMS, Econometric Society, Academy of Management, AIS, AFA and 12 more)
  are read from the societies' pages with `scripts/honor_rolls/`, matched by name to GS IDs already known and,
  for the rest, looked up on Google Scholar (one paid search a name, accepted only on papers in the society's
  field or a matching institution). They are stored in `gs_data.honor_rolls` (`scholar_id` NULL when no profile
  was found), and the unprofiled people with an ID go into `gs_data.refresh_queue` (1,261 queued on 2027-01-02).
  See `scripts/honor_rolls/README.md`.
- **Honor coverage ledger (GS mode, since 2027-01-02)**: every tracked honor has one row in
  `gs_crawler/honors_registry.csv` (87: kind, field groups, roster source, and the awarding body's own member
  count for 12). `honors.py` loads every holder Wikidata records, with or without a GS ID, into
  `gs_data.wikidata_honor_holders` (97K people). `gs_crawler/honor_coverage.py` counts per honor the people on the
  roll, the living, those with a GS ID and those in the dataset, and per field the share of profiled authors who
  hold a tracked honor. It runs with the dataset statistics, is shown on `/data` ("Honor Rolls & Coverage") and
  appends to `gs_data.honor_coverage`. To add an honor, add a registry row; a society roll needs one before
  `queue_roll.py` loads it.
- **Honor discovery report (GS mode, since 2027-01-02)**: `gs_crawler/honor_discovery.py` looks for honors the
  registry lacks, at the end of the monthly `wikidata` run. It reads every award and membership that people with
  a GS ID hold on Wikidata (10.7K honors), sets apart orders, grants, plain memberships and honors that would add
  few people, and stores the rest in `gs_data.honor_candidates` with the number of people each would add (first
  run: 86 candidates, 2,894 people). `gs_crawler/honors_reviewed.csv` keeps the leads found by web search (50)
  and the rejections (10). Nothing enters the registry by itself: a person adds a registry row or a rejection.
  `python3 -m gs_crawler.honor_discovery --out report.md` writes the report; see `scripts/honor_rolls/README.md`.
- **Task idempotency**: Cloud Tasks deduplicates naturally (AlreadyExists is caught gracefully)
- **BigQuery schema**: S2 data stored in native tables; legacy `scholar_raw_data` stored as `{document_id, timestamp, data}` where `data` is a JSON string
- **Author IDs**: Google Scholar user IDs (12 chars, e.g., `PA9La6oAAAAJ`) in GS mode; S2 numeric IDs (e.g., `2942126`) only when `DATA_SOURCE=s2`
- **S2 API key**: Stored in Secret Manager (`projects/875626982900/secrets/s2-api-key`), used by dataset_ingestion for bulk downloads
- **Paper skills (cloud sessions)**: the SessionStart hook `.claude/hooks/install-skills.sh` clones `ipeirotis-org/blue-pencil`
  (prose revision, `/paper:*` commands), `ipeirotis-org/facts-and-figures` (re-running the pipeline behind manuscript
  numbers) and `ipeirotis-org/citation-needed` (citation and novelty checks) into `~/.claude/skills/`, and pulls updates on
  each fresh session start. It does nothing outside cloud sessions. Use them on the paper in `paper/`.

## Codex Reviews

After opening or pushing commits to a PR, monitor the PR until CI checks pass and Codex (`chatgpt-codex-connector[bot]`) reacts with 👍 (see also `AGENTS.md`):
- 👀 (googly eyes) means Codex is still reviewing.
- Address every review comment and **reply directly to all Codex comments** on the PR.
- Once CI is green, all Codex comments are replied to/addressed, and Codex gives 👍, merge the PR.

## GCP

- **Project ID**: `scholar-version2`
- **Service Account**: `claude-agent@scholar-version2.iam.gserviceaccount.com`

### Roles Granted

| Role | Reason |
|------|--------|
| `roles/bigquery.dataEditor` | Read/write/update BigQuery tables and views |
| `roles/bigquery.jobUser` | Execute BigQuery queries and load jobs |
| `roles/cloudfunctions.developer` | Deploy/manage Cloud Functions |
| `roles/storage.objectAdmin` | Full read/write/delete on GCS objects |
| `roles/datastore.user` | Read/write Firestore documents (cache + repositories) |
| `roles/cloudtasks.admin` | Full task queue management for debugging |
| `roles/run.developer` | Deploy/manage Cloud Run services and jobs |
| `roles/iam.serviceAccountUser` | Act as service accounts for Cloud Run/Functions deploys |
| `roles/secretmanager.admin` | Create, update, and read secrets |
| `roles/logging.viewer` | Read Cloud Logging for debugging |
| `roles/monitoring.viewer` | Read Cloud Monitoring metrics |
| `roles/errorreporting.viewer` | View error reports |
| `roles/bigquery.resourceViewer` | Query `INFORMATION_SCHEMA.JOBS` for cost monitoring |
| `roles/cloudscheduler.admin` | Manage Cloud Scheduler jobs |

**Cross-project access:**
- `ipeirotis-hrd.billing` dataset: READER access for billing export queries (all GCP project costs)

### How to Authenticate

```bash
# 1. Decrypt the service account key
openssl enc -d -aes-256-cbc -pbkdf2 \
  -pass env:GCP_CREDENTIALS_KEY \
  -in .gcp-sa-key.enc -out /tmp/sa-key.json

# 2. Activate the service account
gcloud auth activate-service-account --key-file=/tmp/sa-key.json

# 3. Set the project
gcloud config set project $(jq -r .project_id .gcp-config.json)

# 4. Delete the plaintext key immediately
rm /tmp/sa-key.json
```

### Permission Escalation

If you hit a 403 error:
1. Stop and report the exact error, the role needed, and why
2. Ask the user for a new bootstrap token (`gcloud auth print-access-token`)
3. Use the token to update IAM bindings (never modify IAM policies without approval)
