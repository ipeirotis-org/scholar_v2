-- gs_data: Google Scholar profile snapshots (profiles only; no per-paper histograms).
-- Append-only. Writers: gs_crawler (source='serpapi') and 03_seed_from_legacy.sql
-- (source='legacy_scholarly'). Schemas must match gs_crawler/writer.py.
CREATE SCHEMA IF NOT EXISTS `scholar-version2.gs_data` OPTIONS (location = 'US');

CREATE TABLE IF NOT EXISTS `scholar-version2.gs_data.author_snapshots` (
  scholar_id STRING NOT NULL,
  fetched_at TIMESTAMP NOT NULL,
  source STRING NOT NULL,
  name STRING,
  affiliation STRING,
  email_domain STRING,
  interests ARRAY<STRING>,
  citedby INT64,
  hindex INT64,
  i10index INT64,
  citedby_since INT64,   -- GS "Since YYYY" column (last ~5 years)
  hindex_since INT64,
  i10index_since INT64,
  since_year INT64,
  cites_per_year STRING, -- JSON {"year": citations} from the profile chart
  coauthors ARRAY<STRUCT<scholar_id STRING, name STRING, affiliation STRING>>,
  num_publications INT64
)
PARTITION BY DATE(fetched_at)
CLUSTER BY scholar_id;

CREATE TABLE IF NOT EXISTS `scholar-version2.gs_data.publication_snapshots` (
  scholar_id STRING NOT NULL,
  author_pub_id STRING NOT NULL,  -- GS citation_id, "SCHOLARID:PUBID"
  fetched_at TIMESTAMP NOT NULL,  -- equals the author snapshot's fetched_at
  source STRING NOT NULL,
  title STRING,
  authors STRING,
  venue STRING,
  pub_year INT64,
  num_citations INT64
)
PARTITION BY DATE(fetched_at)
CLUSTER BY scholar_id, author_pub_id;

-- On-demand requests (cache misses); gs_crawler refresh crawls these first.
CREATE TABLE IF NOT EXISTS `scholar-version2.gs_data.refresh_queue` (
  scholar_id STRING NOT NULL,
  requested_at TIMESTAMP NOT NULL,
  source STRING
);

-- Who holds which scientific honor, among people with a GS ID on Wikidata (gs_crawler/honors.py,
-- replaced in full with the monthly wikidata run). The refresh scheduler crawls honor holders
-- before the other unprofiled Wikidata authors.
CREATE TABLE IF NOT EXISTS `scholar-version2.gs_data.wikidata_honors` (
  scholar_id STRING NOT NULL,
  honor_qid STRING NOT NULL,    -- Wikidata item of the honor, e.g. Q270794
  honor STRING NOT NULL,        -- e.g. 'National Academy of Sciences'
  fetched_at TIMESTAMP NOT NULL
);

-- Everyone Wikidata records as holding an honor of the registry (gs_crawler/honors_registry.csv), with
-- or without a GS ID: the full roster behind the coverage ledger. One row per honor, person and GS ID
-- (scholar_id NULL for a person with none). Replaced in full together with wikidata_honors.
CREATE TABLE IF NOT EXISTS `scholar-version2.gs_data.wikidata_honor_holders` (
  honor STRING NOT NULL,        -- registry slug, e.g. 'nas_member'
  wikidata_id STRING NOT NULL,  -- the person
  name STRING,
  scholar_id STRING,
  died BOOL NOT NULL,           -- Wikidata has a date of death
  birth_year INT64,
  year INT64,                   -- year of the award or of election, when Wikidata gives it
  fetched_at TIMESTAMP NOT NULL
);

-- History of the honor coverage ledger (gs_crawler/honor_coverage.py): one row per honor each time the
-- dataset statistics are rebuilt. Append-only.
CREATE TABLE IF NOT EXISTS `scholar-version2.gs_data.honor_coverage` (
  computed_at TIMESTAMP NOT NULL,
  honor STRING NOT NULL,        -- registry slug
  roster STRING NOT NULL,       -- where the roll comes from: wikidata | society
  on_roll INT64 NOT NULL,
  deceased INT64 NOT NULL,      -- known or presumed dead
  living INT64 NOT NULL,
  with_scholar_id INT64 NOT NULL,  -- living, tied to a GS ID
  crawled INT64 NOT NULL,       -- living, in authors_latest
  gone INT64 NOT NULL,          -- living, GS profile retired
  latest_year INT64,            -- newest class on the roll
  denominator INT64 NOT NULL,   -- living, or the awarding body's own count of living members when larger
  coverage FLOAT64              -- crawled / denominator
);

-- Honors the registry does not track yet (gs_crawler/honor_discovery.py): every award or membership that
-- 10 or more people with a GS ID hold on Wikidata and that is neither in honors_registry.csv nor rejected
-- in honors_reviewed.csv. Replaced in the monthly wikidata run; first_seen is carried over, so
-- `WHERE first_seen = DATE(computed_at) AND screen = '' AND related = ''` gives a month's new candidates.
CREATE TABLE IF NOT EXISTS `scholar-version2.gs_data.honor_candidates` (
  computed_at TIMESTAMP NOT NULL,
  item STRING NOT NULL,            -- Wikidata item; several joined by | when they are one honor
  name STRING,
  description STRING,
  classes STRING,                  -- what the item is an instance of, joined by ' | '
  conferred_by STRING,
  country STRING,
  kind STRING,                     -- a guess: academy | fellowship | prize | early_career | ''
  field STRING,                    -- field groups of its profiled holders, 'All fields' or ''
  holders INT64,                   -- everyone Wikidata lists for it
  with_scholar_id INT64 NOT NULL,
  living INT64 NOT NULL,           -- of those with a GS ID
  in_dataset INT64 NOT NULL,
  without_tracked_honor INT64 NOT NULL,  -- living, with a GS ID, holding no honor of the registry
  to_crawl INT64 NOT NULL,         -- of those, not in authors_latest
  median_percentile FLOAT64,       -- PiP percentile of its holders in the dataset
  top_share FLOAT64,               -- share of them at or above the 90th percentile
  screen STRING,                   -- why it is set apart ('' = proposed)
  related STRING,                  -- registry slug when it looks like a second item of a tracked honor
  first_seen DATE NOT NULL
);

-- Honor rolls read from society pages (scripts/honor_rolls/): one row per person per honor.
-- scholar_id is NULL until the name is tied to a Google Scholar profile. Replaced per honor by
-- scripts/honor_rolls/queue_roll.py, which also queues the unprofiled people in refresh_queue.
CREATE TABLE IF NOT EXISTS `scholar-version2.gs_data.honor_rolls` (
  honor STRING NOT NULL,        -- e.g. 'informs_fellow'
  name STRING NOT NULL,         -- as printed by the society
  year INT64,                   -- year elected, when the source gives it
  deceased BOOL,                -- marked deceased by the society: never queued
  affiliation STRING,           -- as printed by the society, when given
  scholar_id STRING,
  match_source STRING,          -- where the ID came from: profiled | wikidata | coauthor | gs_search
  review STRING,                -- hand | auto (match_roll.py's high confidence) | lookup (lookup_roll.py)
                                --   | gone (the ID known before has no profile any more)
  note STRING,
  source_url STRING,
  loaded_at TIMESTAMP NOT NULL
);

-- GS author IDs from Wikidata (P1960) for name search of unprofiled authors.
-- Replaced in full by gs_crawler CRAWL_MODE=wikidata (schema in gs_crawler/wikidata.py).
CREATE TABLE IF NOT EXISTS `scholar-version2.gs_data.wikidata_authors` (
  scholar_id STRING NOT NULL,
  wikidata_id STRING NOT NULL,
  name STRING NOT NULL,
  description STRING,   -- Wikidata English description, shown under the name in search
  sitelinks INT64,      -- number of Wikimedia sites with an article about the person
  enwiki_title STRING,
  enwiki_views_60d INT64,  -- English Wikipedia pageviews, last 60 days (ingestion priority)
  fetched_at TIMESTAMP NOT NULL,
  died BOOL,            -- has a date of death (P570): never ingested
  is_scholarly BOOL,    -- researcher/engineer/academic/university teacher/physician occupation
  is_politician BOOL,   -- politician occupation: never ingested
  views_fetched_at TIMESTAMP  -- when enwiki_views_60d was fetched (stalest refreshed first)
);
-- Migration for tables created before the flags existed (gs_crawler/scheduler.py runs it too).
ALTER TABLE `scholar-version2.gs_data.wikidata_authors`
  ADD COLUMN IF NOT EXISTS died BOOL,
  ADD COLUMN IF NOT EXISTS is_scholarly BOOL,
  ADD COLUMN IF NOT EXISTS is_politician BOOL,
  ADD COLUMN IF NOT EXISTS views_fetched_at TIMESTAMP;

-- Permanent crawl failures (no profile behind the ID). The refresh scheduler skips
-- an ID for FAILURE_COOLDOWN_DAYS after its last failure. Written by gs_crawler.
CREATE TABLE IF NOT EXISTS `scholar-version2.gs_data.crawl_failures` (
  scholar_id STRING NOT NULL,
  failed_at TIMESTAMP NOT NULL,
  error STRING
);

-- Manual career-start years for profiles the automatic rule in
-- gs_statistics.stats_author_current gets wrong. One row per correction; the
-- latest set_at wins. Takes effect at the next dist table rebuild.
CREATE TABLE IF NOT EXISTS `scholar-version2.gs_data.start_year_overrides` (
  scholar_id STRING NOT NULL,
  year_of_first_pub INT64 NOT NULL,
  note STRING,          -- why, e.g. "1975 item is a namesake's report"
  set_at TIMESTAMP NOT NULL
);
