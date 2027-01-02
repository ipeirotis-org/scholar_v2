# Google Scholar Crawler (Phase A: profiles only)

> Part of [System Architecture](ARCHITECTURE.md). Background and vendor choice:
> [google-scholar-data-sources.md](google-scholar-data-sources.md).

**Purpose:** keep Google Scholar (GS) profile snapshots in BigQuery and compute current PiP ($\tau = 0.5$) and PiP-AUC from them,
in parallel to the Semantic Scholar (S2) pipeline. The live app reads GS data only when `DATA_SOURCE=gs`.

**Scope:** profile pages only: metrics table, author yearly chart, co-authors, and the full publication
list with per-paper totals. No per-paper citation histograms, so the temporal views stay S2-only for now
(Phase B, see `TASKS.md`).

## Data flow

```
gs-daily-refresh (Cloud Scheduler, 04:17 and 16:17 UTC) ──► gs-crawler job (CRAWL_MODE=refresh)
cache miss in GS mode ──► cache layer ──► gs_crawler.crawl_and_store (on demand)
        │
        ├─► SerpApi google_scholar_author (100 publications per search, validated)
        ├─► GCS  gs://scholar_data_share/gs_raw/serpapi/author/YYYY/MM/DD/<id>/...json
        └─► BigQuery gs_data.author_snapshots + publication_snapshots (append)
                │
                ▼
        gs_data.authors_latest / publications_latest (latest snapshot per author)
                │
                ▼
        gs_statistics.* views + dist_* tables ──► cache layer ──► Firestore ──► frontend

gs-weekly-materialize ──► gs-crawler job (CRAWL_MODE=materialize): rebuild dist_* + author_coauthor_fields tables, mark the
        cached author profiles stale (they hold the old percentiles), then search index + featured authors
        + the public CSV export (gs://scholar_data_share/all_authors_stats.csv, the /data download)
gs-daily-percentiles ──► gs-crawler job (CRAWL_MODE=percentiles): the tables, the stale marks and the featured / recent
        lists (so their scores match the profile pages), on the other six days
gs-monthly-wikidata ──► gs-crawler job (CRAWL_MODE=wikidata): Wikidata GS IDs + Wikipedia pageviews
        ├─► gs_data.wikidata_authors ──► search index (unprofiled names) + refresh scheduler (new authors)
        │                                + featured authors (homepage)
        ├─► gs_data.wikidata_honors  ──► refresh scheduler (honor holders before other new authors)
        └─► gs_data.wikidata_honor_holders (every holder, with or without a GS ID) ─┐
scripts/honor_rolls/ (by hand) ──► gs_data.honor_rolls + gs_data.refresh_queue ───────┤
        (society fellows Wikidata lacks)                                            ▼
gs_crawler/honors_registry.csv (the honors tracked) ──► honor coverage ledger (honor_coverage.py, with the
        dataset statistics) ──► /data "Honor Rolls & Coverage" + gs_data.honor_coverage (history)
Wikidata (every award and membership of people with a GS ID) + gs_crawler/honors_reviewed.csv (leads, rejections)
        ──► discovery report (honor_discovery.py, end of the monthly wikidata run) ──► gs_data.honor_candidates
        (honors the registry lacks; a person accepts or rejects them)
```

## Components

| Path | Role |
|------|------|
| `gs_crawler/serpapi_client.py` | SerpApi requests, retries, response validation (empty or error 200s are failures) |
| `gs_crawler/crawler.py` | Paginate one profile; a partially fetched profile is reported as failed, never stored |
| `gs_crawler/parser.py` | SerpApi pages → snapshot rows (legacy column names: `citedby`, `hindex`, `i10index`, `email_domain`, ...) |
| `gs_crawler/writer.py` | Raw pages to GCS, rows to BigQuery (load jobs; publications before authors) |
| `gs_crawler/scheduler.py` | Pick authors within the search budget: queued on-demand requests first, then stalest |
| `gs_crawler/materialize.py` | Deploy `gs_statistics` views / rebuild its tables (`dist_*`, `author_coauthor_fields`) in `deploy_order.txt` order |
| `gs_crawler/wikidata.py` | GS IDs from Wikidata (P1960) with sitelinks and English Wikipedia pageviews → `gs_data.wikidata_authors` |
| `gs_crawler/honors.py` | Who holds which honor of the registry (Wikidata P166 / P463): every holder → `gs_data.wikidata_honor_holders` (the ledger's rosters), those with a GS ID → `gs_data.wikidata_honors`, read by the scheduler |
| `gs_crawler/honors_registry.py`, `honors_registry.csv` | The honors the project tracks, one row each: name, kind, field groups, where its roster comes from (Wikidata items or a society's page), and the awarding body's own member count where it publishes one |
| `gs_crawler/honor_coverage.py` | The honor coverage ledger: per honor, people on the roll, living, with a GS ID, in the dataset; per field, the share of profiled authors holding a tracked honor. Computed with the dataset statistics, shown on `/data`, appended to `gs_data.honor_coverage` |
| `gs_crawler/honor_discovery.py` | The discovery report: honors the registry does not track yet. A census of every award and membership that people with a GS ID hold on Wikidata, screened and counted (people the honor would add, people to crawl), plus the leads on file, per field → `gs_data.honor_candidates`; `python3 -m gs_crawler.honor_discovery --out report.md` writes it for reading |
| `gs_crawler/honors_reviewed.py`, `honors_reviewed.csv` | Honors somebody looked at that are not in the registry: leads from web searches (with the page that lists the holders) and rejections (with the reason) |
| `gs_crawler/featured.py` | Homepage featured authors: profiled authors with the most-read Wikipedia articles → Firestore `v3_featured_authors/featured_gs` (and refreshes `v3_recent_authors/recent_gs` scores) |
| `gs_crawler/dataset_stats.py` | Public GS dataset & freshness statistics for `/data` (and `/api/dataset-stats`) → Firestore `v3_dataset_stats/stats_gs` (rebuilt daily with percentiles/materialize and after Wikidata reloads) |
| `gs_crawler/export.py` | The public CSV behind the app's `/data` page: one row per profiled author (metrics, their percentiles, PiP and PiP-AUC) from `ranked_author_current` and `ranked_author_pip_scores_current`. Rewritten in the weekly materialize run; the replaced copy goes to `archive/`; a result under `EXPORT_MIN_ROWS` is not published |
| `gs_crawler/cache_invalidate.py` | Marks cached author profiles stale after crawls and percentile rebuilds by deleting their `v3_author_freshness` document: the frontend keeps serving the stored profile and enqueues a refresh on the next view. Deletes all four `v3_author_*` documents only for profiles that are gone (`purge=True`) and in the one-off schema migration (`invalidate_missing_pip`) |
| `gs_crawler/main.py` | Job entry point: `CRAWL_MODE=refresh \| authors \| percentiles \| materialize \| deploy \| wikidata \| honors \| honor_discovery \| featured \| dataset_stats \| export \| invalidate_legacy_pip` |
| `scripts/honor_rolls/` | Society rolls Wikidata does not record (INFORMS, Academy of Management, AIS, AFA and others): read the society's page, match names to known GS IDs, look the rest up on Google Scholar, load `gs_data.honor_rolls`, queue the unprofiled people. Run by hand; see its README |
| `bigquery/gs_data/` | Snapshot tables, latest views (`authors_latest` leaves out `retired_profiles`: profiles Google Scholar no longer serves), one-off legacy seed |
| `bigquery/gs_statistics/` | GS versions of the non-temporal analytics views, PiP peer-standing tables (`dist_pip_thresholds`, `dist_pip_scores`, `pip_standing_json`), field groups (`author_*fields`), and field-relative percentiles (`dist_pip_auc_scores_field`; `field_*` columns on `ranked_author_pip_scores_current` and `ranked_author_current`) |

## Finding authors we have not crawled (Wikidata)

Google Scholar's author search needs a signed-in browser, so there is no way to list every profile
under a name. Wikidata maps ~130K people to their Google Scholar author ID (property P1960), which
puts them in the name index for free; names outside the index cost one SerpApi search each (see
"Name search" below). The monthly `wikidata` run:

1. Pulls every P1960 holder with an English label (~125K) (QLever 429s and 5xx are retried after
   1, 3 and 7 minutes; the pageview window shrinks by the time this takes), plus the English description, the
   sitelinks count and the English Wikipedia article title. One query on QLever (`qlever.dev`,
   ~20 s); if that fails, the Wikidata Query Service, one query per leading ID character (split
   further, with back-off, on timeouts). WDQS alone proved fragile: the first production run
   failed after 26 min when it throttled small partitions.
2. Adds 60-day English Wikipedia pageviews from the per-article REST endpoint (~22K articles,
   8 workers, at most 40 min). Wikimedia throttles it to ~3.5 articles/s, so a run covers ~8K:
   views from earlier runs are carried forward with their fetch time (`views_fetched_at`), and
   each run takes articles without views first, then the stalest (best-known by sitelinks first
   within ties). Coverage is complete after about three monthly runs, and from then on every
   article's views are at most about three months old. Missing views
   stay NULL. Rejected alternatives: the Action API's `prop=pageviews` answers ~5 titles per
   request before asking for a continuation; the monthly pageview dump is 5.7 GB.
3. Replaces `gs_data.wikidata_authors`, refusing a load that would shrink it by more than half.
4. Rebuilds the app's author name index and the featured authors (the weekly `materialize` run does
   both too).

## Name search

`author_search/search_service.py` serves the search box from an in-memory index of ~290K names
(profiled authors, Wikidata, co-authors). Three steps, each tried only when the one before found nothing:

1. **Exact.** Every query word must appear in the name (or match an initial at the same position);
   accents are ignored. The index keeps all names in one string, so a query looks only at the names
   containing its longest word: ~10 ms, against ~150 ms for the earlier scan of every name.
2. **Approximate.** Query words may differ from a word of the name by one typo (4-5 letters) or two
   (6 or more); initials in the query are ignored; the last word may be half-typed. Up to five
   suggestions, closest first, marked `"fuzzy": true` and shown under "Did you mean". Covers the
   misspellings seen in the request logs ("viral acharaya", "arun subdararajan", "robert f. engle").
   Uses `rapidfuzz`; ~50-100 ms.
3. **Live Google Scholar lookup** (`author_search/gs_search_client.py`), on a full search only (Enter or
   the search button, never typeahead). A regular Scholar search for the name through SerpApi
   (`engine=google_scholar`) returns a "User profiles for ..." block with IDs, affiliations and
   citation counts, and links each paper's authors to their profiles; both give GS IDs (checked
   2026-11-16; an earlier note here said SerpApi no longer returned these links). One paid search per
   lookup, from the same monthly plan as the crawler, so: results are cached for 7 days in
   `v3_gs_author_search` (also "no profile found"), lookups are capped at `GS_LIVE_SEARCH_DAILY_LIMIT`
   (25) per UTC day (`v3_gs_live_search_usage/<date>`), only name-like queries qualify, and requests
   with a crawler user agent are refused. `GS_LIVE_SEARCH=false` turns it off. Picking a result
   crawls the profile on demand, like a pasted URL.

**Index storage.** `refresh_author_index` saves the list as gzip-compressed JSON cut into parts of
at most 900 KB (`v3_gs_author_name_index/pack_<version>_<n>`, ~11 documents), then points
`v3_gs_author_name_index/meta` at the new version and deletes the previous parts. A frontend
instance starts loading it in a background thread at start-up (~1.5 s; the earlier format, 145
documents read one after another, took 16 s and made the first search on a new instance wait). Every
6 hours an instance compares its version with `meta` and downloads only if it changed, while the
old index keeps serving. Indexes saved in the earlier `chunk_<n>` format still load.

**Query log.** Full searches and profile views go to `v3_query_log` with `user_agent`, `ip_hash`,
`referrer` (other sites only), `bot` (user agent declares automation) and, for searches, `match`
(`exact`, `fuzzy`, `live`, `none`). `ip_hash` is HMAC-SHA256 of the address, keyed by the
`query-log-salt` secret (or `QUERY_LOG_SALT`); without the key no hash is stored. The Cloud Run request
logs carry the same facts for only 30 days. `/admin/query-log` and `/api/query-log` are public and
leave out the user agent, hash and referrer. Scrapers with browser user agents are not flagged by
`bot`; group by `ip_hash` to find them (many profiles within a minute, no searches). `bot` is also
set for a user agent that does not start like a browser's (`Mozilla/`, `Opera/`).

**Recent authors.** The homepage "Recently Analyzed Authors" list (`v3_recent_authors/recent_gs`)
holds profiles people read, not profile views. A results page served to a non-bot user agent carries
a token (`frontend/visitor.py`: issue time and an HMAC over the author ID, keyed by the query-log
salt, which all instances share). The page posts it to `/api/recent_author` once it has been visible
for 5 seconds (time in a background tab does not count), and the server accepts it only if it is 5
seconds to 1 hour old. Only then is the author recorded, and a `profile_read` entry is added to the
query log, so views by people can be counted against all `profile_view` entries. Without the salt no
token is issued and the list does not change. Why: of the 1,251 profile views of 2026-11-17 to 19,
541 came from declared crawlers and at least 688 of the other 710 looked automated (one crawler
with a bare `panscient.com` user agent, two sub-second bursts with Chrome user agents, and 501
single views from 475 addresses covering 149 profiles), so all 20 listed authors had been put there
by crawlers. A crawler that fetches HTML never posts the token; one that drives a real browser and
keeps each page open for 5 seconds still gets through. A crawler opening dozens of profiles within a
second also made the transactions on that one document abort each other (up to 161 failed updates a
day in 2026-11); a failed update is now a warning.

**Featured authors.** The homepage pins the ten profiled authors whose English Wikipedia articles
were read most over the last 60 days; `/featured` lists the top 100. `gs_crawler/featured.py` ranks
`gs_data.wikidata_authors.enwiki_views_60d` among profiled authors, leaves out deceased people and
profiles with an h-index below 10 (stubs and people known for something else: in 2026-11, a George
Soros profile with h-index 1 and Rachael Gunn, the Olympic breakdancer, at 7), and stores each entry
with the recent-list fields plus the article title and views in `v3_featured_authors/featured_gs`.
It runs after the weekly percentile rebuild, so the scores match what the cache layer serves, and
after the monthly Wikidata reload; `CRAWL_MODE=featured` rebuilds it alone. An empty result keeps
the stored list. The featured authors' result pages are cached like any other: on first view, and
dropped when the profile is re-crawled or the percentile tables are rebuilt.

**Search.** The index holds every profiled author, the unprofiled Wikidata ones (~123K) and the
unprofiled co-authors listed on profiled authors' pages (~191K, ~166K of them not on Wikidata),
about 307K entries (2026-12-14). Co-authors come from every snapshot of a profiled author, not only
the latest: SerpApi returns only the 20 co-authors in the profile's sidebar, while the legacy crawls
hold the full lists (up to 345). The latest lists alone would leave ~84K co-authors. Unprofiled entries show "not analyzed yet"; selecting one crawls the profile on
demand. Ranking: profiled authors by citations, then Wikidata people by sitelinks, then co-authors by
how many profiled authors list them. For people in both lists, the co-author box's affiliation
replaces the Wikidata description.
Names that are in neither still need a pasted profile URL; the empty result says so and links
to a web search for the profile.

**Ingestion priority.** Each refresh run spends up to `NEW_AUTHOR_SHARE` (25%) of its budget on
Wikidata authors we have never crawled: holders of a scientific honor first (see "Honor holders" below),
then the rest; within each group, most-viewed Wikipedia article first, then by sitelinks.
Only living people with a scholarly occupation are eligible (~116K): researcher, engineer, academic,
university teacher or physician (or a subclass), and not a politician. A recorded honor counts as a
scholarly occupation when Wikidata lists none. Unfiltered, the most-viewed
candidates were Einstein, Newton, Marx, Xi Jinping and Joe Biden. Search still lists everyone.
Unused share goes back to refreshes. The share is enforced on actual searches: a new profile's crawl is
capped at what is left of it, and one too large to fit is cooled down like a failure. Permanent failures (no profile behind the ID) go to
`gs_data.crawl_failures`, and the scheduler skips those IDs for `FAILURE_COOLDOWN_DAYS` (30).

**Co-authors.** Wikidata reaches well-known people: the 102 authors it added on 2026-11-21 to 23 have a
median h-index of 50. The working academics around the profiled authors are mostly not on Wikidata, but
they are on those authors' co-author lists (11,162 of 17,178 profiles list co-authors, 19 on average).
`COAUTHOR_NEW_SHARE` of the new-author budget goes to co-authors we have never crawled who are listed by at
least `COAUTHOR_MIN_LISTED_BY` (3) profiled authors in any of their snapshots, most-listed first: 20,758
people on 2026-11-23, about 60,000 searches (172K are listed by at least one). Counted on the latest
snapshots only, that pool fell to 7,034 once the legacy profiles were re-crawled (2026-12-12). The two sources alternate in crawl order, and the share
is enforced for them together on actual searches. People Wikidata records as dead or as politicians are
left out; an ID with no profile behind it cools down like any other failure. Co-author lists are
self-curated and cluster around the fields already covered, so this route deepens coverage where it
exists; Wikidata stays the route to other fields.

**Honor holders.** Ordered by pageviews alone, the Wikidata tier reaches the famous first, and the
fellows of the learned societies wait behind them. Two routes move them forward (2027-01-02):

- *Wikidata honors* (`gs_crawler/honors.py`, reloaded in the monthly `wikidata` run; `CRAWL_MODE=honors`
  reloads it alone). 82 honors: national academies, society fellowships (AAAS, IEEE, ACM, APS, ASA, AMS,
  IMS, SIAM, Econometric Society, ...) and major prizes, the list curated for the paper's validation
  (`paper/honors/fetch_wikidata_honors.py`) plus economics and operations research prizes. 13,188 people
  with a GS ID hold at least one; 2,571 had a profile and 9,536 were living and unprofiled, about 33,000
  searches. The scheduler takes them before every other Wikidata candidate. At the tier's usual pace
  (half of the new-author share, ~56 searches a day) that is about 16 people a day, some 20 months;
  `NEW_AUTHOR_SHARE` and `COAUTHOR_NEW_SHARE` set the pace. One query on QLever (about 15 s with the
  load), else one query per honor and property on the Wikidata Query Service (164 queries, about 10 min;
  all honors in one query there hit the 60 s limit and come back cut short). The monthly `wikidata` run
  asks QLever only, because its hour goes to pageviews; `CRAWL_MODE=honors` has the fallback. A load under
  6,000 people with a GS ID, under 50,000 holders, or under half of either table, is refused.
- *Society rolls* (`scripts/honor_rolls/`). Wikidata records almost none of the business-school
  fellowships: no INFORMS, Academy of Management, AIS, AFA or POMS honor has even 5 holders with a GS ID.
  Those rolls are read from the societies' pages, matched by name to GS IDs already known (profiles,
  Wikidata, co-author lists) and loaded into `gs_data.honor_rolls`; unprofiled people with an ID go into
  `gs_data.refresh_queue`, which a refresh run serves first. Names the system has never seen are looked up
  on Google Scholar (`lookup_roll.py`, one paid search a name) and accepted only when the papers listed
  under the profile are in the society's field, or its institution agrees. 17 rolls, 3,125 names
  (2027-01-02): 1,701 living people tied to a GS ID (737 of them through the lookup, 1,641 searches), of
  whom 564 were profiled when the rolls were loaded and 1,692 by the end of that day; 796 living names have
  no profile that could be found. An ID whose crawl fails with "profile not found" is cleared from the roll
  at the next run of `lookup_roll.py` and the name searched again (`review` = `gone`).

**Registry, full rosters, coverage ledger (2027-01-02).** Bringing in the fellows with a known GS ID is
not enough to trust a comparison with "the fellows": the ones nobody has tied to a profile are the senior
ones (of the living fellows on the society rolls elected before 1990, 15% had a GS ID, against 52% of
those elected in the 2020s), and Wikidata holds a fraction of some rolls (165 living members of the
National Academy of Medicine, which states more than 2,600; 1,891 living IEEE Fellows of 7,867). Three
pieces make the missing part a number:

- *Registry* (`gs_crawler/honors_registry.csv`, 87 honors): every honor tracked, with its kind (academy,
  fellowship, prize, early career), its field groups (or "All fields"), its roster source (`wikidata` with
  the items, or `society` with the page; a society roll's slug is its `honor` in `gs_data.honor_rolls`),
  and, for 12 honors so far, the awarding body's own count with scope, date and source. Adding an honor is
  one row; `queue_roll.py` refuses a roll that has none. Two Wikidata items of one honor (the body under
  P463, the fellowship under P166) are one row.
- *Full rosters*. `honors.py` now loads every holder Wikidata records, with death date, birth year and
  year of the honor: `gs_data.wikidata_honor_holders`, 136,447 entries of 73 honors, 97,373 people, 13,188
  of them with a GS ID. Names fall back to Wikidata's language-neutral label; years in the future are
  dropped (one IEEE Fellow was dated 2911).
- *Ledger* (`gs_crawler/honor_coverage.py`). Per honor: on the roll, living, living with a GS ID, in the
  dataset, profile gone, waiting, without a GS ID, newest class, and coverage = living holders in the
  dataset / the larger of the living on our roster and the official count of living members. Nobody stays
  "living" forever: a death date, the society's mark, a birth year 100 or more years back, or an honor 70
  or more years back with no birth year all count as dead. Per field group: the share of profiled authors
  who hold any tracked honor (38% in Mathematics & Statistics, 27% in Economics & Business, 25% in
  Computer Science, 5% in Medicine & Health on 2027-01-02) and how many honors of the registry belong to
  the field (none yet for Psychology & Cognitive Science). The ledger is part of the dataset statistics
  document (`honors`), so it is recomputed daily and shown on `/data`; each run appends one row per honor
  to `gs_data.honor_coverage`. A ledger that cannot be computed leaves the rest of `/data` as it is.
  First reading: 2,992 profiled authors hold a tracked honor, of 14,487 holders with a known GS ID; ACM
  Fellows 56% covered, INFORMS Fellows 52%, National Academy of Sciences 13%, most academies under 10%.

The ledger measures the rolls the registry names. It says nothing about an honor nobody thought of, so a
field whose fellowships are missing from the registry looks no worse than one that has them all. The
**discovery report** (`gs_crawler/honor_discovery.py`, since 2027-01-02) looks for those honors at the end of
every monthly `wikidata` run (`CRAWL_MODE=honor_discovery` runs it alone) and leaves the decision to a
person: nothing enters the registry by itself.

- *Census.* One QLever query reads every award (P166) and membership (P463) of every person with a GS ID
  on Wikidata: 73,798 statements, 10,664 honors, 29,252 people. 1,110 honors have 10 such holders or more;
  76 are in the registry. For each of the others a second query brings name, class, conferring body,
  country and the number of all holders. QLever meters query time per client address (600 s an hour) and
  answers 429 once it is spent; the module waits as long as the answer says, up to four times, which is
  why the step runs last in the monthly job.
- *Counts.* Per honor: everyone on Wikidata, those with a GS ID, the living, those in the dataset, the
  living holders with no tracked honor (on Wikidata or on a society roll: the people the honor would add)
  and those of them not crawled; the field of its profiled holders; their median PiP percentile.
- *Screen.* Most of what the census finds is not an honor of distinction. The item's class or name sets
  apart state orders and honorary titles (110), memberships not known to be by election (83), early-career
  honors (49), grants and scholarships (29), honorary degrees (22), the plain membership of the body behind
  a tracked fellowship (14: ACM, IEEE, APS members), media lists and paper awards; and 608 honors would add
  fewer than 10 people (20 for a prize, whose laureates mostly hold a tracked honor already). Items set
  apart stay in the table with the reason, since a rule can be wrong.
- *One honor, several items.* A body (held under "member of") and its fellowship (under "award received")
  are merged when the names agree once "Fellow of" and the like are set aside and the body is an academy.
  Two items of one fellowship are merged the same way ("ACL Fellow" has two). Two prizes that share a name
  are not (several bodies give a "Darwin Medal"), nor are Wikidata's generic items ("award", "fellow").
  Items with 3 or more holders with a GS ID are put together first; the threshold of 10 then applies to the
  honor, so an academy with 9 such members and a fellowship item with 9 others is one honor with 18
  (11 honors gained holders this way on 2027-01-02).
  An item that matches an honor already tracked (same body, same name, or conferred by a tracked academy)
  is listed as a possible second item of that honor: 7 on 2027-01-02, with about 90 people the rosters miss
  ("Member of the National Academy of Medicine", "Fellow of the Academy of Social Sciences", "TWAS fellow"
  and four more).
- *Per field.* How many of the field's top authors (90th PiP percentile and up) hold a tracked honor, hold
  only a candidate one, and are on Wikidata at all (51% in Medicine & Health, 74% in Social Sciences &
  Humanities), and the untracked honors most of them hold, whatever those would add: for Psychology &
  Cognitive Science, which has no honor in the registry, the William James Fellow Award, the APA
  Distinguished Scientific Contribution award and the Cognitive Science Society and Society of Experimental
  Psychologists fellowships.
- *Leads and rejections* (`gs_crawler/honors_reviewed.csv`). Wikidata holds little of most society
  fellowships, so those are found by a web search per field (prompt in `scripts/honor_rolls/README.md`) and
  kept as leads with the page that lists the holders: 50 on 2027-01-02 for the eight fields outside computer
  science, business and mathematics. Where a lead's Wikidata items are known the report shows what Wikidata
  holds of the roll. Honors a person rejected are kept with the reason and never proposed again (10: media
  lists, a teaching credential, a best-paper award, Clarivate Citation Laureates, and others).
- *Output.* `gs_data.honor_candidates`, replaced on every run; `first_seen` is carried over, so a month's
  new candidates are the rows with `first_seen = DATE(computed_at)`, and the job's log names them.
  `python3 -m gs_crawler.honor_discovery --out report.md` writes the whole report for reading.
  First run: 87 candidates (64 academies and fellowships, 23 prizes) that would add 2,908 living people
  with a GS ID, 2,778 of them not crawled; the ten largest rolls account for about 1,200 (the academies of South
  Africa, New Zealand, Africa, Denmark, the Australian academies of social sciences, of health and medical
  sciences and of technology and engineering, the Royal Academy of Engineering, the Biomedical Engineering
  Society and AIMBE fellowships).

## Budget (SerpApi Big Data plan, $275/month, 30,000 searches/month, since 2027-01-02)

- **Catch-up history.** On 2026-11-19, 15,213 of the 16,356 reference profiles still carried their legacy
  snapshot (8,241 from 2024-02 and 6,650 from 2025-04/05). The account was temporarily upgraded to Big Data
  (30,000 searches/month, 4 runs/day × 600 searches, `NEW_AUTHOR_SHARE=0.10`, `COAUTHOR_NEW_SHARE=0`). By
  2026-12-12 every profile in `authors_latest` (17,622) had been freshly crawled through SerpApi, and on
  2026-12-29 the account and crawler moved to steady-state Production ($150/month, 15,000 searches/month):
  one run a day of up to 450 searches, `NEW_AUTHOR_SHARE=0.25`, `COAUTHOR_NEW_SHARE=0.5`.
- **Honor-holder catch-up (since 2027-01-02).** Back on Big Data to bring in the society fellows and academy
  members ("Honor holders" above): 1,261 queued from society rolls and 9,536 from Wikidata, about 37,000
  searches, a little over two months. Return to the Production settings when the unprofiled honor holders run out;
  after that the larger new-author share would go to Wikidata's most-viewed people instead.
- **Refresh:** two runs a day (`gs-daily-refresh`, `17 4,16 * * *` UTC) of up to `MAX_SEARCHES_PER_RUN=480`
  (~29,000 searches/month), leaving `SERPAPI_SEARCH_RESERVE=1000` for on-demand lookups until the plan renews
  (on the 2nd of the month). A search takes ~3.2 s, so a run lasts ~26 min; `RUN_TIME_LIMIT_SECONDS=2700`
  stops it from starting new profiles after 45 min, ahead of the job's 60 min task timeout. Snapshots are
  loaded every `STORE_EVERY_AUTHORS=25` profiles and when the run ends, also if it ends in an error. Each
  chunk is sent once: a failed load ends the run and is not repeated, because repeating the two appends could
  store its publications twice. A failed raw-page upload is retried and then only logged; a profile that
  cannot be parsed or exceeds `MAX_PAGES_PER_AUTHOR` is recorded as a failure (30-day cooldown).
- **New authors:** `NEW_AUTHOR_SHARE=0.6` of each run (~576 searches/day, ~17,500/month), all of it
  (`COAUTHOR_NEW_SHARE=0`) for Wikidata authors, honor holders first: about 165 people a day. On the
  Production plan it was 0.25 (~112 searches/day), split evenly (`COAUTHOR_NEW_SHARE=0.5`) between Wikidata
  authors and unprofiled co-authors listed by at least 3 profiled authors. Unused new-author
  share rolls over to refreshing the stalest profiles; an already-started new profile finishes within the
  run's remaining total budget instead of aborting mid-profile.
- **Recently crawled profiles are left alone:** the stalest-first tier only takes profiles last crawled more than
  `REFRESH_MIN_AGE_DAYS=30` ago. Without it, a budget larger than the backlog re-crawls week-old profiles.
- **Cost per author:** an average profile costs ~2.7 searches (218 works); the best-known Wikidata authors
  average ~4. At ~11,500 refresh searches/month, ~18K profiles refresh roughly every 4 months (every 7 once
  the ~10K honor holders are in); the refresh
  load grows by ~2.7 searches per cycle for every author added.
- **On-demand:** a new author costs ~3 searches. A Firestore lock (`v3_gs_crawl_locks/{id}`, 10 min) ensures one crawl per author even when several visitors (or instances) enqueue a populate task for the same new author. These crawls stop when the account is down to
  `GS_ON_DEMAND_MIN_SEARCHES=25`. There is deliberately no daily cap (decided 2026-11-02).
- **Free calls:** account checks (`account.json`) and failed searches are not counted by SerpApi.

## Differences from the S2 analytics

- **Reference population.** Percentiles are relative to profiled GS authors crawled within the last 12 months
  (`INTERVAL 365 DAY` on all `dist_*` tables, so a stalled refresh cannot reintroduce stale-peer bias):
  ~17.6K profiles as of 2026-12, plus scheduled and on-demand additions. The S2 version compared against ~99M
  S2 authors. This is how the pre-S2 GS version worked, but the scale moves: a PiP-AUC of ~0.23 is the median,
  ~0.40 the 75th and ~0.58 the 90th percentile (pooled across cohorts, 2026-11). Kept by decision on 2026-11-02.
- **Metrics source.** h-index, i10 and citations come straight from the GS profile. The `*5y` columns hold
  the profile's "since YYYY" values.
- **Cohort year.** `year_of_first_pub` ignores uncited items, and also a small cluster of cited ones
  (at most 2, or 5% of the cited papers) that sits before a gap of more than 10 years: GS profiles carry
  misdated entries and namesakes' papers decades before the real career (Pietro Perona: one 1963 item,
  then 1988 onward). This moves 739 of 16,207 profiles (2026-11-03). A 5-year gap was tried first and
  dropped real early work before PhD/MD training breaks (6 of 15 in a checked sample). Wrong cases are
  fixed by hand in `gs_data.start_year_overrides` (latest `set_at` wins; effective at the next dist
  rebuild); the first five were added from that sample.
- **No minimum.** There is no ≥6-publication filter, since the population is already curated.
- **Benchmark.** The `active_authors` benchmark is unchanged: hindex ≥ 3 and ≥ 3 publications.

## Switching the app to GS (done 2026-11-03)

`deploy-frontend.yml` deploys the frontend and cache layer with `DATA_SOURCE=gs` by default, which
mounts `serpapi-key` into the cache layer (on-demand crawls) and the frontend (live name lookup). Their
runtime account (`875626982900-compute@developer.gserviceaccount.com`) has
`roles/secretmanager.secretAccessor` on that secret. GS mode uses separate Firestore collections (`v3_gs_author_name_index`, `v3_gs_author_search`,
`v3_recent_authors/recent_gs`); the name index bootstraps itself on first use, or call
`POST /api/refresh_author_index`.

The author caches (`v3_author_*`, `v3_pub_stats`) are shared between modes. Their S2-era entries (numeric
S2 IDs) were deleted on 2026-11-03: 271 author docs, 4,232 per-paper docs, and the S2 rows in
`v3_recent_authors/recent_gs`. GS mode also refuses numeric IDs: author pages and `/api/author/<id>/data`
answer them with 410 Gone (the page links to a name search, using the cached name when there is one),
rebuild requests skip them, and the recent-authors list drops them (`is_legacy_s2_id` in
`frontend/cache.py`). The S2-only collections (`v3_author_name_index`, `v3_author_search`,
`v3_recent_authors/recent`) are kept for rollback.

**Roll back:** set the repository variable `DATA_SOURCE=s2` and re-run *Deploy Frontend & Cache Layer*.
The S2 views and tables are untouched (S2 data is frozen; no new fetches). S2 author pages repopulate
from BigQuery on first view, since their cache entries were deleted.
