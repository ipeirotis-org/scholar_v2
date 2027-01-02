# TASKS: PiP Score

> Maintain and improve the PiP Score platform — percentile-based, age-aware research metrics with PiP-AUC scoring.
>
> Live at [pip-score.org](https://www.pip-score.org/)
>
> **System architecture:** [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)

---

## Paper (rank percentiles + PiP-AUC, target QSS)

- [ ] **Revise Tian & Ipeirotis (arXiv:2103.16025) on S2 data**: workspace in [`paper/`](paper/README.md), plan in
  [`paper/REVISION_PLAN.md`](paper/REVISION_PLAN.md), results in [`paper/FINDINGS.md`](paper/FINDINGS.md)
- [ ] **PiP-AUC switched to step form** (code 2026-11-04, branch `claude/kind-thompson-jmhjpf`): Σ y_k (x_k − x_(k−1))
  in publication-rank order instead of trapezoids, so the paper's decomposition (productivity percentile × weighted
  mean paper percentile) and threshold identity hold exactly. On live GS data (16,212 authors) the step score never
  exceeds the old one: median drop 0.0018, max 0.081, correlation 0.9999; median / 75th / 90th go from
  0.222 / 0.402 / 0.582 to 0.218 / 0.399 / 0.580. The PiP chart now draws steps (`shape: 'vh'`).
  - [x] **Paper ranking fix** (same branch, 2026-11-04): works were ranked by
    `ROW_NUMBER() OVER (ORDER BY num_citations_percentile DESC)` with no tie-breaker, and GS paper percentiles came
    from 1000 approximate quantiles, so they were rounded to 0.001 steps. Same-year works with different citation
    counts could tie and land in either order: 3,336 such pairs, 1,682 of them inverted, across 732 of 16,212 authors.
    The score was unaffected (swapping equal percentiles leaves the sum unchanged), but the rank numbers, the
    "Work #k" labels and the works list were wrong, and could change between refreshes. Fixes:
    - `gs_statistics.dist_publication_citations` is now exact, one row per (pub_year, citation count): about 75K
      rows, against 76K quantile rows before.
    - All three ranking sites break ties by citations, then paper id.

    A simulation of the full new chain on live data found 0 inversions and 0 ties between different counts.
    Against the live scores, which also include the step form, the median difference is 0.002, the 99th
    percentile 0.013, the maximum 0.082, and the correlation 0.99989.
  - [ ] S2 distribution tables (`statistics.dist_publication_citations`, `_temporal`) still use 1000 approximate
    quantiles; switch them to exact counts if `DATA_SOURCE=s2` returns. The tie-breakers already cover the ordering.
  - [x] Merge to main (2026-11-04, PR #179); `bigquery-views.yml`, `deploy-frontend.yml` and
    `deploy-gs-crawler.yml` all succeeded. The live views use the step form and the new tie-breaker, and the chart
    draws steps.
  - [x] Rebuild GS distribution tables: `bigquery-views.yml` rebuilt all of them at deploy (23:28 UTC);
    `dist_publication_citations` now has 75,111 exact rows, so no separate materialize run was needed
  - [x] Re-cache Firestore `v3_author_stats` (2026-11-04): all 111 cached authors re-populated through the
    `cache-batch` queue in 8 minutes. PiP-AUC fell for 102, rose for 8 (exact percentiles or newer profile data),
    median change −0.0015, range −0.021 to +0.011; cohort percentile median change 0. Spot checks match
    `gs_statistics.ranked_author_pip_scores_current` exactly.
  - [ ] S2 tables (frozen) pick up the change only if `DATA_SOURCE=s2` returns and they are re-materialized

## Collaboration

- [ ] **Reply to Florian Ederer re Shapley value citation attribution**
  - Email thread started by John Horton intro (April 2025)
  - Florian (economist at BU) wants per-author citation adjustment for tenure committees
  - Proposed Shapley values for citations on scholar-analytics.org
  - Florian shared Nature paper: https://www.nature.com/articles/s41467-019-13130-4
  - Draft reply mentions PNAS paper on co-citation analysis + Google Scholar blocking crawlers
  - Next step: send draft reply, then schedule a call to discuss collaboration

- [ ] **Read and analyze papers on citation credit allocation**
  - [ ] Shen & Barabasi (2014) "Collective credit allocation in science" -- https://www.pnas.org/doi/10.1073/pnas.1401992111
    - Uses co-citation patterns to infer per-author contribution to a paper's impact
  - [ ] Hasan & King (2019) "Spillover effects of intellectual property protection in the inter-war period" -- https://www.nature.com/articles/s41467-019-13130-4
    - Shared by Florian Ederer; relevant to citation attribution methodology

---

## Return to Google Scholar

Semantic Scholar data has too much junk (fragmented author profiles, low coverage). Move back to Google Scholar
via a managed scraping API instead of `scholarly`. Vendor evaluation: [docs/google-scholar-data-sources.md](docs/google-scholar-data-sources.md).

- [x] **Stale reference profiles inflate freshly crawled authors** (found 2026-11-19, from a report that PiP
  percentiles sat well above the h-index and citation percentiles; example `nCiRahoAAAAJ`: PiP 95.1 against
  75.9 for h-index). The PiP formula is not at fault: over all 16,267 active authors the mean PiP percentile is
  0.50 and PiP is above all four conventional percentiles as often as below (16% each). The reference set is
  out of date: of 16,356 profiles, 8,241 were last crawled in 2024-02, 6,650 in 2025-04/05 and 949 in 2026-11,
  and a viewed profile is crawled fresh. Stale peers have old citation counts for recent papers (median for a
  2023 paper: 3 on 2024-02 profiles, 7 on 2025-04/05 ones, 13 on 2026-11 ones) and no 2025-2026 papers, so PiP,
  which ranks each paper within its year, is hit about twice as hard as the cumulative metrics. For the 415
  authors with both a 2024-02 and a 2026-11 snapshot, scored against the same tables, the re-crawl alone moved
  PiP by +12.6 percentile points, citations +7.7, h-index +7.0, i10 +6.2, cited publications +5.2.
  - [x] SerpApi plan raised from Developer (5,000 searches a month) to Big Data (30,000) on 2026-11-19
  - [x] Crawler set for the larger plan: four runs a day of up to 600 searches, new-author share 0.10 during the
    catch-up, a 45-minute limit per run, profiles crawled in the last 30 days left alone
  - [x] Percentile tables rebuilt daily (`gs-daily-percentiles`); every rebuild drops the cached author profiles,
    which otherwise keep the percentiles of the day they were cached (236 cached profiles on 2026-11-19)
  - [x] Catch-up: ~15,200 stale profiles, ~44,000 searches, stalest first, after the 759 ACM Fellows queued on
    2026-11-17. Finished 2026-12-12: no legacy snapshot is left; every profile in `authors_latest` (17,622) was
    crawled through SerpApi in 2026-11 or 2026-12
    - 2026-11-23: 14 of 15 runs succeeded; 2,157 profiles crawled since the upgrade (657 of the 659 queued
      Fellows, 1,343 of the 8,241 profiles from 2024-02); 17,615 searches left until 2026-12-02
    - 2026-11-30 to 12-02: no runs, the month's searches were used up (only the 1,000 reserve was left)
    - 2026-12-12: the scheduled runs had left 2,130 legacy profiles (all from 2025-04/05 and 2025-12 to
      2026-03). Crawled at once with `CRAWL_MODE=authors`, 13 batches of ~440 searches, four running at a
      time (~4,500 searches an hour; the Big Data plan allows 6,000): 2,083 crawled, 5,614 searches, no HTTP
      429s, done in 80 minutes. The other 47 are gone from Google Scholar and were retired (565 in all; ~170
      more were retired by the scheduled runs since 12-03). Percentile tables rebuilt afterwards. 2,546
      searches were left; the scheduled runs refresh the profiles from early November down to the 1,000
      reserve, then wait for the reset (~2027-01-02)
    - [x] Co-author lists shrank with the re-crawl (found 2026-12-12, fixed 2026-12-14): SerpApi returns only
      the 20 co-authors in a profile's sidebar (9.8 on average), the legacy crawls held the full lists (21.7 on
      average, up to 345). The name index, built from the latest snapshots, went from 289,399 names (2026-11-16)
      to 256,265 (2026-12-07) and would have dropped to ~225K; the co-author crawl pool (listed by 3+) fell from
      20,758 to 7,034. The index and the scheduler's co-author pool now read the lists of every snapshot of a
      profiled author (`author_snapshots`), newest name and affiliation first: ~307K names, 191,097 co-authors
    - [x] Leak, small (fixed 2026-12-29): a never-crawled author larger than what was left of a run's
      new-author share used to abort mid-profile after its searches were paid for and wait out the 30-day
      cooldown (21 such, 106 searches, 2026-12-03 to 12). `crawl_and_store` now checks `new_searches >= new_budget`
      before starting a new author and lets an already-started profile finish within the run's remaining total
      budget; only profiles hitting `MAX_PAGES_PER_AUTHOR` cool down
    - [x] A run no longer loses its profiles to one failure (2026-11-23): the 2026-11-19 22:17 UTC run ended on a
      dropped connection during a raw-page upload and discarded ~115 searches' worth. Snapshots are now loaded
      every 25 profiles and when a run ends in an error; raw uploads are retried, then only logged; an
      unparseable profile is recorded as a failure
  - [x] After the catch-up: crawler set for Production (15,000 a month): `MAX_SEARCHES_PER_RUN=450`, one run a
    day (`17 4 * * *` UTC), and `NEW_AUTHOR_SHARE=0.25` in `deploy-gs-crawler.yml` (2026-12-29)
    - [x] Switched SerpApi billing subscription from Big Data (30,000/mo) to Production ($150/mo, 15,000/mo) on 2026-12-29
  - [x] After the catch-up: turn on co-author ingestion by setting `COAUTHOR_NEW_SHARE` to 0.5 in
    `deploy-gs-crawler.yml` (built 2026-11-23, enabled 2026-12-29). Half the new-author budget then goes to
    never-crawled co-authors listed by at least 3 profiled authors, most-listed first (20,758 people, ~60,000
    searches); the other half stays with Wikidata, which only reaches the well known (median h-index 50 among
    the 102 it added on 2026-11-21 to 23). On Production that is ~400 co-authors and ~400 Wikidata authors a month
  - [x] After the catch-up: restrict the reference population (the `dist_*` tables and paper percentiles) to
    profiles crawled in the last 12 months (`INTERVAL 365 DAY` in all six `bigquery/gs_statistics/dist_*.sql`),
    so a stalled refresh cannot bring the bias back (2026-12-29)
  - Considered and dropped: an age-aligned benchmark (papers ranked among papers of the same age when observed,
    authors among authors of the same career age when observed). A test removed the bias (the 415 re-crawled
    authors moved by -0.9 PiP points instead of +12.6), but it resolves crawl dates only to the year, so it
    does nothing once every profile is under a year old, and it departs from the paper's definition

- [x] **Evaluate Google Scholar scraping vendors** (2026-10-12, two research rounds)
  - Pre-pilot recommendation was SearchApi.io primary; the pilot switched it to SerpApi (see below)
  - GS author search by name now requires sign-in (since mid-2025), so no vendor offers it
  - No licensed source (Scopus, WoS, Dimensions) permits public display of derived metrics
- [x] **Pilot on free tiers** (2026-11-01, `scripts/gs_vendor_pilot/`): 5 authors, 65 per-paper histograms
  - SerpApi: 94/94 OK, 100 pubs/call, histograms match Scholar exactly → **primary vendor**
  - SearchApi: profiles identical, but histograms wrong whenever a paper has a zero-citation year (9/45) → profile-only fallback
  - ScraperAPI: blocked by Scholar in every mode → drop
- [x] **Subscribe to SerpApi** (2026-11-02): Developer plan (5,000 searches/month, 1,000/hour). Sizing for larger plans is in the doc
- [x] **Check legacy `scholar_raw_data` tables** (2026-11-01)
  - 16.2K authors, 3.45M pubs, real GS histograms for 2.42M cited pubs (99.9%); snapshots Feb 2024 – Sep 2025
  - Author yearly histogram = sum of per-paper histograms (exact constraint); ~25–30% of papers change citations per month
  - Full R2 backfill not needed: extend legacy histograms with growth since snapshot
- [x] **Validate histogram extension offline** (2026-11-01, `scripts/gs_histogram_validation/`)
  - 83 authors (complete coverage), Feb 2024 → May 2025: E2 (growth = change in GS total, split by time and raked toward author yearly shares) gives 1.2% median error on per-paper cumulative citations, temporal h-index exact 82% / ±1 99%
  - Better than GS's own churn in past years (noise floor 2.3%, h exact 55%); stale histograms: 6.7%, h exact 27%
  - Single-year author totals are not exact (median 9% off); show those from the GS author chart directly
  - Only cited new papers need `view_citation` (35% of new papers); untested for gaps >2 calendar years
- [x] **Phase A: profiles only** — [architecture](docs/architecture-gs-crawler.md)
  - [x] `gs_crawler/` job: SerpApi profile client with response validation, raw pages to GCS, snapshots to `gs_data`, budgeted daily refresh, on-demand mode
  - [x] `gs_data` seeded from legacy `scholar_raw_data` (16,206 authors, 3.48M publications; no searches)
  - [x] `gs_statistics`: GS versions of the non-temporal analytics views (deployed; validated on pilot authors)
  - [x] Cache layer, frontend and author search behind `DATA_SOURCE` (default `s2`); GS mode crawls unknown authors on demand, accepts pasted GS profile URLs/IDs, disables the legacy purge
  - [x] End-to-end crawl of 2 authors (3 searches)
  - [x] Grant `secretAccessor` on `serpapi-key` to the cache layer's runtime account (approved and applied 2026-11-02)
  - [x] Deploy `gs-crawler` job + schedulers (deployed via *Deploy Google Scholar Crawler*)
  - [x] Percentile reference population: keep the profiled GS authors (decided 2026-11-02); guidance updated (~0.40 top 25%, ~0.58 top 10%)
  - [x] No daily cap on on-demand crawls (decided 2026-11-02); the 1,000-search reserve and the 25-search floor still apply
  - [x] Switch to GS (2026-11-03): `deploy-frontend.yml` defaults to `DATA_SOURCE=gs`; roll back with repo variable `DATA_SOURCE=s2`
- [x] **Retire old S2 author links in GS mode** (2026-11-03): the Firestore cache still held S2-era entries (e.g. `1688882`, Yann LeCun, computed 2026-04-02), so old links rendered stale S2 pages with the S2-only "Metric Evolution Over Time" charts and pushed S2 authors into the homepage's recent list. Numeric author IDs now get a 410 page that links to a name search (`/?author_name=...` pre-fills and runs it); the recent list drops them on read and write. The S2 cache entries were then deleted from Firestore (271 author docs in `v3_author_*`, 4,232 per-paper docs in `v3_pub_stats`, 3 rows in `recent_gs`); the S2-only search collections are kept for rollback
- [x] **Switch off new Semantic Scholar fetches** (2026-11-02): `s2-monthly-ingestion` scheduler paused; `deploy-dataset-ingestion.yml` manual-only and keeps it paused; live S2 API name-search fallback off by default (`S2_SEARCH_FALLBACK`). Existing `s2_data` untouched
- [ ] **Phase B: temporal metrics** — extend legacy histograms with E2 (see doc); fetch `view_citation` only for newly added cited papers; optional annual re-fetch of h-core papers; monthly snapshots
- [ ] **Design author discovery without GS name search** (GS URL/ID input, paper-title lookup, index of crawled authors + coauthors)
  - [x] Paste a GS profile URL or ID into the search box (GS mode)
  - [x] Wikidata GS IDs (P1960, ~130K people) in the name index, reloaded monthly (`gs-monthly-wikidata`); empty results link to a web search for the profile (2026-11-03, prompted by "Peyman Milanfar" returning nothing)
  - [x] Ingest new Wikidata authors in order of English Wikipedia pageviews: up to 25% of each refresh run (`NEW_AUTHOR_SHARE`); permanent failures cool down 30 days
  - [x] Co-authors listed on profiled authors' pages (~180K) in the name index, ranked by how many profiled authors list them (2026-11-03)
  - [x] Approximate name matching, live Google Scholar lookup, faster index (2026-11-16, from 30 days of request logs:
    15 real visitors searched, median typeahead response 3.3 s, several misspellings and unindexed names returned nothing)
    - Matching looks only at names containing the query's longest word: ~150 ms → ~10 ms, same results
    - Index stored as ~11 gzip-JSON documents and loaded at instance start: 16 s → ~1.5 s
    - No exact match → up to five "Did you mean" suggestions (`rapidfuzz`)
    - Still nothing → SerpApi Scholar search for the name ("User profiles" block), cached 7 days, 25 a day at most
    - `v3_query_log` entries carry user agent, hashed IP, referrer, bot flag and match kind
    - [x] Frontend's runtime account can read the `query-log-salt` secret (granted 2026-11-16)
    - [ ] After the first deploy, rebuild the index once (`POST /api/refresh_author_index`) to switch it to the new format
    - [x] Homepage "Recently Analyzed Authors" leaves out crawler profile views (2026-11-16): `/results` skips
      `record_recent_author` when the user agent is flagged `bot` (still logged to `v3_query_log`). Crawler bursts
      (ClaudeBot, ~70 profiles in a few minutes) had made the transactions on `v3_recent_authors/recent_gs` abort each
      other: 48 to 161 ERROR logs a day, Nov 10 to 16. Contention is now a WARNING without a traceback, and a
      malformed `Referer` no longer raises in `describe_visitor`
    - [x] Recent list counts profiles people read (2026-11-20): the user-agent filter above was not enough. Of 710
      unflagged profile views on 2026-11-17 to 19, at least 688 looked automated (`panscient.com`, two sub-second
      bursts with Chrome user agents, 501 single views from 475 addresses), and all 20 listed authors came from
      them. `/results` no longer records the author; the page posts a signed token to `/api/recent_author` after
      5 seconds of visible time and the server checks the token's age. Logged as `profile_read` in `v3_query_log`.
      User agents that do not start like a browser's are now flagged `bot`. Checked in headless Chromium: one
      report after 5 s visible, none for a page closed after 2 s, hidden time not counted
      - [ ] A week after deploy, compare `profile_read` with `profile_view` counts to see how many views are people
  - [x] Paper-title lookup (2026-12-29): `_looks_like_scholar_query` admits paper-title queries to live GS search, and `gs_search_client.parse_profiles` falls back to linked authors of title-matching organic results when no matching author profile or surname byline is returned
- [x] **Untitled works from the legacy seed** (found 2026-11-04 on Kaiming He's page, `DhtAFkwAAAAJ`: all 95 works
  "Untitled"). 16,158 of 16,218 profiles were still legacy snapshots (2024-02 to 2026-03); the seed had no titles
  or venues for 122 of them and for at least 10% of works in 260 more (1,878 more miss under 10%). Scores were
  unaffected; only labels were missing
  - [x] Refresh order (2026-11-04): legacy profiles with at least 10% untitled works (`UNTITLED_MIN_SHARE`) are
    re-crawled after on-demand requests and new Wikidata authors but before merely stale profiles, largest
    untitled share first, then most cited. Catches profiles that fall below the threshold later
  - [x] Crawled all 382 at once (2026-11-04/05, `CRAWL_MODE=authors` in batches of ~250 searches, ~1,700
    searches): 375 now have every work titled (143,799 works); 7 are gone from Google Scholar (see below)
  - Bulk crawls: keep under ~1,000 searches an hour. Five batches of ~230 in one hour hit SerpApi HTTP 429
    on the last 63 profiles; they went through after the hour (429s are transient, not recorded as failures).
    The daily refresh (130 searches) is far below the limit
- [x] **Retire profiles Google Scholar no longer serves** (2026-11-05). `gs_data.retired_profiles`: the latest
  crawl failed with "profile not found" after the latest snapshot. `authors_latest` leaves them out, so they
  drop from the statistics, percentiles (dist tables rebuild on deploy and weekly), search index and refresh
  schedule; the cache layer records them as gone instead of paying for a crawl on every visit, and the
  results page says the profile no longer exists. Every missing-profile crawl error starts with "profile not
  found" (`serpapi_client.is_missing_profile`); the crawler clears the cached page of a profile it finds gone, and
  the name index no longer offers retired IDs from Wikidata or co-author lists. A later successful crawl brings a
  profile back. First 10
  (all 404 on scholar.google.com): Takashi Taniguchi (`rLUV2ToAAAAJ`, 246,532 citations), Paul S. Weiss,
  Steven Bellovin (retired), Steven Raphael, S Bradley Moran, Abraham Wolcott, Daniel Kessler, Tom Coleman,
  Ross Dahlke, and one never-crawled Wikidata ID. No replacement profile found on Wikidata, Wikipedia,
  the researchers' own pages or fresh co-author lists (Ross Dahlke, now at UW-Madison, may have a new one;
  only Google Scholar's own author search could tell)
- [x] **Robust career-start year** (2026-11-03): skip stray cited items before a >10-year gap (at most 2 or 5% of cited papers; >5 years dropped real early careers); manual `gs_data.start_year_overrides` (5 rows from the checked sample)
- [ ] **Field-specific normalization** (display shipped 2026-11-03; scoring still open). GS percentiles compare
  every author with all ~16K profiled authors, so both PiP axes favour high-volume fields. Example: Jonathan A.
  Parker (MIT finance, `uXulDDsAAAAJ`) is at the 21st percentile overall, 34th among the 151 Economics & Business
  authors whose career started 1992–1996.
  - [x] Field groups (2026-11-03): 11 groups, each a union of S2 `fieldsOfStudy` labels (so a venue classifier can
    reuse `s2_data.papers`). Neuroscience sits with Biology and Business with Economics (same norms; S2 has no
    Neuroscience label); Humanities sits with Social Sciences (252 authors, too few to rank). Authors (from
    co-authors); median papers per career year; median overall PiP percentile (`scripts/field_norms.sql`):
    - High volume: Medicine & Health (2,547; 6.9; 0.63), Physics & Astronomy (758; 6.1; 0.62), Chemistry &
      Materials (720; 5.6; 0.63), Computer Science (2,579; 5.4; 0.63), Engineering (806; 5.4; 0.55)
    - Middle: Earth & Environmental Sciences (740; 5.2; 0.51), Psychology & Cognitive Science (763; 4.3; 0.53),
      Mathematics & Statistics (545; 3.9; 0.47), Biology & Neuroscience (2,602; 3.7; 0.47)
    - Low volume: Social Sciences & Humanities (1,423; 3.0; 0.28), Economics & Business (1,556; 2.6; 0.31)
    - No field: 1,175 (3.2; 0.33)
    - S2 mapping: Chemistry & Materials = Chemistry + Materials Science; Earth & Environmental Sciences = Geology +
      Environmental Science; Biology & Neuroscience = Biology + Agricultural and Food Sciences; Social Sciences &
      Humanities = Political Science, Sociology, Education, Law, Geography, History, Philosophy, Art, Linguistics;
      the rest 1:1
  - [x] Field classifier (2026-11-03): `gs_statistics.author_interest_fields` maps each GS interest to the first
    matching rule (a fixed list of common cross-field labels, then keyword rules in priority order, with methods
    words such as "optimization" losing to domain words) and takes the group most interests map to, ties to the
    first listed; 14,333 profiles (88%). `author_coauthor_fields` (table, weekly) adds 706 more from profiled
    co-authors (≥2 with a group, top group holds a majority): 93% in all. A random sample of 80 had 3 errors, all
    fixed by rule changes
    - [x] Venues for the remaining ~7.8% (2026-12-30): `author_venue_fields.sql` learns field-pure venues (>=5 interest-labeled authors, >=65% single field, excluding general-science/preprint venues) and assigns unassigned authors with >=2 matched works and a strict majority (`field_source = 'venues'`). Validated at 89.3% held-out exact-match accuracy against co-author labels, classifying 80.1% (1,117/1,394) of unassigned profiles and lifting overall field coverage to 98.4%.
  - [x] Display (2026-11-03): an author field page, `/field?author_id=...&field=...`, ranks the PiP-AUC score and
    the four conventional metrics among active authors in one field group whose career started within ±2 years,
    widened (3, 4, 5, 7, 10) until ≥100 (`dist_pip_auc_scores_field`); fields with under 30 peers are disabled.
    The results page keeps one comparison group and links there ("How X compares within Computer Science →");
    old `/results?...&field=` links redirect. Every group's median active author lands at the field 50th
    percentile, for PiP-AUC and for each metric (0.49–0.52)
    - [x] Field picker: starts on the author's own field (or asks, for the 7% without one); any of the 11 can be
      chosen, and `?field=` keeps the choice in the link. Prompted by business-school faculty whose GS interests
      read as CS (e.g. `PA9La6oAAAAJ`: 65th among CS peers, 95th among Economics & Business peers).
      `ranked_author_pip_scores_current` carries all 11 as `field_percentiles_json` (a separate view added ~3 s
      per cache-layer lookup); the cache layer stores them as `field_percentiles`
    - [ ] Institution-type comparison ("among business-school faculty"): affiliation/email matching finds ~690
      such profiles but needs checking first
    - [x] Re-cache existing Firestore `v3_author_stats` entries (2026-11-03): after the deploy, all 28 cached
      authors were re-populated through the `cache-batch` queue (overwritten in place, no loading pages); all 28
      now carry `field_percentiles`. Leftover view `gs_statistics.ranked_author_field_current` dropped
    - [x] Field percentiles for the four conventional metrics (2026-11-03), on the field page: same peers as the
      field PiP-AUC percentile; `ranked_author_current.field_metric_percentiles_json` (share of peers at or below,
      so ties count as below, as in the overall percentiles), folded into `field_percentiles` by the cache layer
  - [x] Then scoring (2026-12-30): dual-axis field-normalized PiP scoring shipped (`dist_publication_citations_field` stores exact 39-cutoff within-field citation classes per `(field_group, pub_year)` with all-field fallback below 30 works; `dist_pip_thresholds_field` builds 40-threshold peer distributions per adaptive field cohort; `dist_pip_auc_scores_field` stores `field_pip_scores`; `ranked_author_pip_scores_current` emits `field_pip_score`, 40-class `field_pip_standing`, and field PiP `percentile` for all 11 fields; `/field` displays Field PiP and an interactive field-normalized vs. all-field standing curve with τ slider). Validated across all 11 fields: mean field PiP aligns to 0.497–0.503 (median 0.485–0.518) vs. 0.300–0.596 overall.
    - Paper count, not citations per paper, drives most of the field gap (2026-11-04; active authors,
      cited papers only). PiP-AUC = curve length (paper-count percentile reached) × average curve height
      (mean within-year citation percentile of the author's papers), so log PiP splits exactly into the two.
      (`scripts/field_pip_decomposition.sql`) Per field: cited papers per career year; median citations per paper; median length; median height;
      median PiP; mean log-PiP gap to all fields = from length + from height:
      - Chemistry & Materials: 4.0; 29; 0.64; 0.53; 0.32; +0.35 = +0.23 + 0.12
      - Computer Science: 4.5; 21; 0.66; 0.49; 0.31; +0.28 = +0.23 + 0.05
      - Medicine & Health: 4.9; 21; 0.64; 0.49; 0.31; +0.27 = +0.23 + 0.05
      - Physics & Astronomy: 4.1; 26; 0.61; 0.51; 0.29; +0.27 = +0.20 + 0.06
      - Psychology & Cognitive Science: 3.4; 31; 0.49; 0.51; 0.25; +0.09 = +0.02 + 0.07
      - Engineering: 4.1; 17; 0.62; 0.42; 0.25; +0.08 = +0.16 − 0.08
      - Earth & Environmental Sciences: 3.5; 25; 0.51; 0.46; 0.23; +0.05 = +0.06 − 0.01
      - Biology & Neuroscience: 2.7; 33; 0.43; 0.51; 0.21; −0.05 = −0.14 + 0.09
      - Mathematics & Statistics: 3.2; 17; 0.52; 0.41; 0.20; −0.08 = +0.02 − 0.10
      - Economics & Business: 2.0; 26; 0.30; 0.44; 0.13; −0.53 = −0.45 − 0.08
      - Social Sciences & Humanities: 2.2; 16; 0.33; 0.35; 0.11; −0.74 = −0.46 − 0.29
      Length spans 0.30–0.66 across fields, height only 0.35–0.53; length is the larger part for 9 of 11 fields.
      Economics papers are cited as much as physics papers (median 26) but economists publish half as many.
      So ranking publication counts by field and cohort (the x-axis) closes most of the gap; field-and-year
      citation percentiles (the y-axis) matter mainly for Social Sciences & Humanities, Mathematics and
      Engineering (low) and Chemistry and Biology (high). Height compares papers with all fields' papers of the
      same year; citation medians are not age-adjusted (median career 24–28 years in every field)
- [x] **Featured authors on the homepage** (2026-11-03): a pinned section above "Recently Analyzed Authors" with the ten profiled authors whose English Wikipedia articles were read most over the last 60 days, and `/featured` (nav link "Featured") with the top 100. Built by `gs_crawler/featured.py` after the weekly materialize and the monthly Wikidata reload (`CRAWL_MODE=featured` alone); leaves out deceased people and h-index < 10. The recent list shows 5 authors with an in-place "See more" for the rest (up to 20). Both lists share `templates/_author_table.html`: one line per row (long names and affiliations end in "…" and expand on click), right-aligned numbers, PiP-AUC and its percentile in separate columns; narrow screens drop affiliation (<992px), h-index (<768px) and citations (<576px). Footer source line moved under the contact line
- [x] **Author results page leads with standing** (2026-11-03): headline names the comparison group ("top 23% of tracked active authors whose career started in 1990"), PiP-AUC below it, the four conventional metrics on one percentile scale; one chart with a by-year view (dots shaded by top 10% / 25% / 50% tier with a line at each; axis starts at the career-start year, earlier works noted and kept in the list) and a PiP-curve view (shaded area, curve end, median-peer example) sharing a pinned-work panel; sortable list of works below; author line reads "Career start YYYY" (the robust `year_of_first_pub`)
  - [x] The works explorer opens on the PiP curve (2026-11-03); "By publication year" is the second view
  - [x] One scale (2026-11-03): percentiles everywhere ("ranks at the 75.3rd percentile of ...", the field page, metric rows, paper explorer tiers and list, homepage table) instead of mixing "top 25%" / "ahead of 21.1%" with "75.3rd percentile"; the score line no longer repeats the percentile
    - [x] Always one decimal (2026-11-04), also for round values ("86.0th", "90.0th percentile", "86.0" in tables): rounded and clamped to 0.1–99.9 (`formatting.percentile_value`, `percentileValue` in `paper_explorer.js`). A day of whole numbers (floored, 1st–99th) lost the detail people wanted
  - [x] GS mode: publication detail links go to the paper's Google Scholar record; `/publication/...` redirects there (no cache task, no loading page) until Phase B adds per-paper histories (re-enable via `_has_publication_history()` in `frontend/routes.py`)
  - [x] **PiP ($\tau = 0.5$) replaces PiP-AUC as primary metric** (2026-11-14): operationalized on Google Scholar (`dist_pip_thresholds`, `dist_pip_scores`, `stats_author_pip_scores_current`, `dist_pip_auc_scores_field`, `ranked_author_pip_scores_current`) with 40 citation-percentile classes $\theta_j = j/40$, strict `<` cohort peer standing $g(\theta_j)$, and upper-half mean $\mathrm{PiP}_{0.5} = \frac{1}{20}\sum_{j=20}^{39} g(\theta_j)$; works explorer opens on `Standing curve` with interactive $\tau$ cutoff slider and presets (`0, 0.25, 0.50, 0.75, 0.90`), followed by `By publication year` and legacy `PiP-AUC curve`
  - [x] **A tie counts one half in the standing** (code 2026-11-16, branch `claude/happy-fermi-680sav`): $g(\theta_j)$ is
    the share of cohort peers with fewer works at or above $\theta_j$ plus half the share with exactly as many (it was
    the share with strictly fewer), in `gs_statistics.stats_author_pip_scores_current`; help page, standing-curve
    labels and tests updated. On 16,179 active GS authors: mean score 0.475 → 0.500, mean absolute gap between score
    and cohort percentile 0.027 → 0.018, within 0.05 of the percentile 87% → 98%, rank correlation with the old score
    0.997. The 87 authors with no top-half work no longer score exactly 0 (0.01–0.20, median 0.06).
    - [ ] Merge to main: `bigquery-views.yml` redeploys the view and rebuilds `dist_pip_scores` and
      `dist_pip_auc_scores_field` from the new scores
    - [ ] Re-cache Firestore `v3_author_stats` after the deploy (cached authors keep the old score and curve until
      then), as on 2026-11-04
  - [ ] **Paper: same tie rule** (same branch): SQL 12–28, Lean proofs, checks, figures, `FINDINGS.md` §22 and the
    manuscript re-done with a tie at one half; cohort mean exactly 0.5, score within 0.04 of the cohort percentile at
    career age 10, predictions within 0.003 of the old rule (`results/paper_rp/tie_rule_comparison.csv`).
    - [ ] Promote the staging datasets: the re-run lives in `paper_rp_mid` and `paper_rp_noself_mid` (private). The
      public `paper_rp` / `paper_rp_noself` tables still hold the strict-rule results behind arXiv v4 and Zenodo
      10.5281/zenodo.23987119. Replace them (and re-grant public read) when the new version is posted
    - [ ] New arXiv version and new Zenodo package version
    - [ ] Co-author sign-off on the change of definition (Section 4 "Ties", Appendix C)
  - [ ] Authors in the pinned-work panel: `author_pub_stats` docs for the largest profiles are already ~790 KB of Firestore's 1 MiB, so author lists need a per-paper store or a size cap first (the panel links to the GS record meanwhile)

---

## Honor holders: fellows, academies, prizes (started 2027-01-02)

Goal: the people a promotion committee compares against (society fellows, academy members) should all be in the
dataset, with business-school fields covered as well as the sciences. Process and per-roll numbers:
[`scripts/honor_rolls/README.md`](scripts/honor_rolls/README.md); crawler side: "Honor holders" in
[`docs/architecture-gs-crawler.md`](docs/architecture-gs-crawler.md).

- [x] **Society rolls read and loaded** into `gs_data.honor_rolls`: 17 rolls, 3,421 entries, 3,125 names (INFORMS,
  Econometric Society, AEA Distinguished Fellows, AFA, FMA, Accounting Hall of Fame, AAA Outstanding Educator, POMS,
  MSOM, ISMS, AMA, ACR, Academy of Management, AIS Fellows, AIS LEO, AIB, Decision Sciences)
- [x] **Names matched to Scholar IDs already known** (profiles, Wikidata, co-author lists): 369 living people already
  profiled; 658 queued in `gs_data.refresh_queue` (served first by the refresh runs; the first run, 2027-01-02
  03:34 UTC, stored 120 fellows)
- [x] **Names the system did not know, looked up on Google Scholar** (`scripts/honor_rolls/lookup_roll.py`, 1,612
  paid searches on 2027-01-02, all 17 rolls): 727 more people tied to a profile, accepted on papers in the
  society's field or on the institution, the doubtful ones read by hand. When the rolls were loaded 564 people
  were profiled and 1,139 went into the queue
- [x] **Queue crawled on 2027-01-02** (the searches left in the SerpApi cycle would have expired at that day's
  renewal, so the queue and then Wikidata honor holders were crawled in parallel runs): 1,692 of the 1,701 living
  fellows with a Scholar ID are profiled (the other 9 are dead according to Wikidata). 33 roll entries held an ID
  with no profile behind it any more; their names were searched (`lookup_roll.py` does this on every run now,
  `review` = `gone`) and 10 have a new ID
- [x] **Wikidata honors drive the new-author order** (`gs_crawler/honors.py`, `gs_data.wikidata_honors`): 13,188
  holders of 82 honors with a GS ID, 9,536 of them living and unprofiled. Table loaded 2027-01-02; the scheduler
  change takes effect when this branch is deployed
- [x] **Pace for the 9.5K Wikidata honor holders** (about 33,000 searches): SerpApi account moved to Big Data
  (30,000 searches a month) on 2027-01-02. Crawler set to two runs a day of 480 searches, `NEW_AUTHOR_SHARE=0.6`,
  `COAUTHOR_NEW_SHARE=0`: ~165 honor holders a day, about two months; refreshes keep their earlier pace
  - [ ] **Go back to the Production plan and settings** (one run a day of 450, `NEW_AUTHOR_SHARE=0.25`,
    `COAUTHOR_NEW_SHARE=0.5`) when the unprofiled honor holders run out, around early March 2027. Check with:
    `SELECT COUNT(DISTINCT h.scholar_id) FROM gs_data.wikidata_honors h JOIN gs_data.wikidata_authors w USING
    (scholar_id) LEFT JOIN gs_data.authors_latest a USING (scholar_id) WHERE a.scholar_id IS NULL AND w.died IS
    NOT TRUE AND w.is_politician IS NOT TRUE`
  - [ ] The reference population gains ~10K fellows and academy members (now ~18K, mostly faculty), so the
    percentile scale moves: recompute the GS medians quoted in CLAUDE.md once they are in
- [ ] **796 living names still without a Scholar ID** (177 Econometric Society, 132 AEA, 131 INFORMS, 119
  Accounting Hall of Fame, 86 Decision Sciences, ...): each was searched; most have no Google Scholar profile
  (many on the older rolls are dead, which those rolls do not mark), about 100 have candidates that could not be
  told from namesakes (`*_lookups.csv`, confidence `review`). A search with the institution added to the name, or
  the society's own page for the person, would settle some
- [ ] **Hand review of the `review` tier of `match_roll.py`** for the 16 rolls after INFORMS (`*_candidates.csv`,
  candidates among people the system already knew): on INFORMS the hand review confirmed 74 of 95 such names. The
  lookup found many of these people anyway; what is left is small
- [ ] **After the queue is crawled**: check `auto` and `lookup` matches for namesakes (first paper later than the
  honor year, field group far from the society's, a profile name that is not the roll's) and clear the wrong IDs
  in `gs_data.honor_rolls`; expect about one in a hundred. The name comparison was run for the 779 entries
  profiled on 2027-01-02 (none differ); one wrong ID came from a paper linked to another person's profile
  (David Romer's textbook on Paul Romer's profile), and `queue_roll.py` now refuses one ID under two people
- [ ] **Rolls not read yet**: Strategic Management Society (site refused automated requests), Academy of Management
  deceased and inactive Fellows (not published), NBER research associates, Sloan Research Fellows beyond Wikidata's
- [ ] **Use on the site** (not decided): honors on the profile page, fellows of a society as a comparison group

### Coverage: knowing what is missing (started 2027-01-02)

A percentile is too generous wherever the best people of a field are not in the dataset. The rolls above bring in
the fellows we can find; these items measure the ones we cannot, and widen the rolls beyond computer science and
the business school. Design: "Registry, full rosters, coverage ledger" in
[`docs/architecture-gs-crawler.md`](docs/architecture-gs-crawler.md).

- [x] **Honors registry** (`gs_crawler/honors_registry.csv`): 87 honors, each with kind, field groups, roster
  source (Wikidata items or a society page) and, for 12, the awarding body's own member count
- [x] **Full rosters from Wikidata** (`gs_data.wikidata_honor_holders`): every holder with or without a GS ID,
  136,447 entries, 97,373 people, with death date, birth year and year of the honor
- [x] **Coverage ledger** (`gs_crawler/honor_coverage.py`): per honor and per field, on `/data` ("Honor Rolls &
  Coverage") and in `gs_data.honor_coverage` (one row per honor per run). First reading 2027-01-02: 2,992 profiled
  authors hold a tracked honor, of 14,487 holders with a known GS ID; coverage of the living is 56% for ACM
  Fellows, 52% INFORMS, 34% Econometric Society, 13% National Academy of Sciences, under 10% for most academies
- [ ] **Official counts for the other honors**: 12 of 87 have one. Not found on the bodies' sites: AAAS, APS, AMS,
  SIAM and ASA Fellows. Seen only through search summaries (the sites refused automated reads), so not entered:
  NAE (2,534 members + 356 international, February 2026), British Academy (over 1,800), KNAW (about 600), ACM
  (1,627 Fellows named since 1994), IMS (1,098 by 2015). Open the pages by hand and enter them
- [ ] **Rosters Wikidata holds only in part**: National Academy of Medicine (165 living of more than 2,600), IEEE
  Fellows (1,891 of 7,867), EMBO (520 of more than 2,200), Royal Society of Canada (777 of 2,769), AGU (422 of
  about 1,400). Read these rolls from the bodies' own directories (`scripts/honor_rolls/`), as for the societies
- [ ] **Honors for the fields with few of their own**: Psychology & Cognitive Science has none in the registry,
  Physics and Chemistry two each. Candidates from the Wikidata census (683 awards and memberships with 15 or more
  holders with a GS ID; the registry has 75 of them): Royal Academy of Engineering, AIMBE, ASME, Royal Society of
  Chemistry, Optica, Institute of Physics, ISCB, Ecological Society of America, ASLO, Cognitive Science Society,
  Association for Psychological Science, APA and Society of Experimental Psychologists fellowships, the Indian,
  Danish, Norwegian and Finnish academies, the Australian academies of health and medical sciences and of
  technology and engineering, Spinoza, Gödel and Israel prizes.
  Not honors of distinction, leave out: plain memberships (ACM, IAU, AMS members), state orders, Rhodes and
  Fulbright, honorary doctorates, Clarivate Citation Laureates
- [x] **Discovery report, monthly** (`gs_crawler/honor_discovery.py`, end of the monthly `wikidata` run;
  `python3 -m gs_crawler.honor_discovery --out report.md` to read it): (a) the Wikidata census, screened, with the
  people each honor would add, in `gs_data.honor_candidates` (`first_seen` marks a month's new ones); (b) per
  field, the untracked honors its top authors hold and how many of them hold any tracked honor; (c) leads from
  a web search per field and rejections, in `gs_crawler/honors_reviewed.csv`. Nothing enters the registry by
  itself. First run 2027-01-02: 87 candidates (64 academies and fellowships, 23 prizes) that would add 2,908
  living people with a GS ID (2,778 not crawled), 7 second items of tracked honors (about 90 people), 50 leads for
  the eight fields outside CS, business and mathematics, 10 rejections (media lists, a teaching credential, a
  best-paper award, Clarivate Citation Laureates and the like)
- [ ] **Decide on the first report** (a person's call, it changes what is crawled first):
  - the 7 second Wikidata items of tracked honors (National Academy of Medicine, Academy of Social Sciences,
    British Academy corresponding fellows, National Academy of Engineering, TWAS, Australian Academy of
    Science, Academy of Medical Sciences): add each to its row's `wikidata` column
  - the academies and fellowships whose roster Wikidata holds: the ten largest would add about 1,100 people (the
    academies of South Africa, New Zealand, Africa and Denmark, three Australian academies, the Royal Academy
    of Engineering, BMES and AIMBE fellowships); national academies of smaller countries further down the list
    need a rule (all of them, or none below a size)
  - the prizes: most of the 23 are early- or mid-career prizes the screen cannot tell from career prizes
    (CNRS bronze medal, Krill Prize, Troland Awards, Macelwane Medal, Harrison-Meldola and Corday-Morgan
    prizes); reject those, keep the career prizes (Israel Prize, Shanti Swarup Bhatnagar Prize)
  - Psychology & Cognitive Science still has no honor: its top authors hold the William James Fellow Award,
    the APA Distinguished Scientific Contribution award and the Cognitive Science Society and Society of
    Experimental Psychologists fellowships; these add almost nobody to the crawl (their holders are academy
    members) but give the field a roll for the ledger
- [ ] **Read the fellowship rolls among the leads** from the bodies' pages (`scripts/honor_rolls/`): Wikidata
  holds a small part of them (15 AIAA Fellows with a GS ID of about 2,100 elected). Largest stated rolls:
  ASCI (3,613), American Academy of Nursing (over 3,200), Association of American Physicians (2,700), American
  Academy of Microbiology (over 2,600), AIAA, IVA (about 1,300), SIOP (about 1,000), AERA (791), ASSA (792),
  SPSP (766), Mineralogical Society of America, ECS, GSA, AMS (meteorology). The prizes among the leads would
  add at most 9 people each
- [ ] **External check per field**: compare against a list we did not build (most-cited researchers of a field,
  editorial boards of its top journals) and report how many are profiled. This catches fields where the honors
  themselves are the wrong yardstick
- [ ] **Guards on the site** (decide): where a field's coverage is low, say so next to a field percentile, or hold
  the percentile back. Thresholds to be set from the ledger once the catch-up crawl has run
- [ ] **Reference population** (decide): after the catch-up crawl, honor holders will be close to half of the
  profiled authors, so "percentile among profiled authors" changes meaning. Options: keep one population and
  state its make-up; weight by field; or report standing among honor holders separately
- [ ] **Keep the paper's honors list frozen** (`paper/honors/`): the paper validates PiP against honors, and a
  list that grows with the crawl would make that check circular

---

## BigQuery Cache Layer (Architecture Change)

Decouple the frontend from BigQuery by introducing a dedicated **cache_layer** component. The frontend becomes a pure Firestore reader; all BigQuery queries and cache writes are owned by the cache layer, triggered via Cloud Tasks queues.

**Design principles:**
- One-way data flow: BigQuery → cache_layer → Firestore. Frontend only reads Firestore.
- Cache is fully disposable — can be rebuilt from BigQuery at any time.
- Two Cloud Tasks queues: **priority** (interactive, user-waiting) and **batch** (warming, rebuilds, scheduled).
- Visualization stays in the frontend — cache serves structured data only.

### Phase 1: Build the `cache_layer/` component ✓

Create the new component that owns all BigQuery reads and Firestore writes.

- [x] **Scaffold `cache_layer/` directory structure**
- [x] **Implement request type handlers in `cache_service.py`**
- [x] **Implement `bigquery_client.py`** (moved from frontend + `get_all_author_ids`)
- [x] **Implement `cache_writer.py`** (write-only Firestore client with batch support)
- [x] **Implement `main.py` with HTTP handlers** (`/tasks/priority`, `/tasks/batch`, `/admin/rebuild`, `/admin/populate`, `/health`)
- [x] **Write tests for cache_layer** (50 tests)

### Phase 2: Cloud Tasks queues + wiring ✓

- [x] **Wire ingestion to publish cache invalidation events**
  - `ingestion/cache_enqueuer.py` — extracts scholar IDs from NDJSON, enqueues `invalidate_author` to priority queue
  - `ingestion/batch_load.py` — calls cache enqueuer after successful BQ load (non-fatal on failure)
  - 8 new tests for cache_enqueuer
- [x] **Create Cloud Tasks queues** (via CI/CD `ensure-queues` job)
  - `cache-priority` — 50 dispatches/sec, 20 concurrent, 3 attempts
  - `cache-batch` — 5 dispatches/sec, 3 concurrent, 3 attempts
  - Region: `northamerica-northeast1`
- [x] **Wire refresh service to publish warm events**
  - `refresh/task_enqueuer.py` — `enqueue_cache_warm()` + `enqueue_cache_warm_batch()`
  - All 5 refresh operations now enqueue cache warming after crawl tasks
  - 6 new tests for cache warming
- [x] **Add scheduled task for `populate_recent_authors`**
  - Cloud Scheduler `v3-populate-recent-authors` → cache-batch queue, every 5 minutes
- [x] **CI/CD: deploy cache_layer as Cloud Run service**
  - Updated `.github/workflows/main.yml` with full deployment pipeline
  - Deploy order: queues → cache_layer → frontend + refresh (parallel) → schedulers
  - `CACHE_LAYER_URL` env var propagated to frontend, refresh, and cache_layer services

### Phase 3: Migrate frontend to cache-read-only ✓

- [x] **Add queue client to frontend** (`frontend/queue_client.py`)
- [x] **Modify frontend routes to be cache-read-only**
  - All routes read from Firestore only; enqueue on cache miss; return loading page
  - `/download` reads pub_stats from cache (no direct BQ)
- [x] **Remove BigQuery dependency from frontend**
  - Deleted `frontend/bigquery_client.py`
  - Replaced `google-cloud-bigquery` with `google-cloud-tasks` in requirements.txt
  - Simplified `frontend/cache.py` (removed `valid_after` parameter, documented cache-layer ownership)
  - `cache.set()` retained only for plot caching (frontend-generated)
- [x] **Update frontend tests** (27 tests, all passing — no BQ mocks needed)

### Remaining post-merge tasks

- [x] ~~**Run initial cache rebuild**~~ _(not needed — cache populates on-demand via priority queue on cache miss)_
- [x] ~~**Verify end-to-end flow**~~ _(confirmed working: S2 ingestion → BigQuery → cache population on query → frontend serves from Firestore)_
- [x] ~~**Update frontend loading/polling UX**~~ _(existing loading page with auto-refresh works adequately)_

---

## Codebase Health — from [codebase review](docs/codebase-review.md) (2026-03-24)

Findings from a full codebase audit, ordered by priority. See `docs/codebase-review.md` for detailed analysis with file/line references. A second independent audit ([`docs/codebase_audit_2026-03-24.md`](docs/codebase_audit_2026-03-24.md)) was added later; items from it that are still open are listed in the relevant P1/P3 subsections below and tagged _(audit §N)_.

### P0 — Critical (Data Integrity / Security)

- [x] **Fix `cache_writer.py` batch failure accounting** _(review §2.1)_
  - `write_batch()` now tracks `committed` separately from `pending`
  - Only increments `committed` after successful `batch.commit()`
  - **Files:** `cache_layer/cache_writer.py`
  - **Tests:** 3 new batch commit failure tests in `cache_layer/tests/test_cache_writer.py`

- [x] **Prevent duplicate BigQuery loads from archive failures** _(review §3.2)_
  - Added `bq_loaded` metadata marker on GCS blobs after successful BQ load
  - `iter_gcs_files()` skips blobs already marked, preventing re-processing if archive fails
  - **Files:** `ingestion/batch_load.py`

- [x] **Add authentication to cache_layer admin endpoints** _(review §3.1)_
  - Added `require_admin_auth` decorator with Bearer token verification
  - Configured via `CACHE_LAYER_ADMIN_TOKEN` env var; when empty, allows all (backwards-compatible)
  - **Files:** `cache_layer/main.py`, `cache_layer/config.py`
  - **Tests:** 7 new auth tests in `cache_layer/tests/test_main.py`

- [x] **Unify document ID normalization** _(review §1.2)_
  - Created `ingestion/normalize.py` with single `normalize_document_id()` function
  - Updated `batch_load.py` and `cache_enqueuer.py` to use the shared function
  - Added cross-reference comment in `dedup_views.sql` to keep SQL aligned
  - **Files:** `ingestion/normalize.py`, `ingestion/batch_load.py`, `ingestion/cache_enqueuer.py`, `ingestion/dedup_views.sql`
  - **Tests:** 7 tests in `ingestion/tests/test_normalize.py`

### P1 — High (Production Reliability)

- [x] **Add retry logic for transient BigQuery failures in refresh** _(review §3.3)_
  - `refresh/bigquery_client.py` — `_query()` now uses `google.api_core.retry.Retry` with exponential backoff
  - Retries on `ServerError` (5xx) and `TooManyRequests` (429), up to 120s deadline

- [x] **Add timeout to Scholar search in author_search** _(review §3.6)_
  - Resolved by S2 migration: `author_search/s2_client.py` uses `requests.get(timeout=Config.S2_TIMEOUT_SECONDS)` (default 10s)
  - Old `scholarly` client with no timeout has been removed

- [x] **Wrap `author_exists()` call in try/except** _(review §3.4)_
  - `refresh/refresh_service.py` — `author_exists()` now wrapped in try/except; returns `None` on failure
  - Enqueue proceeds regardless; structured error response always returned

- [x] ~~**Move plot generation out of the request thread**~~ _(resolved: matplotlib removed, charts now render client-side via Plotly.js)_

- [x] **Make `record_recent_author` atomic** _(audit §6)_
  - `frontend/cache.py` — `record_recent_author` now wraps the read-modify-write in a `@firestore.transactional` block. The transactional read uses `doc_ref.get(transaction=...)` and the write goes through `transaction.set(doc_ref, ...)`, so concurrent requests cannot clobber each other.
  - **Tests:** `frontend/tests/test_cache.py` — 7 tests cover the transactional path (empty doc, existing list, move-to-front, truncation, corrupted non-list data, exception handling, one transaction per call).

- [x] **Clean up stale author-search index chunks on rebuild** _(audit §7)_
  - Resolved by the packed index format (`author_search/search_service.py`): publishes a versioned `meta` manifest + `pack_<version>_<n>` parts, then deletes the previous version's parts and any legacy `chunk_N` documents after publishing.

- [x] **Add OIDC token to ingestion cache-invalidation tasks** _(audit §2/§13)_
  - `ingestion/cache_enqueuer.py` now attaches `oidc_token` (`service_account_email` via `CLOUD_TASKS_SA_EMAIL`, `audience` = `CACHE_LAYER_URL` without trailing slash), matching `frontend/queue_client.py`; verified in `ingestion/tests/test_cache_enqueuer.py` (2026-12-29).

### P2 — Medium (Maintainability / Performance / Security)

- [x] **Extract shared utilities to reduce cross-component duplication** _(review §1.1)_
  - Created `shared/bq_helpers.py` with `bq_view()` and `bq_raw()` functions
  - All three config files (frontend, cache_layer, author_search) now delegate to shared helpers

- [x] **Standardize return types in `cache_layer/bigquery_client.py`** _(review §2.3)_
  - `get_author_pub_stats()` now returns `[]` on error (was `None`), consistent with other list-returning methods
  - Convention: `[]` for list queries, `None` for single-document queries (`get_author_stats`)

- [x] **Add rate limiting to frontend API endpoints** _(review §4.4)_
  - Added per-author 60s cooldown to `/api/rebuild_statistics` to prevent duplicate enqueues
  - Removed stale crawler-era endpoints (`/api/refresh_stale_authors`, `/api/add_coauthors`)

- [x] ~~**Cache health dashboard BigQuery queries**~~ _(resolved: health_service.py removed with crawler cleanup)_

- [x] ~~**URL-encode parameters in refresh function calls**~~ _(resolved: refresh functions removed)_

- [x] ~~**Single-source the region list**~~ _(resolved: crawler + region_health removed)_

- [x] **Change state-changing API endpoints from GET to POST** _(review §4.3)_
  - Removed `/api/fetch_authors` (dead code, duplicate of `rebuild_statistics`)
  - Changed `/api/rebuild_statistics` and `/api/refresh_author_index` to POST-only
  - Updated `results.html` to use POST for rebuild button

- [x] **Narrow overly broad exception handling** _(review §3.5)_
  - `frontend/cache.py` now catches `GoogleAPICallError` instead of bare `Exception`
  - `ingestion/cache_enqueuer.py` left as broad catch (fire-and-forget, non-critical path)

- [x] ~~**Paginate `get_all_author_ids()` in cache_layer**~~ _(resolved: removed `get_all_author_ids()`, `_rebuild_all()`, and `/admin/rebuild` endpoint — cache populates on-demand, bulk rebuild is unnecessary)_

### P3 — Low (Code Hygiene / Developer Experience)

- [x] **Clean up stale `scripts/resolve_authors.py`** _(review §1.5)_
  - Deleted: operated on legacy Firestore collections (`scholar_raw_pub`, `scholar_raw_author`) from pre-BigQuery architecture

- [x] ~~**Add `region_health/` to architecture documentation**~~ _(resolved: region_health removed)_

- [x] **Add type annotations to public API methods** _(review §7.2)_
  - Annotated public APIs in `frontend/routes.py`, `frontend/cache.py`, `cache_layer/bigquery_client.py`, and `author_search/gs_search_client.py` (2026-12-29)

- [x] **Add linting configuration and CI enforcement** _(review §7.3)_
  - Added `pyproject.toml` (`ruff` config) and `.github/workflows/ci.yml` running `ruff check` + 6-package `pytest` matrix on PRs and pushes (PR #219)

- [x] **Test concurrent access to `search_service._ensure_index_loaded`** _(review §6.2)_
  - Added cold-start thundering-herd and single-flight stale-reload concurrency tests in `author_search/tests/test_gs_mode.py` (2026-12-29)

- [x] **Add SQL validation for BigQuery clients** _(review §6.3)_
  - Added `@param`-binding and balanced-delimiter validation across all `cache_layer/bigquery_client.py` queries (`cache_layer/tests/test_bigquery_client.py`) and all `bigquery/**/*.sql` files (`gs_crawler/tests/test_materialize.py`) (2026-12-29)

- [x] **Test cache staleness boundary in `author_search/cache.py`** _(review §6.5)_
  - Added exact 24h and 168h TTL boundary tests for `SearchCache.get` and `get_search_results` in `author_search/tests/test_cache.py` (2026-12-29)

- [x] **Test concurrent invocations of `ingestion/batch_load.py`** _(review §6.6)_
  - Added failed-archive rerun and overlapping-thread `bq_loaded` idempotency tests in `ingestion/tests/test_batch_load.py` plus defensive `_is_already_loaded` re-check in `process_batch` (2026-12-29)

- [x] **Add `.env.example` for local development** _(review §7.1)_
  - Created `.env.example` with all environment variables and their defaults

- [x] ~~**Refactor `refresh/bigquery_client.py` to class-based pattern**~~ _(resolved: refresh component removed)_

- [x] **Add exponential backoff to loading page polling** _(review §5.3)_
  - Both `loading.html` and `redirect.html` now use exponential backoff: 10s → 15s → 22s → 33s → ... capped at 60s
  - Retry count tracked via `_r` URL parameter

- [x] ~~**Investigate and fix upstream dedup in PiP inputs view**~~ _(review §2.5)_
  - Investigated: dedup guards against potential duplicates in `author_paper_bridge` (S2 data quality). Added explanatory comment. Root cause would require BQ data audit — defensive dedup is appropriate.

- [x] ~~**Extract long `/results` route handler into helpers**~~ _(review §2.4)_
  - Reviewed: handler is well-structured — data prep already extracted into `_prepare_pub_chart_data()` and `_prepare_temporal_chart_data()`. The route flow (validate → freshness → parallel reads → render) is linear and readable. Further extraction would add indirection without improving clarity.

- [x] ~~**Update docs to reflect 15-region deployment**~~ _(resolved: CLAUDE.md rewritten for S2 architecture)_

---

## Semantic Scholar Migration

Replace Google Scholar (scraped via `scholarly`) with Semantic Scholar **bulk datasets** (200M papers, 2.4B citations, 75M authors). This eliminates the entire crawling infrastructure, gives a stable data source (no more scraping/CAPTCHAs), and enables better percentile calculations with the full scholarly graph.

**Key findings from API evaluation:**
- S2 bulk datasets provide all needed data: h-index, citation counts, paper year, paper citations
- i10-index not in S2 directly, but trivially computed in BigQuery (`COUNTIF(citationcount >= 10)`)
- `cites_per_year` not available per-paper, but reconstructable by JOINing citations dataset with papers dataset and grouping by citing paper's year — actually better as a relational table than the current JSON blob
- 5-year metrics (`hindex5y`, `citedby5y`, `i10index5y`) dropped
- Datasets released weekly, ~300GB compressed total, license: ODC-BY (open)
- **API key required** for full dataset download (free, via [partner form](https://www.semanticscholar.org/product/api#Partner-Form))
- Estimated BigQuery cost: **~$2-5/month** (storage + queries)

**Architecture change:**
```
CURRENT: User request → Cloud Tasks → scholarly scrape (per author, 15 regions)
           → GCS → BigQuery → Cache → Frontend

NEW:     Weekly cron → Download S2 dataset diffs → GCS → BigQuery (bulk load)
           → Materialization → Cache → Frontend
         On-demand: S2 Author Search API for search only
```

### Phase 0: Prerequisites

- [x] **Apply for Semantic Scholar API key** via [partner form](https://www.semanticscholar.org/product/api#Partner-Form)
  - Key stored in Secret Manager: `projects/875626982900/secrets/s2-api-key`
  - Verified: datasets API works (papers: 60 files, citations: 358 files, authors: 30 files)
  - Verified: Graph API works (author search, paper lookup, citation pagination)
  - Note: Graph API citation endpoint caps at ~2,000 results per paper (misses older citations). Bulk dataset has no such limit — further validates the bulk approach.
- [x] **Validate S2 data coverage** for 10+ known authors
  - Compared 15 authors across Google Scholar and Semantic Scholar (sorted by GS h-index):

  | Author | GS h | S2 h | Δ | GS cites | S2 cites | Δ% | GS pubs | S2 pubs | Δ% | S2 ID |
  |--------|------|------|---|----------|----------|-----|---------|---------|-----|-------|
  | Ronald C Kessler | 348 | 235 | -113 | 599K | 300K | -50% | 2163 | 1113 | -49% | 2350669 |
  | JoAnn Manson | 326 | 263 | -63 | 498K | 267K | -46% | 2999 | 2218 | -26% | 3988124 |
  | Eric Lander | 314 | 290 | -24 | 671K | 537K | -20% | 1101 | 779 | -29% | 9311320 |
  | Frank B. Hu | 312 | 269 | -43 | 488K | 295K | -40% | 2525 | 1906 | -25% | 2242100447 |
  | Bert Vogelstein | 290 | 268 | -22 | 499K | 366K | -27% | 1307 | 859 | -34% | 1965563 |
  | Christopher Murray | 272 | 195 | -77 | 563K | 279K | -50% | 1427 | 627 | -56% | 145882172 |
  | John P.A. Ioannidis | 254 | 195 | -59 | 548K | 203K | -63% | 2783 | 1237 | -56% | 145441750 |
  | Mark Daly | 249 | 203 | -46 | 472K | 312K | -34% | 1317 | 786 | -40% | 144524355 |
  | Yoshua Bengio | 229 | 212 | -17 | 755K | 565K | -25% | 1346 | 812 | -40% | 1751762 |
  | Geoffrey Hinton | 182 | 162 | -20 | 756K | 578K | -24% | 668 | 467 | -30% | 1695689 |
  | Robert Tibshirani | 180 | 160 | -20 | 493K | 296K | -40% | 1069 | 687 | -36% | 1761784 |
  | Daniel Kahneman | 160 | 124 | -36 | 550K | 236K | -57% | 802 | 291 | -64% | 3683465 |
  | Ilya Sutskever | 101 | 75 | -26 | 627K | 512K | -18% | 181 | 164 | -9% | 1701686 |
  | Ross Girshick | 87 | 79 | -8 | 572K | 404K | -29% | 110 | 112 | +2% | 2983898 |
  | Kaiming He | 76 | 67 | -9 | 806K | 544K | -33% | 95 | 84 | -12% | 39353098 |
  | Panos Ipeirotis | 59 | 48 | -11 | 30K | 22K | -28% | 209 | 125 | -40% | 2942126 |

  **Findings:**
  - S2 consistently has **fewer citations (18-63% less)** and **fewer papers (9-64% less)** than Google Scholar
  - h-index is **10-30% lower** on S2 for most authors; more for medical/social science researchers (up to -113 for Kessler)
  - Medical/biomedical researchers show the **largest gap** (Kessler -50%, Murray -50%, Ioannidis -63%, Kahneman -57%) — GS indexes more clinical/grey literature
  - CS researchers show the **smallest gap** (Girshick +2% pubs, Sutskever -9% pubs, He -12% pubs)
  - **Author disambiguation is a real problem**: S2 fragments high-output authors across multiple profiles (Kahneman had 20+ profiles; Ioannidis had 13+). The correct main profile must be identified carefully.
  - Panos Ipeirotis also has a duplicate profile (id `11143475` with 12 papers vs main id `2942126` with 125)
  - **API rate limits are very aggressive**: ~1 req/30-60s effective rate for search endpoints, even with API key. Batch endpoints work better. This further validates the bulk dataset approach.
  - **Yearly citation reconstruction works**: tested on a 4,667-cite paper, 100% of citing papers had year data (though API caps at ~2000 results)
- [ ] **Validate faculty reference population coverage** _(deferred — clean cut to S2 planned instead of hybrid approach)_
  - Check how many of the ~15K faculty can be found in S2 via name/affiliation or ORCID/DBLP crosswalk

### Phase 1: Dataset ingestion pipeline ✓

Built `dataset_ingestion/` component (Cloud Run job):

- [x] **Download S2 datasets to GCS**
  - `s2_api_client.py`: Datasets API client (releases, file URLs, diffs)
  - `downloader.py`: Parallel streaming download from S2 S3 → GCS (4-8 workers)
  - Files stored at `gs://scholar_data_share/s2_datasets/{release_id}/{dataset}/`
- [x] **Load into BigQuery raw tables** (dataset: `s2_data`)
  - `s2_data.papers` (233M rows): corpusid, title, year, citationcount, authors (JSON), externalids (JSON), venue, publicationdate
  - `s2_data.citations` (5.6B rows): citationid, citingcorpusid, citedcorpusid, isinfluential
  - `s2_data.authors` (102M rows): authorid, name, affiliations (JSON), papercount, citationcount, hindex, externalids (JSON)
  - Nested fields use BigQuery JSON type for schema flexibility
- [x] **Create materialized derived tables**
  - `s2_data.paper_citations_by_year` (700M rows): citedcorpusid, citing_year, citation_count, influential_count — replaces `cites_per_year` JSON
  - `s2_data.author_paper_stats` (99.5M rows): authorid, total_publications, i10_index, total_citations, year_of_first_pub
- [x] **Initial data load completed** (release `2026-03-10`)
  - Authors: 30 files, ~2.5 min BQ load
  - Papers: 60 files, ~13 min BQ load
  - Citations: 358 files, ~38 min download + ~12 min BQ load
  - Derived tables: ~44s total materialization
- [x] **Build incremental update pipeline**
  - `diff_updater.py`: Downloads diff files, loads into temp tables, applies DELETE + MERGE
  - Falls back to full reload on diff failure
  - 11 tests for diff updater
- [x] **CI/CD: deploy as Cloud Run Job with weekly Cloud Scheduler**
  - `.github/workflows/deploy-dataset-ingestion.yml`: test → build → deploy Cloud Run Job → create scheduler
  - Weekly schedule: Mondays at 02:00 UTC
  - 4GB memory, 2 CPU, 4-hour timeout

### Phase 2: Adapt BigQuery statistics views

Rewrite the 8-level analytics DAG to query S2 tables instead of `author_latest`/`pub_latest`:

- [x] **Update Level 1 foundation views** (`base_author_publications`, `stats_publication_current`)
  - Source: `s2_data.papers` with authors array flattening for base_author_publications
  - `stats_publication_current` is now per-paper (no `scholar_id`) — author dimension comes from `base_author_publications`
  - `base_author_publications` uses `LAX_STRING(a.authorId)` as `scholar_id`, `CAST(corpusid AS STRING)` as `author_pub_id`
- [x] **Update temporal citation views** (`stats_publication_citations_temporal`)
  - Source: `s2_data.paper_citations_by_year` joined with `s2_data.papers` for pub_year
  - Year series generated via `GENERATE_ARRAY` for cited papers only
  - `scholar_id` removed (temporal citation data is per-paper, not per-author)
- [x] **Update author stats views** (`stats_author_current`)
  - Source: `s2_data.authors` + `s2_data.author_paper_stats`
  - Dropped: `hindex5y`, `citedby5y`, `i10index5y`, `email_domain` (not in S2)
  - `i10index` computed from paper data via `author_paper_stats`
- [x] **Update distribution tables** (`dist_*`)
  - `dist_publication_citations`: reads from `s2_data.papers` directly
  - `dist_author_metrics`: reads from `s2_data.authors` + `s2_data.author_paper_stats`, 5 metrics (was 8)
  - `dist_publication_citations_temporal`, `dist_author_metrics_temporal`, `dist_pip_auc_scores`, `dist_pip_auc_scores_temporal`: read from updated views (no direct changes needed)
- [x] **Update all downstream views** (ranked_*, PiP inputs, PiP scores, temporal)
  - `ranked_publication_current`: no `scholar_id` (per-paper only)
  - `stats_author_publication_pip_inputs_current`: joins `ranked_publication_current` with `base_author_publications` for author dimension
  - `ranked_author_current`: 5 percentile columns (was 8, dropped 5y metrics)
  - Coauthor network views updated to derive from shared papers in S2
  - Updated `materialize_stats.sql` and CI/CD workflows
- [x] **Validate PiP-AUC scores** — S2 views produce mathematically correct scores
  - Validation script: `scripts/validate_s2_pip_scores.py` (10 checks)
  - Re-materialized `dist_publication_citations` (74K → 135K rows, 76 years), `dist_author_metrics` (72K → 853K rows, 126 years 1901-2026, 5 metrics), and `dist_pip_auc_scores` with S2 data
  - **All 16 benchmark authors** produce valid PiP-AUC scores (range 0.984–0.999)
  - **Cross-view consistency**: manual trapezoidal AUC matches view output with 0.000000 difference for all 16 authors
  - **No duplicates** in PiP inputs, **no NULL/out-of-range** percentiles
  - **Publication count alignment**: PiP input counts match `stats_author_current` within 1-2% (small diffs from papers with 0 citations or pre-1950 publication years)
  - **Monotonicity**: higher PiP scores → higher percentiles confirmed in `dist_pip_auc_scores`
  - **Key finding**: PiP scores are very high (0.984–0.999) because the S2 population (99.5M authors) includes many with 1-2 papers. Any serious researcher scores near 1.0. **Phase 3 (benchmark populations) is essential** to restore meaningful differentiation.
  - **S2 data quality issue**: Frank B. Hu and JoAnn Manson have `year_of_first_pub=1912` due to spurious papers in S2 data; this places them in a tiny cohort. Consider adding a minimum year floor (e.g., 1950) or outlier detection in `author_paper_stats`.

### Phase 3: Multiple benchmark populations

- [x] **Add benchmark populations to distribution tables**
  - Added `benchmark` column to all 4 author-level dist tables:
    - `dist_author_metrics` — `all_authors` (full ~99.5M) + `active_authors` (hindex≥3, total_publications≥3)
    - `dist_pip_auc_scores` — same two benchmarks
    - `dist_author_metrics_temporal` — same, using current author state for membership
    - `dist_pip_auc_scores_temporal` — same
  - Updated all ranked views to filter by `benchmark = 'active_authors'`:
    - `ranked_author_current`, `ranked_author_pip_scores_current`
    - `ranked_author_metrics_temporal`, `ranked_author_pip_scores_temporal`
    - `stats_author_publication_pip_inputs_current` (PiP X-axis interpolation)
  - Updated `materialize_stats.sql` with benchmark-aware dist table generation
  - Publication citation dist tables (`dist_publication_citations`, `dist_publication_citations_temporal`) unchanged — per-paper, not per-author
  - CI/CD workflows unchanged — they reference SQL files by path
- [ ] **Create `benchmark_faculty` table**
  - Curated table of known faculty S2 author IDs with institution/department/group
- [ ] **Migrate faculty reference list**
  - Map ~15K faculty Google Scholar IDs → S2 author IDs via name + affiliation or ORCID/DBLP crosswalk

### Phase 4: Adapt author search + frontend

- [x] **Replace author search fallback** (`author_search/scholar_client.py` → `s2_client.py`)
  - Swapped `scholarly` library → S2 Graph API Author Search (`GET /graph/v1/author/search?query={name}`)
  - New `s2_client.py`: authenticated via S2 API key (env var or Secret Manager), returns normalized author dicts
  - Updated `search_service.py` to import `s2_client` instead of `scholar_client`
  - Removed `scholarly` + `httpx` dependencies; added `requests` + `google-cloud-secret-manager`
  - Updated CI/CD workflow (`deploy-author-search.yml`) to deploy `s2_client.py`
  - 11 new tests for S2 client, 4 updated search service tests (35 passing)
- [x] **Update frontend for S2 data**
  - Updated `SCHOLAR_ID_RE` to accept S2 numeric author IDs (1-20 chars)
  - Removed Google Scholar crawler enqueue — all data comes from S2 bulk datasets
  - `api_fetch_authors` now triggers cache population instead of crawling
  - Removed `id_type=s2` parameter handling (all authors are S2)
  - Updated flash messages and validation text
  - Default speed check author changed to S2 ID (`2942126`)
- [x] **Update cache layer for S2 data**
  - `get_author_pub_stats`: queries S2 `papers` table for title/venue/citations instead of GS `pub_latest`
  - `get_author_freshness`: single query to `stats_author_current` (removed GS raw table check)
  - `get_all_author_ids`: queries S2 `author_paper_stats` (active authors only)
  - Removed `author_has_raw_pubs`, `author_pubs_freshly_materialized`, `refresh_author_pubs` (GS-specific)
  - Simplified `_populate_author_profile` in `cache_service.py` (removed pub refresh logic)
- [x] **Remove Google Scholar-specific references**
  - `results.html`: removed "Google Scholar ID" label, "Last Fetched from Google Scholar", Refresh button, 5y metrics
  - `publications.html`: "Google Scholar ID" → "Author ID"
  - `redirect.html`: removed all "fetched from Google Scholar" text, simplified to S2 messaging
  - `help.html`: updated data source to Semantic Scholar dataset, updated refresh schedule
  - `health.html`: "Scholar ID" → "Author ID"
  - `loading.html`/`index.html`: removed `id_type` parameter passing
- [ ] **Add benchmark selector to profile pages**
  - Let users choose which reference population to view percentiles against

### Phase 5: Remove crawler infrastructure ✓

- [x] **Remove `crawler/` component** (Cloud Functions, scholarly, ScraperAPI, proxy rotation)
  - Deleted entire `crawler/` directory (8 source files + 53 tests)
  - Deleted `.github/workflows/deploy-crawler.yml`
- [x] **Remove Cloud Tasks queues** (process-authors, process-pubs, process-pub-priority)
  - Removed queue creation from `deploy-infrastructure.yml`
  - Added cleanup step to pause legacy queues on next deploy
- [x] **Remove `refresh/` component** (replaced by weekly bulk dataset refresh)
  - Deleted entire `refresh/` directory (5 source files + 76 tests)
  - Deleted `.github/workflows/deploy-refresh.yml`
  - Removed refresh scheduler jobs (v3-refresh-stale-authors, v3-refresh-error-authors, v3-expand-coauthors)
  - Added cleanup step to delete legacy scheduler jobs on next deploy
- [x] **Remove region rotation / health scoring** (no longer scraping)
  - Deleted entire `region_health/` directory (4 source files + 3 test files)
  - Removed region health scorer background thread from `frontend/app.py`
  - Removed `frontend/health_service.py` (depended on region_health + GS-specific BQ queries)
- [x] **Consolidate CI/CD** (remove multi-region function deployment)
  - Removed crawler + refresh deployment workflows
  - Simplified `deploy-infrastructure.yml` to only manage cache queues
- [x] **Update CLAUDE.md** architecture docs
  - Rewrote to describe S2-only architecture, data flow, and infrastructure
- [x] **Clean up frontend references**
  - Removed refresh API endpoints (`/api/refresh_stale_authors`, `/api/add_coauthors`)
  - Removed `_call_refresh_function` helper
  - Removed crawler config (CRAWL_FUNCTION_URL, REFRESH_FUNCTIONS_BASE, etc.)
  - Removed `enqueue_author_crawl` from queue_client
  - Removed region_health imports from config.py
  - Updated Dockerfile to not copy crawler/refresh/region_health
- [x] **Replace author search S2 API with local BigQuery search**
  - Removed `s2_client.py` (S2 Graph API dependency)
  - Added `search_s2_universe()` to BigQuery client — searches full `s2_data.authors` table (102M)
  - Updated search service: "search beyond" now queries local BQ instead of external API
  - Removed `requests` and `google-cloud-secret-manager` dependencies from author_search
- [x] **Add cache purge endpoint** for legacy Google Scholar entries
  - Added `POST /admin/purge_legacy` endpoint to cache_layer
  - Scans all author-keyed cache collections, deletes entries with non-numeric (GS) IDs

### Open questions

- **Coverage gap**: S2 has 200M papers but covers 18-63% fewer citations than Google Scholar. Known and accepted.
- **Author disambiguation**: S2 may split/merge authors differently than Google Scholar. Main profile must be identified carefully.
- **URL backwards compatibility**: Legacy Google Scholar ID URLs will return "not found" since we only accept S2 numeric IDs now.
- **S2 data quality**: Some authors have spurious early publication years (e.g., 1912). Consider minimum year floor.

---

## Materialize Full BigQuery DAG

Replace all live views with pre-computed tables, refreshed monthly after S2 ingestion. Data is static between bulk loads — live views waste compute on every query.

### Motivation

**Current state:** Three separate schedules:
- Weekly (Mon 02:00): S2 ingestion → raw + derived tables
- Quarterly (Jan/Apr/Jul/Oct): 6 distribution tables (`dist_*`)
- Daily (06:00): 4 snapshot tables (`ranked_*_table`)

Per-author cache-miss queries hit live views that chain up to 8 levels deep. Each query re-computes joins and lookups that produce the same result until the next load.

**Target state:** One monthly pipeline materializes the entire DAG after ingestion. All app queries hit pre-computed clustered tables. No live views in the query path.

### Ingestion Cadence: Monthly vs Weekly

S2 releases weekly diffs, but we don't need weekly freshness. Citation percentiles shift slowly — most authors' metrics barely change week-to-week. Monthly ingestion + materialization is sufficient and reduces costs.

| Cadence | Ingestion Cost | Materialization Cost | Data Freshness | Recommendation |
|---------|---------------|---------------------|----------------|----------------|
| Weekly | ~$5–15/run, $20–60/mo | ~$10–30/run, $40–120/mo | ≤7 days stale | Overkill for most use cases |
| Monthly | ~$5–15/run, $5–15/mo | ~$10–30/run, $10–30/mo | ≤30 days stale | **Recommended** — good tradeoff |
| Quarterly | Cheapest | Cheapest | ≤90 days stale | Too stale for newly published papers |

**Done:** Changed Cloud Scheduler from `0 2 * * 1` (weekly Monday) to `0 2 1 * *` (1st of each month). Scheduler renamed from `s2-weekly-ingestion` to `s2-monthly-ingestion`.

### Complete DAG — Materialization Order

Each level depends on the previous. Steps within a level can run in parallel.

#### Step 1: Level 1 — Foundation (parallel, independent)

| Table | Clustering | Est. Size | Source |
|-------|-----------|-----------|--------|
| `base_author_publications_table` | `scholar_id` | ~3 GB | `s2_data.author_paper_bridge` |
| `stats_publication_current_table` | `author_pub_id, pub_year` | ~8 GB | `s2_data.papers` |
| `stats_author_current_table` | `scholar_id, year_of_first_pub` | ~4 GB | `s2_data.authors` + `author_paper_stats` |
| `dist_publication_citations` | `pub_year` | ~5 MB | `s2_data.papers` (APPROX_QUANTILES) |
| `dist_author_metrics` | `benchmark, year_of_first_pub, metric_name` | ~30 MB | `s2_data.authors` + `author_paper_stats` (APPROX_QUANTILES) |

#### Step 2: Level 2 — Temporal foundation + first ranked (depends on Step 1)

| Table | Clustering | Partitioning | Est. Size | Source |
|-------|-----------|-------------|-----------|--------|
| `stats_publication_citations_temporal_table` | `author_pub_id, pub_year, citation_year` | — | ~50–100 GB ⚠️ | `GENERATE_ARRAY` cross join, ~30 rows/paper × 100M papers |
| `ranked_publication_current_table` | `author_pub_id, pub_year` | — | ~8 GB | `stats_publication_current` + `dist_publication_citations` |
| `intermediate_author_publication_state_temporal_table` | `scholar_id, author_pub_id, state_year` | INT64 range on `state_year` | ~100–200 GB ⚠️ | Join of bridge × temporal citations |
| `dist_publication_citations_temporal` | `metric_name, pub_year` | — | ~2–5 GB | `stats_publication_citations_temporal` (APPROX_QUANTILES) |

#### Step 3: Level 3 — Metrics + PiP inputs + ranked (depends on Steps 1–2)

| Table | Clustering | Partitioning | Est. Size | Source |
|-------|-----------|-------------|-----------|--------|
| `stats_author_metrics_temporal_table` | `scholar_id, state_year` | INT64 range on `state_year` | ~10–30 GB | `intermediate_author_publication_state_temporal` aggregation |
| `stats_author_publication_pip_inputs_current_table` | `scholar_id` | — | ~3–5 GB | One row per author×pub with percentiles |
| `ranked_author_current_table` | `scholar_id, year_of_first_pub` | — | ~5 GB | `stats_author_current` + `dist_author_metrics` |
| `ranked_publication_citations_temporal_table` | `author_pub_id, pub_year, citation_year` | — | ~60–120 GB ⚠️ | `stats_publication_citations_temporal` + 4 percentile cols |

#### Step 4: Level 4 — PiP scores + distributions (depends on Steps 1–3)

| Table | Clustering | Est. Size | Source |
|-------|-----------|-----------|--------|
| `stats_author_pip_scores_current_table` | `scholar_id, year_of_first_pub` | ~1 GB | Step-form AUC from PiP inputs (trapezoidal before 2026-11-04) |
| `dist_pip_auc_scores` | `benchmark, year_of_first_pub` | ~10 MB | APPROX_QUANTILES from `ranked_author_pip_scores_current_table` |
| `dist_author_metrics_temporal` | `benchmark, year_of_first_pub, state_year, metric_name` | ~50–200 MB | APPROX_QUANTILES from `stats_author_metrics_temporal_table` |

#### Step 5: Level 5 — Ranked PiP + temporal ranked (depends on Steps 1–4)

| Table | Clustering | Partitioning | Est. Size | Source |
|-------|-----------|-------------|-----------|--------|
| `ranked_author_pip_scores_current_table` | `scholar_id` | — | ~1 GB | `stats_author_pip_scores_current` + `dist_pip_auc_scores` |
| `ranked_author_metrics_temporal_table` | `scholar_id, state_year` | — | ~10–30 GB | `stats_author_metrics_temporal` + `dist_author_metrics_temporal` |
| `stats_author_pip_scores_temporal_table` | `scholar_id, state_year` | INT64 on `state_year` | ~5–15 GB | Most expensive computation in system |

#### Step 6: Level 6 — Temporal PiP distribution (depends on Step 5)

| Table | Clustering | Est. Size | Source |
|-------|-----------|-----------|--------|
| `dist_pip_auc_scores_temporal` | `benchmark, year_of_first_pub, state_year` | ~50–200 MB | APPROX_QUANTILES from `ranked_author_pip_scores_temporal_table` |

#### Step 7: Level 7 — Temporal PiP ranked (depends on Steps 5–6)

| Table | Clustering | Est. Size | Source |
|-------|-----------|-----------|--------|
| `ranked_author_pip_scores_temporal_table` | `scholar_id, state_year` | ~5–15 GB | `stats_author_pip_scores_temporal` + `dist_pip_auc_scores_temporal` |

### Benchmark Strategy

**Decision:** Materialize ranked tables with `active_authors` benchmark only (the production default). Keep both benchmarks in the 6 small dist tables (~300 MB total).

Rationale:
- Doubling the large temporal tables (50–200 GB) for `all_authors` is wasteful — no user currently needs it
- Adding `benchmark_faculty` later would triple storage
- Users wanting a different benchmark can query the view (fallback path) or we add benchmark-specific tables on demand

**Future:** When `benchmark_faculty` is added, create a small `dist_author_metrics_faculty` table and a `ranked_author_current_faculty_table`. The dist table is tiny; the ranked table is one snapshot. No need to duplicate all temporal tables.

### Unified Monthly Pipeline

Replace three schedules (weekly ingestion + quarterly distributions + daily snapshots) with one monthly pipeline:

**`.github/workflows/bigquery-materialize-all.yml`**
- **Schedule:** 1st of each month, 08:00 UTC (6h after ingestion starts at 02:00)
- **Preflight:** Query `s2_data.release_log` to verify latest ingestion succeeded
- **Abort** if no successful ingestion since last month
- **Steps:** Run Steps 1–7 above in sequence (parallel within each step)
- **Estimated runtime:** 3–5 hours total (temporal tables dominate)

**Trigger options:**
- (A) Cron schedule at 08:00 UTC on the 1st — simple, add preflight check ← recommended
- (B) `repository_dispatch` from ingestion Cloud Run Job — tighter coupling
- (C) `workflow_run` trigger after `deploy-dataset-ingestion.yml` — GitHub-native chaining

**GitHub Actions timeout:** 6h per job. If the pipeline exceeds this, split into two chained workflows (Steps 1–4 and Steps 5–7) using `workflow_run` triggers.

### App Changes

#### `cache_layer/bigquery_client.py` — switch view → table references

| Method | Current (view) | New (table) |
|--------|---------------|-------------|
| `get_author_pub_stats()` | `stats_author_publication_pip_inputs_current` | `stats_author_publication_pip_inputs_current_table` |
| `get_author_stats()` | `ranked_author_current`, `ranked_author_pip_scores_current` | `ranked_author_current_table`, `ranked_author_pip_scores_current_table` |
| `get_publication_stats()` | `ranked_publication_citations_temporal` | `ranked_publication_citations_temporal_table` |
| `get_author_temporal_stats()` | `ranked_author_metrics_temporal` | `ranked_author_metrics_temporal_table` |
| `get_author_freshness()` | `stats_author_current` | `stats_author_current_table` |

**Migration:** Add `USE_MATERIALIZED_TABLES` config flag. Deploy with `False`, materialize all tables, verify, flip to `True`.

#### CI/CD — delete old, create new

- **Delete:** `bigquery-materialize.yml` (daily snapshots)
- **Delete:** `bigquery-materialize-distributions.yml` (quarterly distributions)
- **Create:** `bigquery-materialize-all.yml` (unified weekly pipeline)
- **Keep:** `bigquery-views.yml` (views still useful for development/debugging)

### Storage and Cost Estimates

| Category | Estimated Size | Monthly Storage ($0.02/GB) |
|----------|---------------|---------------------------|
| Foundation tables (Step 1) | ~15 GB | $0.30 |
| Temporal citation tables (Steps 2–3) | ~150–300 GB ⚠️ | $3.00–6.00 |
| Author metric tables (Steps 3–5) | ~30–80 GB | $0.60–1.60 |
| PiP tables (Steps 4–7) | ~10–30 GB | $0.20–0.60 |
| Distribution tables (Steps 1–6) | ~8 GB | $0.16 |
| **Total** | **~215–435 GB** | **$4.30–8.70/mo** |

**Compute cost for monthly materialization:** On-demand BigQuery at $6.25/TB scanned → ~$10–30 per monthly run. Combined with monthly ingestion (~$5–15), total compute: **~$15–45/month**. Much cheaper than the previous weekly+quarterly+daily regime.

### Caveats to Investigate

1. **⚠️ `stats_publication_citations_temporal` size**: `GENERATE_ARRAY(pub_year, current_year)` creates ~30 rows per paper. With 100M+ cited papers → 3B+ rows, 50–100 GB. **Action:** Run `SELECT COUNT(*) FROM statistics.stats_publication_citations_temporal` to get actual count before committing. Consider materializing only papers with >0 citations and capping year range.

2. **⚠️ `intermediate_author_publication_state_temporal` size**: Joins 600M author-paper rows with temporal citation data. Could be 5–10B rows, 100–200 GB. **Action:** Estimate actual size. Consider whether this intermediate table is needed, or if `stats_author_metrics_temporal` can be computed directly from the source tables without materializing the intermediate.

3. **⚠️ `ranked_publication_citations_temporal` duplicates data**: Same rows as `stats_publication_citations_temporal` plus 4 percentile columns. **Optimization:** Merge into a single table that includes both raw metrics and percentiles, avoiding double storage. The SQL would inline the percentile lookups during materialization.

4. **GitHub Actions 6h timeout**: Steps 2–3 (temporal tables) are the bottleneck. If individual steps exceed 6h, move to BigQuery scheduled queries or Cloud Run Jobs instead of GitHub Actions steps.

5. **Atomic table replacement**: `CREATE OR REPLACE TABLE` briefly drops the old table. During this window, queries fail. **Options:**
   - (A) Write to `*_table_staging`, then rename (BigQuery supports `ALTER TABLE RENAME`) ← safest
   - (B) Rely on Firestore cache to absorb the brief unavailability ← simpler
   - **Action:** Test if `ALTER TABLE ... RENAME TO` works across same dataset. If not, use option B.

6. **Coauthor network tables**: `coauthor_network` view does a self-join of all paper authors → potentially billions of rows. `coauthors_to_add` is diagnostic. Neither is queried by the app. **Decision:** Do NOT materialize. Keep as views unless a feature needs them.

7. **Dist tables reading from pre-computed tables**: Currently `dist_pip_auc_scores` and `dist_pip_auc_scores_temporal` read from the daily-snapshot `ranked_*_table`. In the new pipeline, these snapshots are computed in Step 5, and the dist tables in Steps 4/6. **Circular dependency?** No — `dist_pip_auc_scores` reads from the Step 5 output of the *previous* week's run. The first full run needs the existing tables to bootstrap. Document this bootstrap requirement.

8. **View-to-table references during materialization**: The materialization pipeline runs `CREATE TABLE AS SELECT * FROM <view>`. The views reference other views, which cascade through the chain. For Steps 2+, if a view references a table that was just replaced in Step 1, it reads the new data — correct. But views referencing other views still do live computation during materialization. **Optimization:** Modify downstream view SQL to reference `*_table` names instead of view names, so materialization reads from tables (faster). **Tradeoff:** More SQL changes but faster pipeline.

9. **Incremental materialization**: Currently, every table is fully replaced weekly. For tables that are 100+ GB, this is expensive. BigQuery `MERGE` statements could incrementally update only rows affected by the weekly diff (new/changed papers and authors). **Action:** Investigate after the full materialization works. The weekly diff from `dataset_ingestion/diff_updater.py` identifies changed `corpusid`s and `authorid`s — these could drive incremental updates.

10. **Monitoring and staleness alerts**: Add a final pipeline step that writes success/failure to `s2_data.release_log` or a new `materialization_log` table. Add a Cloud Monitoring alert if materialized tables are >8 days old.

### Implementation Phases

**Phase 1: Foundation** ✓
- [x] Created `dataset_ingestion/materialize_tables.py` with all 7 DAG levels
  - Reads existing SQL view files from `bigquery/statistics/`
  - Converts `CREATE VIEW` to `CREATE TABLE` with clustering
  - Executes in strict topological order (Levels 1-7)
  - 21 tables total: 6 dist tables + 15 stats/ranked tables
- [x] Integrated into ingestion pipeline (`main.py`) — runs after derived tables
- [x] 21 new tests in `dataset_ingestion/tests/test_materialize_tables.py`

**Phase 2: App Migration** ✓
- [x] Added `USE_MATERIALIZED_TABLES` config flag to `cache_layer/config.py` (default: `true`)
  - `bq_view()` auto-maps view names to `_table` names when flag is `True`
  - Mapping covers all views referenced by `bigquery_client.py`
- [x] No changes needed to `bigquery_client.py` — the config layer handles the mapping

**Phase 3: CI/CD Consolidation** ✓
- [x] Changed ingestion Cloud Scheduler from weekly (`0 2 * * 1`) to monthly (`0 2 1 * *`)
  - Renamed scheduler to `s2-monthly-ingestion`
  - Added cleanup step to delete legacy `s2-weekly-ingestion`
  - Increased Cloud Run Job timeout from 4h to 8h for materialization
- [x] Created `.github/workflows/bigquery-materialize-all.yml` (safety net workflow)
  - Runs monthly at 08:00 UTC as fallback
  - Preflight check verifies recent successful ingestion
  - Can be triggered manually via workflow_dispatch
- [x] Deleted `bigquery-materialize.yml` (daily snapshots) and `bigquery-materialize-distributions.yml` (quarterly distributions)
- [x] Updated CLAUDE.md with new schedule and architecture

**Phase 4: Optimization (ongoing)**
- [x] Run first full materialization and verify row counts/storage
  - Materialization ran successfully Apr 2-3, 2026 — all 21 tables populated
  - Total storage: 708 GB in `statistics` dataset (dominated by `intermediate_author_publication_state_temporal_table` at 270 GB and `ranked_publication_citations_temporal_table` at 152 GB)
- [x] Fix `USE_MATERIALIZED_TABLES` default — was `false`, causing cache-miss queries to hit live views at $128/day. Changed default to `true` and set explicitly in Cloud Run deploy.
- [x] Delete legacy scheduler jobs (`refresh-authors`, `batch-load-gcs-to-bq`, `add_authors`, `v3-populate-recent-authors`) — all removed, only `s2-monthly-ingestion` remains
- [x] Set up billing export access (`ipeirotis-hrd.billing` dataset) for cost monitoring
- [x] Grant `bigquery.resourceViewer` and `cloudscheduler.admin` roles for operational monitoring
- [ ] Merge redundant temporal tables (stats + ranked into single table) — would save ~141 GB (~$2.83/mo)
- [ ] Add INT64 range partitioning to large temporal tables
- [ ] Investigate incremental materialization via `MERGE`
- [ ] Monitor costs and adjust clustering

---

## Future Features

- [x] **REST API for authors, publications, and stats** _(from #28)_
  - JSON API endpoints added: `/api/author/<id>/data`, `/api/publication/<id>/data`
  - Serves structured JSON for programmatic access alongside HTML routes

- [x] **Migrate frontend to API + client-side JS** _(from #6)_
  - Replaced matplotlib server-side rendering with Plotly.js client-side charts (`static/js/charts.js`)
  - Server passes structured JSON data to Jinja templates; Plotly renders interactively in the browser
  - `visualization.py` removed entirely

- [ ] **Field-specific benchmarks** _(from #12)_
  - Allow users to compare against their field (business, CS, biology, etc.)
  - Show number of people included per field, field-specific percentiles

- [ ] **Crossref integration for publication metadata** _(from #20)_
  - Query Crossref to find DOIs and enriched metadata for publications in our dataset
  - Colab notebook exists: https://colab.research.google.com/drive/14WhIOthRkVMWp0r3O86PYVHTQ0CuipeT
  - Consider bulk importing the 120M entries dataset (publications until 2020)

- [ ] **Author comparison feature**
  - Side-by-side PiP-AUC and percentile plots for multiple authors

---

## Site review of 2026-12-17 (external UX critique)

- [x] **Cached profiles are served at once** (branch `claude/dazzling-ride-05uaw9`). The reported "outage" was the
  daily percentile rebuild (05:47 UTC) deleting every author's cached documents, so the first visitor to each profile
  each day got the "Author Data Processing" page, which waited 10 s before reloading although the cache layer needs
  0.3 to 3 s. The queue was healthy throughout. Now the rebuild deletes only the freshness document; the frontend
  serves the stored profile with a "being updated" note and enqueues a refresh in the background; the waiting page
  (authors never cached) polls `/api/author/<id>/status` and carries `noindex`.
- [x] **Navigation and rebuild link**: "Health" is out of the navbar; "Recalculate" is a button (it always sent a
  POST), capped at 10 IDs a request, one refresh per author per 5 minutes per instance.
- [x] **Homepage**: plain-language description under the title, "Career start" column, sortable table headers,
  recent authors no longer repeat the featured ones and take their scores from the same daily rebuild, tables without
  the purple header bars.
- [x] **Layout and contrast**: no outer page margin, footer at the bottom of short pages, muted text / navbar
  subtitle / teal links at 4.5:1 or better, tabular numerals.
- [x] **Results page**: the formal definition and the τ presets are in a collapsed block under one plain sentence;
  "Copy link" and "Copy citation" buttons.
- [x] **Search page** (`/search?q=`): Enter on the homepage opens the full list of matches as a page; the paid Google
  Scholar lookup runs only on a POST from that page.
- [x] **/data**: file size, row count and snapshot date read from the public file, column dictionary, BibTeX.
- [x] **Public CSV regenerated, and rewritten weekly** (2026-12-17). `gs://scholar_data_share/all_authors_stats.csv`
  was a one-off of 2026-11-05 (16,215 rows, 24 columns, no `pip_score`). `gs_crawler/export.py` now writes it from
  `ranked_author_current` and `ranked_author_pip_scores_current`: 17,648 authors, 23 columns. Added `pip_score` and
  `pip_score_percentile`; dropped the three `*5y_percentile` columns, which the GS views fill with a constant 0.0.
  441 authors of the November file are gone, all of them retired profiles. The weekly materialize run rewrites the
  file (after the percentile rebuild; the daily run does not), `CRAWL_MODE=export` does it alone, and a result under
  `EXPORT_MIN_ROWS` (10,000) is not published. Each replaced file is kept under `archive/`, named by the day it was
  written: `archive/all_authors_stats.2026-11-05.csv` is the copy that matches the paper's November crawl.
  The first scheduled rewrite needs the gs-crawler deploy.
- [x] **Compare with another scholar** on the results page (2026-12-29): `GET /api/author/<id>/standing`, `?compare=` URL parameter, typeahead picker, and burnt-orange second standing curve + live `PiP(τ)` legend overlay in `paper_explorer.js` and `results.html`.
- [x] **Contact address** (2026-12-29): standardized on `panos@nyu.edu` in both footer (`base.html`) and help page (`help.html`), enforced by `test_contact_email_is_consistent_across_footer_and_help`.
- [x] **/admin/health** (2026-12-30, redirected from `/health-dashboard`): ops-only admin status page (Cloud Tasks queues, pipeline rebuild timestamps, unresolved failures) with shared admin nav across `/admin/health`, `/admin/failures`, and `/admin/query-log` while `/data` owns public dataset & freshness stats.
- [x] **Mobile chart** (2026-12-29): widened narrow standing-chart left margin (`l: 60`, `standoff: 6`) and wrapped the desktop y-axis title onto two lines (`l: 76`) so the y-axis title is never clipped at 375 px or on desktop while keeping `automargin: false` for jitter-free τ slider drags.

---

## Product UX & Benchmarking — from [UX recommendations](docs/product_ux_benchmark_recommendations.md)

The product doc proposes reframing PiP Score from a "ranking" tool into a confidence-aware, cohort-based decision-support product. Items below are roughly ordered by the doc's recommended priority. Most require both frontend work and new analytics in the cache layer.

### Top priority (doc §"Recommended immediate priority order")

- [x] **Confidence & uncertainty UX layer** _(2026-12-30; doc §1, §6, §8)_
  - Per-profile **High / Medium / Low confidence** badge (`frontend/formatting.py:build_confidence`) driven by benchmark eligibility, publication sample size, career-start cohort & excluded stray works, snapshot freshness, verified email domain, title/venue completeness, and field peer cohort size.
  - Shared collapsible **"How this score is computed & data caveats"** panel (`_confidence_panel.html`) on `/results` and `/field` listing every check transparently alongside a plain-language 4-step methodology breakdown.

- [ ] **Cohort-first comparison workflow** _(doc §3)_
  - Expose 3 cohort modes prominently: **career age**, **field**, **institution type**.
  - Let users choose "Who am I compared to?" before seeing scores.
  - Label every benchmark output as "relative to selected cohort."
  - Depends on `benchmark_faculty` + field-specific benchmarks (see Semantic Scholar Migration Phase 3).

- [ ] **Multi-dimensional benchmark scorecard** _(doc §5)_
  - Replace the single PiP-AUC scalar with a 4-part scorecard:
    1. **Impact Quality** — citation percentile quality of papers (field-year normalized)
    2. **Productivity Efficiency** — output adjusted by career age + field norms
    3. **Consistency** — fraction of years with above-median impact
    4. **Momentum** — recent slope vs prior baseline
  - Derive an overall tier + a **style label** (e.g., "High-peak selective", "Consistent builder", "Rapid riser").
  - Requires new SQL in `bigquery/statistics/` and new cache-layer query methods.

- [ ] **Profile Claim & Correction user loop** _(doc §2)_
  - "Is this your profile?" claim flow.
  - Quick actions: remove wrong publication, mark missing publication, merge/split identities.
  - "User-verified" badge for corrected profiles.
  - New Firestore collection for user-submitted corrections + moderation workflow.

- [ ] **Decision-mode summaries** _(doc §7)_
  - Use-case selector: **Hiring / Grants / Self / Department**.
  - Each mode surfaces different dimensions (e.g., momentum for hiring, consistency for grants).
  - Exportable summary cards for committee packets (PDF or print-friendly view).

### Secondary priority

- [ ] **Trajectory-first default profile view** _(doc §4)_
  - Default view = 3-year and 5-year trend cards (momentum, consistency, volatility).
  - "Career phase lens" (early / mid / late) to mitigate seniority bias.
  - Much of the underlying data already exists in `ranked_author_metrics_temporal_table`.

- [x] **Fairness / "How this score is computed" panel** _(2026-12-30; doc §6)_
  - Plain-language bullets explaining citation percentiles, 40-threshold peer standing, PiP ($\tau=0.50$), and field benchmarks in `_confidence_panel.html`.
  - Per-author "Profile data quality" caveats (snapshot age, missing titles/venues, unverified email, stray pre-career works, cohort size).

- [ ] **"Benchmark alternatives" cross-check panel** _(doc §9)_
  - Inline links to Google Scholar / ORCID / personal website for triangulation.
  - Solicit user-reported discrepancies, feeding into the profile quality score.

- [ ] **Guided narrative profile views** _(doc §10)_
  - Per-author narrative sections: **Strengths**, **Watch-outs**, **Most similar researchers**, **Next-step suggestion**.
  - "Similar researchers" needs a new nearest-neighbor query over the PiP dimensions.

- [ ] **Homepage messaging revision** _(doc §12)_
  - Reframe the tagline from "we rank researchers" → "fair, confidence-aware research impact comparisons."
  - Update `frontend/templates/index.html` hero copy + meta description.

### Product experiments to run (doc §11)

- [ ] **A/B test: Confidence Meter** — metric: reduction in "data looks wrong" feedback.
- [ ] **A/B test: Cohort selector default** — metric: session depth + profile saves.
- [ ] **A/B test: Trajectory-first profile** — metric: return usage by evaluators.
- [ ] **A/B test: 4-part scorecard vs single score** — metric: perceived fairness + recommendation likelihood.

---

_Last updated: 2026-04-11 (added Product UX & Benchmarking section from `docs/product_ux_benchmark_recommendations.md`; added audit §2/§6/§7 items from `docs/codebase_audit_2026-03-24.md`; added outstanding testing-gap items from `docs/codebase-review.md` §6)_
