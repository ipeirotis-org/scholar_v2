-- Within-field publication citation class cutoffs per (field_group, pub_year).
--
-- For each of the 11 field groups and each publication year, stores the 39 exact
-- citation count cutoffs separating the 40 citation-percentile classes
-- b = 0..39 (matching LEAST(39, FLOOR(40 * within_field_cdf))). A cited paper
-- with num_citations maps directly to its within-field class via
--   RANGE_BUCKET(num_citations, cutoffs)
-- in O(log 39) without scanning per-paper distributions at query time.
--
-- Reference population: cited works of profiled authors in that field group
-- crawled within the last 365 days (matching dist_publication_citations).
-- When a (field_group, pub_year) cell has fewer than 30 cited works (e.g.,
-- very early years in smaller fields), falls back to the all-field cutoffs
-- from dist_publication_citations for that pub_year.
--
-- PREREQUISITE: author_fields, stats_publication_current, and
-- dist_publication_citations must exist.
-- Rebuilt weekly by gs_crawler (CRAWL_MODE=materialize).

CREATE OR REPLACE TABLE `scholar-version2.gs_statistics.dist_publication_citations_field`
CLUSTER BY field_group, pub_year
AS
WITH
  AllFieldCutoffs AS (
    SELECT
      pub_year,
      ARRAY_AGG(cutoff ORDER BY k) AS cutoffs
    FROM (
      SELECT
        d.pub_year,
        k,
        MIN(IF(CAST(FLOOR(d.num_citations_percentile * 40) AS INT64) >= k, d.num_citations, NULL)) AS cutoff
      FROM `scholar-version2.gs_statistics.dist_publication_citations` d,
           UNNEST(GENERATE_ARRAY(1, 39)) AS k
      GROUP BY d.pub_year, k
    )
    GROUP BY pub_year
  ),
  FieldPubCounts AS (
    SELECT
      f.field_group,
      p.pub_year,
      p.num_citations,
      COUNT(*) AS n
    FROM `scholar-version2.gs_statistics.stats_publication_current` p
    JOIN `scholar-version2.gs_statistics.author_fields` f USING (scholar_id)
    -- Restrict reference distribution to profiles crawled in the last 12 months.
    WHERE p.last_updated >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 365 DAY)
    GROUP BY f.field_group, p.pub_year, p.num_citations
  ),
  FieldPubCdf AS (
    SELECT
      field_group,
      pub_year,
      num_citations,
      SUM(n) OVER (PARTITION BY field_group, pub_year ORDER BY num_citations)
        / SUM(n) OVER (PARTITION BY field_group, pub_year) AS cdf,
      SUM(n) OVER (PARTITION BY field_group, pub_year) AS pub_count
    FROM FieldPubCounts
  ),
  FieldCutoffsRaw AS (
    SELECT
      field_group,
      pub_year,
      ANY_VALUE(pub_count) AS pub_count,
      ARRAY_AGG(cutoff ORDER BY k) AS cutoffs
    FROM (
      SELECT
        field_group,
        pub_year,
        ANY_VALUE(pub_count) AS pub_count,
        k,
        MIN(IF(CAST(FLOOR(cdf * 40) AS INT64) >= k, num_citations, NULL)) AS cutoff
      FROM FieldPubCdf,
           UNNEST(GENERATE_ARRAY(1, 39)) AS k
      GROUP BY field_group, pub_year, k
    )
    GROUP BY field_group, pub_year
  ),
  FieldGroups AS (
    SELECT DISTINCT field_group
    FROM `scholar-version2.gs_statistics.author_fields`
  )
SELECT
  g.field_group,
  a.pub_year,
  COALESCE(f.pub_count, 0) AS pub_count,
  COALESCE(f.pub_count, 0) < 30 AS used_fallback,
  IF(COALESCE(f.pub_count, 0) >= 30, f.cutoffs, a.cutoffs) AS cutoffs
FROM FieldGroups g
CROSS JOIN AllFieldCutoffs a
LEFT JOIN FieldCutoffsRaw f
  ON f.field_group = g.field_group
 AND f.pub_year = a.pub_year;
