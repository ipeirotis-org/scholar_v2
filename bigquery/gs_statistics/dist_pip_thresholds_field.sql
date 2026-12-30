-- Within-field peer publication-count distributions across 40 citation-percentile
-- thresholds, for field-normalized PiP scores and standing curves.
--
-- Mirrors dist_pip_thresholds.sql with dual-axis field normalization:
--   1. Y-axis (citation impact): each cited paper is placed into its within-field
--      class b = RANGE_BUCKET(num_citations, cutoffs) from
--      dist_publication_citations_field.
--   2. X-axis (volume at each threshold j = 0..39): active peers in the same
--      field_group whose career started within +/- half_width years (adaptive
--      window [2, 3, 4, 5, 7, 10] widened until >= 100 peers, matching
--      dist_pip_auc_scores_field).
--
-- Pre-aggregating to one row per (field_group, year_of_first_pub, j) (~33K rows)
-- lets ranked_author_pip_scores_current compute any author's field-normalized
-- standing curve g^(F)(theta_j) across all 11 fields in O(log K) via mid-rank
-- RANGE_BUCKET lookups, with zero cross-author scanning at query time.
--
-- PREREQUISITE: author_fields, stats_author_current, stats_publication_current,
-- and dist_publication_citations_field must exist.
-- Rebuilt weekly by gs_crawler (CRAWL_MODE=materialize).

CREATE OR REPLACE TABLE `scholar-version2.gs_statistics.dist_pip_thresholds_field`
CLUSTER BY field_group, year_of_first_pub, j
AS
WITH
  ActivePeers AS (
    SELECT s.scholar_id, s.year_of_first_pub, f.field_group
    FROM `scholar-version2.gs_statistics.stats_author_current` s
    JOIN `scholar-version2.gs_statistics.author_fields` f USING (scholar_id)
    WHERE s.hindex >= 3
      AND s.total_publications_with_citations >= 3
      AND s.year_of_first_pub IS NOT NULL
      -- Restrict reference population to profiles crawled in the last 12 months.
      AND s.last_updated >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 365 DAY)
  ),
  PeerYearCounts AS (
    SELECT field_group, year_of_first_pub, COUNT(*) AS n
    FROM ActivePeers
    GROUP BY field_group, year_of_first_pub
  ),
  -- Cover every career-start year any profiled author has so non-benchmark
  -- authors still match their adaptive window.
  Cohorts AS (
    SELECT g.field_group, y AS year_of_first_pub
    FROM (SELECT DISTINCT field_group FROM ActivePeers) g,
         (SELECT MIN(year_of_first_pub) AS lo, MAX(year_of_first_pub) AS hi
          FROM `scholar-version2.gs_statistics.stats_author_current`
          WHERE year_of_first_pub IS NOT NULL) r,
         UNNEST(GENERATE_ARRAY(r.lo, r.hi)) AS y
  ),
  Chosen AS (
    SELECT
      field_group,
      year_of_first_pub,
      ARRAY_AGG(half_width ORDER BY n >= 100 DESC, IF(n >= 100, half_width, -half_width) LIMIT 1)[OFFSET(0)]
        AS half_width
    FROM (
      SELECT
        c.field_group,
        c.year_of_first_pub,
        w AS half_width,
        COALESCE(SUM(pc.n), 0) AS n
      FROM Cohorts c
      CROSS JOIN UNNEST([2, 3, 4, 5, 7, 10]) AS w
      LEFT JOIN PeerYearCounts pc
        ON pc.field_group = c.field_group
       AND pc.year_of_first_pub BETWEEN c.year_of_first_pub - w AND c.year_of_first_pub + w
      GROUP BY c.field_group, c.year_of_first_pub, w
    )
    GROUP BY field_group, year_of_first_pub
  ),
  PeerBuckets AS (
    SELECT
      a.scholar_id,
      a.field_group,
      a.year_of_first_pub,
      IF(fc.cutoffs IS NULL, 0, RANGE_BUCKET(p.num_citations, fc.cutoffs)) AS b,
      COUNT(*) AS cnt
    FROM ActivePeers a
    JOIN `scholar-version2.gs_statistics.stats_publication_current` p USING (scholar_id)
    LEFT JOIN `scholar-version2.gs_statistics.dist_publication_citations_field` fc
      ON fc.field_group = a.field_group
     AND fc.pub_year = p.pub_year
    GROUP BY a.scholar_id, a.field_group, a.year_of_first_pub, b
  ),
  PeerNJ AS (
    SELECT
      g.scholar_id,
      g.field_group,
      g.year_of_first_pub,
      g.j,
      SUM(IFNULL(b.cnt, 0)) OVER (
        PARTITION BY g.scholar_id
        ORDER BY g.j DESC
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
      ) AS n_j
    FROM (
      SELECT scholar_id, field_group, year_of_first_pub, j
      FROM ActivePeers, UNNEST(GENERATE_ARRAY(0, 39)) AS j
    ) g
    LEFT JOIN PeerBuckets b
      ON b.scholar_id = g.scholar_id AND b.b = g.j
  ),
  WindowBounds AS (
    SELECT
      c.field_group,
      c.year_of_first_pub,
      c.half_width,
      MIN(a.year_of_first_pub) AS cohort_start,
      MAX(a.year_of_first_pub) AS cohort_end
    FROM Chosen c
    JOIN ActivePeers a
      ON a.field_group = c.field_group
     AND a.year_of_first_pub BETWEEN c.year_of_first_pub - c.half_width AND c.year_of_first_pub + c.half_width
    GROUP BY c.field_group, c.year_of_first_pub, c.half_width
  ),
  CountFreqs AS (
    SELECT
      c.field_group,
      c.year_of_first_pub,
      p.j,
      p.n_j AS m,
      COUNT(*) AS cnt
    FROM Chosen c
    JOIN PeerNJ p
      ON p.field_group = c.field_group
     AND p.year_of_first_pub BETWEEN c.year_of_first_pub - c.half_width AND c.year_of_first_pub + c.half_width
    GROUP BY c.field_group, c.year_of_first_pub, p.j, p.n_j
  ),
  Cumulative AS (
    SELECT
      field_group,
      year_of_first_pub,
      j,
      m,
      SUM(cnt) OVER (PARTITION BY field_group, year_of_first_pub, j ORDER BY m) AS cum_peers,
      SUM(cnt) OVER (PARTITION BY field_group, year_of_first_pub, j) AS cohort_size
    FROM CountFreqs
  )
SELECT
  c.field_group,
  c.year_of_first_pub,
  c.j,
  wb.half_width,
  wb.cohort_start,
  wb.cohort_end,
  ANY_VALUE(c.cohort_size) AS cohort_size,
  ARRAY_AGG(c.m ORDER BY c.m) AS m_arr,
  ARRAY_AGG(c.cum_peers ORDER BY c.m) AS cum_arr
FROM Cumulative c
JOIN WindowBounds wb
  ON wb.field_group = c.field_group
 AND wb.year_of_first_pub = c.year_of_first_pub
GROUP BY c.field_group, c.year_of_first_pub, c.j, wb.half_width, wb.cohort_start, wb.cohort_end;
