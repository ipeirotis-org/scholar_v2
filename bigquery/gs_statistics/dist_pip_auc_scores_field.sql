-- Field-normalized PiP scores, overall PiP scores, and conventional metrics of
-- each author's field peers, for field-relative percentiles.
--
-- One row per (field_group, year_of_first_pub): the sorted field-normalized PiP
-- scores (field_pip_scores), overall PiP scores (pip_scores), legacy PiP-AUC
-- scores (scores), and h-index / citations / i10-index / cited publication counts
-- of active authors (hindex >= 3 AND total_publications_with_citations >= 3,
-- matching dist_pip_thresholds_field) in that field whose career started within
-- +/- half_width years. Exact career-start years are too thin per field (the 11
-- groups hold ~600-3,500 profiles each), so the window widens from +/-2 (a 5-year
-- cohort) through 3, 4, 5, 7 to 10 years until it holds at least 100 peers; if
-- even +/-10 holds fewer, it keeps +/-10 and ranked_author_pip_scores_current
-- hides percentiles of windows under 30 peers.
--
-- cohort_start / cohort_end are the earliest and latest career-start years among
-- the peers actually included. ranked_author_pip_scores_current reads
-- field_pip_scores and ranked_author_current reads the metric arrays; both see
-- the exact same peers.
--
-- PREREQUISITE: author_fields, stats_author_current, stats_publication_current,
-- stats_author_pip_scores_current, dist_publication_citations_field, and
-- dist_pip_thresholds_field must exist.

CREATE OR REPLACE TABLE `scholar-version2.gs_statistics.dist_pip_auc_scores_field`
CLUSTER BY field_group, year_of_first_pub
AS
WITH
  ActivePeers AS (
    SELECT
      s.scholar_id,
      f.field_group,
      s.year_of_first_pub,
      p.pip_score,
      p.pip_auc_score,
      s.hindex,
      s.citedby,
      COALESCE(s.i10index, 0) AS i10index,
      s.total_publications_with_citations
    FROM `scholar-version2.gs_statistics.stats_author_current` s
    JOIN `scholar-version2.gs_statistics.author_fields` f USING (scholar_id)
    LEFT JOIN `scholar-version2.gs_statistics.stats_author_pip_scores_current` p USING (scholar_id)
    WHERE s.hindex >= 3
      AND s.total_publications_with_citations >= 3
      AND s.year_of_first_pub IS NOT NULL
      -- Restrict reference population to profiles crawled in the last 12 months.
      AND s.last_updated >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 365 DAY)
  ),
  PeerBuckets AS (
    SELECT
      a.scholar_id,
      a.field_group,
      a.year_of_first_pub,
      IF(fc.cutoffs IS NULL, 0, RANGE_BUCKET(pub.num_citations, fc.cutoffs)) AS b,
      COUNT(*) AS cnt
    FROM ActivePeers a
    JOIN `scholar-version2.gs_statistics.stats_publication_current` pub USING (scholar_id)
    LEFT JOIN `scholar-version2.gs_statistics.dist_publication_citations_field` fc
      ON fc.field_group = a.field_group
     AND fc.pub_year = pub.pub_year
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
  PeerFieldScores AS (
    SELECT
      p.scholar_id,
      ROUND(AVG(IF(p.j >= 20,
        (COALESCE(dt.cum_arr[SAFE_ORDINAL(RANGE_BUCKET(p.n_j - 1, dt.m_arr))], 0)
         + COALESCE(dt.cum_arr[SAFE_ORDINAL(RANGE_BUCKET(p.n_j, dt.m_arr))], 0))
        / (2 * dt.cohort_size), NULL)), 4) AS field_pip_score
    FROM PeerNJ p
    JOIN `scholar-version2.gs_statistics.dist_pip_thresholds_field` dt
      ON dt.field_group = p.field_group
     AND dt.year_of_first_pub = p.year_of_first_pub
     AND dt.j = p.j
    GROUP BY p.scholar_id
  ),
  Peers AS (
    SELECT a.*, f.field_pip_score
    FROM ActivePeers a
    JOIN PeerFieldScores f USING (scholar_id)
    WHERE f.field_pip_score IS NOT NULL
  ),
  -- Every career-start year any profiled author has, for every group, so authors
  -- outside the benchmark (and years with no peers) still find their row.
  Cohorts AS (
    SELECT g.field_group, y AS year_of_first_pub
    FROM (SELECT DISTINCT field_group FROM Peers) g,
         (SELECT MIN(year_of_first_pub) AS lo, MAX(year_of_first_pub) AS hi
          FROM `scholar-version2.gs_statistics.stats_author_current`
          WHERE year_of_first_pub IS NOT NULL) r,
         UNNEST(GENERATE_ARRAY(r.lo, r.hi)) AS y
  ),
  PeerCounts AS (
    SELECT field_group, year_of_first_pub, COUNT(*) AS n
    FROM Peers
    GROUP BY field_group, year_of_first_pub
  ),
  Windows AS (
    SELECT c.field_group, c.year_of_first_pub, w AS half_width,
           COALESCE(SUM(pc.n), 0) AS n
    FROM Cohorts c
    CROSS JOIN UNNEST([2, 3, 4, 5, 7, 10]) AS w
    LEFT JOIN PeerCounts pc
      ON pc.field_group = c.field_group
     AND pc.year_of_first_pub BETWEEN c.year_of_first_pub - w AND c.year_of_first_pub + w
    GROUP BY c.field_group, c.year_of_first_pub, w
  ),
  Chosen AS (
    -- Smallest window with >= 100 peers, else the widest.
    SELECT field_group, year_of_first_pub,
           ARRAY_AGG(half_width ORDER BY n >= 100 DESC, IF(n >= 100, half_width, -half_width) LIMIT 1)[OFFSET(0)]
             AS half_width
    FROM Windows
    GROUP BY field_group, year_of_first_pub
  )
SELECT
  c.field_group,
  c.year_of_first_pub,
  c.half_width,
  MIN(p.year_of_first_pub) AS cohort_start,
  MAX(p.year_of_first_pub) AS cohort_end,
  COUNT(p.field_pip_score) AS peer_count,
  ARRAY_AGG(p.field_pip_score IGNORE NULLS ORDER BY p.field_pip_score) AS field_pip_scores,
  ARRAY_AGG(p.pip_score IGNORE NULLS ORDER BY p.pip_score) AS pip_scores,
  ARRAY_AGG(p.pip_auc_score IGNORE NULLS ORDER BY p.pip_auc_score) AS scores,
  ARRAY_AGG(p.hindex IGNORE NULLS ORDER BY p.hindex) AS hindex_values,
  ARRAY_AGG(p.citedby IGNORE NULLS ORDER BY p.citedby) AS citedby_values,
  ARRAY_AGG(p.i10index IGNORE NULLS ORDER BY p.i10index) AS i10index_values,
  ARRAY_AGG(p.total_publications_with_citations IGNORE NULLS ORDER BY p.total_publications_with_citations)
    AS total_publications_with_citations_values
FROM Chosen c
LEFT JOIN Peers p
  ON p.field_group = c.field_group
 AND p.year_of_first_pub BETWEEN c.year_of_first_pub - c.half_width AND c.year_of_first_pub + c.half_width
GROUP BY c.field_group, c.year_of_first_pub, c.half_width;
