CREATE OR REPLACE VIEW `scholar-version2.gs_statistics.ranked_author_pip_scores_current` AS
-- Level 5: PiP scores (and legacy PiP-AUC scores) enriched with cohort and
-- dual-axis field-normalized PiP scores, standing curves, and percentiles.
-- Uses RANGE_BUCKET + pre-aggregated arrays for O(log n) lookup.
-- Percentiles are computed against the 'active_authors' benchmark.
-- Reads from stats_author_pip_scores_current (view).
--
-- Field columns (GS only):
--   field_group, field_source: the author's own field group (author_fields), the
--     results page's default comparison.
--   field_percentiles_json: a JSON array with one object per field group, so the
--     /field page can switch fields without another lookup:
--     {field_group, cohort_start, cohort_end, peer_count, percentile,
--      field_pip_score, field_pip_standing}.
--     For each field group F, the author's cited works are bucketed against
--     F's within-field citation cutoffs (dist_publication_citations_field) and
--     counted against F's adaptive-window active peers (dist_pip_thresholds_field)
--     to produce the 40-class field-normalized standing curve field_pip_standing
--     and field_pip_score (mean over j = 20..39, tau = 0.5). percentile is the
--     share of those peers with a lower field_pip_score, over peer_count - 1
--     (capped at 1.0 for authors outside the benchmark who beat every peer),
--     NULL when the window holds fewer than 30 peers. Every group is listed,
--     whatever the author's own group (or none). NULL without a score.
--
-- AuthorFieldJson groups by scholar_id, so single-author cache lookups push
-- WHERE scholar_id = @scholar_id straight down to stats_publication_current,
-- and full-table callers that omit field_percentiles_json (export, featured)
-- allow BigQuery to prune the field CTEs.
WITH
  PipDistArrays AS (
    SELECT
      year_of_first_pub,
      ARRAY_AGG(pip_score ORDER BY pip_score, percentile) AS values_arr,
      ARRAY_AGG(percentile ORDER BY pip_score, percentile) AS pcts_arr
    FROM `scholar-version2.gs_statistics.dist_pip_scores`
    WHERE benchmark = 'active_authors'
    GROUP BY year_of_first_pub
  ),
  AucDistArrays AS (
    SELECT
      year_of_first_pub,
      ARRAY_AGG(pip_auc_score ORDER BY pip_auc_score, percentile) AS values_arr,
      ARRAY_AGG(percentile ORDER BY pip_auc_score, percentile) AS pcts_arr
    FROM `scholar-version2.gs_statistics.dist_pip_auc_scores`
    WHERE benchmark = 'active_authors'
    GROUP BY year_of_first_pub
  ),
  FieldGroups AS (
    SELECT DISTINCT field_group
    FROM `scholar-version2.gs_statistics.dist_pip_auc_scores_field`
  ),
  AuthorFieldBuckets AS (
    SELECT
      p.scholar_id,
      g.field_group,
      ARRAY_AGG(IF(fc.cutoffs IS NULL, 0, RANGE_BUCKET(p.num_citations, fc.cutoffs))) AS pub_buckets
    FROM `scholar-version2.gs_statistics.stats_publication_current` p
    CROSS JOIN FieldGroups g
    LEFT JOIN `scholar-version2.gs_statistics.dist_publication_citations_field` fc
      ON fc.field_group = g.field_group
     AND fc.pub_year = p.pub_year
    GROUP BY p.scholar_id, g.field_group
  ),
  AuthorFieldThresholds AS (
    SELECT
      b.scholar_id,
      b.field_group,
      s.year_of_first_pub,
      j,
      (SELECT COUNTIF(bucket >= j) FROM UNNEST(b.pub_buckets) AS bucket) AS n_j
    FROM AuthorFieldBuckets b
    JOIN `scholar-version2.gs_statistics.stats_author_current` s
      ON s.scholar_id = b.scholar_id
    CROSS JOIN UNNEST(GENERATE_ARRAY(0, 39)) AS j
    WHERE s.year_of_first_pub IS NOT NULL
  ),
  AuthorFieldStanding AS (
    SELECT
      t.scholar_id,
      t.field_group,
      t.year_of_first_pub,
      t.j,
      dt.cohort_size,
      CASE
        WHEN dt.cohort_size IS NULL OR dt.cohort_size < 30 THEN NULL
        ELSE (COALESCE(dt.cum_arr[SAFE_ORDINAL(RANGE_BUCKET(t.n_j - 1, dt.m_arr))], 0)
              + COALESCE(dt.cum_arr[SAFE_ORDINAL(RANGE_BUCKET(t.n_j, dt.m_arr))], 0))
             / (2 * dt.cohort_size)
      END AS g_j
    FROM AuthorFieldThresholds t
    LEFT JOIN `scholar-version2.gs_statistics.dist_pip_thresholds_field` dt
      ON dt.field_group = t.field_group
     AND dt.year_of_first_pub = t.year_of_first_pub
     AND dt.j = t.j
  ),
  AuthorFieldScores AS (
    SELECT
      scholar_id,
      field_group,
      year_of_first_pub,
      IF(COUNT(g_j) = 40, ROUND(AVG(IF(j >= 20, g_j, NULL)), 4), NULL) AS field_pip_score,
      IF(COUNT(g_j) = 40, ARRAY_AGG(ROUND(g_j, 6) IGNORE NULLS ORDER BY j), NULL) AS field_pip_standing
    FROM AuthorFieldStanding
    GROUP BY scholar_id, field_group, year_of_first_pub
  ),
  AuthorFieldJson AS (
    SELECT
      afs.scholar_id,
      TO_JSON_STRING(ARRAY_AGG(STRUCT(
        d.field_group,
        d.cohort_start,
        d.cohort_end,
        d.peer_count,
        IF(d.peer_count >= 30 AND afs.field_pip_score IS NOT NULL,
           LEAST(1.0, (SELECT COUNTIF(v < afs.field_pip_score) FROM UNNEST(d.field_pip_scores) AS v) / (d.peer_count - 1)),
           NULL) AS percentile,
        IF(d.peer_count >= 30, afs.field_pip_score, NULL) AS field_pip_score,
        IF(d.peer_count >= 30, afs.field_pip_standing, NULL) AS field_pip_standing
      ) ORDER BY d.field_group)) AS field_percentiles_json
    FROM AuthorFieldScores afs
    JOIN `scholar-version2.gs_statistics.dist_pip_auc_scores_field` d
      ON d.field_group = afs.field_group
     AND d.year_of_first_pub = afs.year_of_first_pub
    GROUP BY afs.scholar_id
  )
SELECT
  a.scholar_id,
  a.year_of_first_pub,
  a.pip_score,
  IF(a.pip_score IS NULL, NULL,
     COALESCE(
       dp.pcts_arr[SAFE_ORDINAL(RANGE_BUCKET(a.pip_score, dp.values_arr))],
       0.0
     )) AS pip_score_percentile,
  a.pip_standing_json,
  a.pip_auc_score,
  IF(a.pip_auc_score IS NULL, NULL,
     COALESCE(
       da.pcts_arr[SAFE_ORDINAL(RANGE_BUCKET(a.pip_auc_score, da.values_arr))],
       0.0
     )) AS pip_auc_score_percentile,
  f.field_group,
  f.field_source,
  IF(a.pip_score IS NULL, NULL, afj.field_percentiles_json) AS field_percentiles_json
FROM `scholar-version2.gs_statistics.stats_author_pip_scores_current` a
LEFT JOIN PipDistArrays dp ON dp.year_of_first_pub = a.year_of_first_pub
LEFT JOIN AucDistArrays da ON da.year_of_first_pub = a.year_of_first_pub
LEFT JOIN AuthorFieldJson afj ON afj.scholar_id = a.scholar_id
LEFT JOIN `scholar-version2.gs_statistics.author_fields` f ON f.scholar_id = a.scholar_id;
