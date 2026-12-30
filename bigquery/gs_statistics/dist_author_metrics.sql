-- Author metric percentile distribution table (approximate quantiles).
--
-- Source: gs_statistics.stats_author_current (GS profiles). GS version.
-- Stores collapsed quantile breakpoints per (benchmark, year_of_first_pub, metric_name).
-- Each row maps a distinct metric_value to its highest percentile (0.000 to 1.000).
--
-- At query time, ranked_author_current does a floor lookup via RANGE_BUCKET:
--   MAX(percentile) WHERE metric_value <= author's_value
-- This gives an approximate percentile within 0.1% accuracy.
--
-- Benchmark:
--   'active_authors' — authors with hindex >= 3 AND total_publications >= 3
--
-- Much faster to compute than exact PERCENT_RANK() and produces a tiny table
-- Rebuilt by gs_crawler (CRAWL_MODE=materialize).

CREATE OR REPLACE TABLE `scholar-version2.gs_statistics.dist_author_metrics`
CLUSTER BY benchmark, year_of_first_pub, metric_name
AS
WITH
  CombinedData AS (
    SELECT
      hindex,
      citedby,
      COALESCE(i10index, 0) AS i10index,
      total_publications,
      total_publications_with_citations,
      year_of_first_pub
    FROM `scholar-version2.gs_statistics.stats_author_current`
    WHERE year_of_first_pub IS NOT NULL
      -- active_authors benchmark: hindex >= 3 AND total_publications >= 3
      AND hindex >= 3
      AND total_publications >= 3
      -- Restrict reference population to profiles crawled in the last 12 months.
      AND last_updated >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 365 DAY)
  ),
  Quantiles AS (
    -- Single scan over CombinedData computes all five metric quantile arrays at once.
    SELECT
      year_of_first_pub,
      APPROX_QUANTILES(hindex, 1000) AS hi_q,
      APPROX_QUANTILES(citedby, 1000) AS cb_q,
      APPROX_QUANTILES(i10index, 1000) AS i10_q,
      APPROX_QUANTILES(total_publications, 1000) AS tp_q,
      APPROX_QUANTILES(total_publications_with_citations, 1000) AS tpwc_q
    FROM CombinedData
    GROUP BY year_of_first_pub
  ),
  Unnested AS (
    SELECT year_of_first_pub, 'hindex' AS metric_name, value AS metric_value, offset / 1000.0 AS pct
    FROM Quantiles, UNNEST(hi_q) AS value WITH OFFSET AS offset
    UNION ALL
    SELECT year_of_first_pub, 'citedby', value, offset / 1000.0
    FROM Quantiles, UNNEST(cb_q) AS value WITH OFFSET AS offset
    UNION ALL
    SELECT year_of_first_pub, 'i10index', value, offset / 1000.0
    FROM Quantiles, UNNEST(i10_q) AS value WITH OFFSET AS offset
    UNION ALL
    SELECT year_of_first_pub, 'total_publications', value, offset / 1000.0
    FROM Quantiles, UNNEST(tp_q) AS value WITH OFFSET AS offset
    UNION ALL
    SELECT year_of_first_pub, 'total_publications_with_citations', value, offset / 1000.0
    FROM Quantiles, UNNEST(tpwc_q) AS value WITH OFFSET AS offset
  )
-- Collapse duplicate breakpoints (many quantiles map to the same value, e.g. hindex=3 for p0-p30),
-- keeping the highest percentile for each distinct value to match RANGE_BUCKET floor lookup.
SELECT
  'active_authors' AS benchmark,
  year_of_first_pub,
  metric_name,
  metric_value,
  MAX(pct) AS percentile
FROM Unnested
GROUP BY year_of_first_pub, metric_name, metric_value;
