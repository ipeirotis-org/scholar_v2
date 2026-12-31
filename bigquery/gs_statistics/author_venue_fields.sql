-- Field groups for authors whose interests and co-authors match no rule,
-- inferred from their publication venues.
--
-- Self-supervised against author_interest_fields (no external dataset needed):
--   1. Normalize each cited publication's venue by lowercasing and stripping
--      trailing volume/issue/page/year digits.
--   2. Exclude multidisciplinary and preprint venues (Nature, Science, PNAS,
--      PLOS ONE, arXiv, SSRN, etc.).
--   3. Keep field-pure venues published in by >= 5 interest-labeled authors
--      where at least 65% belong to a single field group.
--   4. Assign an otherwise unassigned author (neither interest- nor coauthor-
--      classified) to the top field across their matched publications if at
--      least 2 publications match and the top field holds a strict majority.
--
-- Validated 2026-12-30 on scholar-version2: 89.3% held-out exact-match accuracy
-- against coauthor-labeled authors (524 / 587 predicted), covering ~80% of the
-- remaining unassigned profiles and lifting overall field coverage to ~98.4%.
--
-- Materialized as a table (rebuilt weekly by gs_crawler CRAWL_MODE=materialize
-- and on deploy by bigquery-views.yml) so single-author lookups stay fast.
--
-- PREREQUISITE: stats_publication_current, author_interest_fields, and
-- author_coauthor_fields must exist.

CREATE OR REPLACE TABLE `scholar-version2.gs_statistics.author_venue_fields`
AS
WITH
  LabeledVenues AS (
    SELECT
      REGEXP_REPLACE(LOWER(TRIM(p.venue)), r'[\s,:;\x28\[]+\d.*$', '') AS norm_venue,
      f.field_group,
      COUNT(DISTINCT p.scholar_id) AS authors_in_field
    FROM `scholar-version2.gs_statistics.stats_publication_current` p
    JOIN `scholar-version2.gs_statistics.author_interest_fields` f USING (scholar_id)
    WHERE p.venue IS NOT NULL AND LENGTH(TRIM(p.venue)) >= 4
    GROUP BY norm_venue, f.field_group
  ),
  VenueMap AS (
    SELECT
      norm_venue,
      ARRAY_AGG(STRUCT(field_group, authors_in_field) ORDER BY authors_in_field DESC, field_group LIMIT 1)[OFFSET(0)] AS top,
      SUM(authors_in_field) AS total_authors
    FROM LabeledVenues
    WHERE LENGTH(norm_venue) >= 4
      AND norm_venue NOT IN (
        'nature', 'science', 'pnas', 'proceedings of the national academy of sciences',
        'plos one', 'scientific reports', 'arxiv preprint arxiv', 'arxiv', 'ssrn',
        'ssrn electronic journal', 'available at ssrn', 'elife', 'nature communications',
        'science advances', 'peerj', 'frontiers'
      )
    GROUP BY norm_venue
    HAVING total_authors >= 5 AND top.authors_in_field >= 0.65 * total_authors
  ),
  Unassigned AS (
    SELECT a.scholar_id
    FROM `scholar-version2.gs_data.authors_latest` a
    LEFT JOIN `scholar-version2.gs_statistics.author_interest_fields` i USING (scholar_id)
    LEFT JOIN `scholar-version2.gs_statistics.author_coauthor_fields` c USING (scholar_id)
    WHERE i.scholar_id IS NULL AND c.scholar_id IS NULL
  ),
  VenueVotes AS (
    SELECT
      u.scholar_id,
      vm.top.field_group AS field_group,
      COUNT(*) AS votes
    FROM Unassigned u
    JOIN `scholar-version2.gs_statistics.stats_publication_current` p USING (scholar_id)
    JOIN VenueMap vm
      ON vm.norm_venue = REGEXP_REPLACE(LOWER(TRIM(p.venue)), r'[\s,:;\x28\[]+\d.*$', '')
    WHERE p.venue IS NOT NULL
    GROUP BY u.scholar_id, field_group
  ),
  Best AS (
    SELECT
      scholar_id,
      ARRAY_AGG(STRUCT(field_group, votes) ORDER BY votes DESC, field_group LIMIT 1)[OFFSET(0)] AS top,
      SUM(votes) AS total_votes
    FROM VenueVotes
    GROUP BY scholar_id
  )
SELECT
  scholar_id,
  top.field_group AS field_group,
  top.votes AS venue_votes,
  total_votes AS matched_pubs
FROM Best
WHERE total_votes >= 2 AND top.votes * 2 > total_votes;
