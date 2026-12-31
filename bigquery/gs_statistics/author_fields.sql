CREATE OR REPLACE VIEW `scholar-version2.gs_statistics.author_fields` AS
-- Level 2: each profiled author's field group and where it came from.
-- Precedence:
--   1. 'interests': author_interest_fields (live, from the author's GS interests);
--   2. 'coauthors': author_coauthor_fields (rebuilt weekly) when interests match no rule;
--   3. 'venues':    author_venue_fields (rebuilt weekly) from field-pure publication venues
--                   when neither interests nor co-authors classify the author.
-- Authors with none of the three get no row.
SELECT scholar_id, field_group, 'interests' AS field_source
FROM `scholar-version2.gs_statistics.author_interest_fields`
UNION ALL
SELECT c.scholar_id, c.field_group, 'coauthors' AS field_source
FROM `scholar-version2.gs_statistics.author_coauthor_fields` c
LEFT JOIN `scholar-version2.gs_statistics.author_interest_fields` i USING (scholar_id)
WHERE i.scholar_id IS NULL
UNION ALL
SELECT v.scholar_id, v.field_group, 'venues' AS field_source
FROM `scholar-version2.gs_statistics.author_venue_fields` v
LEFT JOIN `scholar-version2.gs_statistics.author_interest_fields` i USING (scholar_id)
LEFT JOIN `scholar-version2.gs_statistics.author_coauthor_fields` c USING (scholar_id)
WHERE i.scholar_id IS NULL AND c.scholar_id IS NULL;
