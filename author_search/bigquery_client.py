"""BigQuery queries for author search.

The primary search path is the in-memory index (loaded from
ranked_author_current_table via get_all_author_names). BigQuery
is only queried to refresh this index, not at search time.
"""

import logging

from google.cloud import bigquery

from author_search.config import Config

logger = logging.getLogger(__name__)


class BigQuerySearchClient:
    def __init__(self, client=None):
        self.client = client or bigquery.Client(project=Config.PROJECT_ID)

    def _query(self, sql, params=None):
        """Execute a parameterized BigQuery query and return list of dicts."""
        job_config = bigquery.QueryJobConfig()
        if params:
            job_config.query_parameters = params
        try:
            rows = self.client.query(sql, job_config=job_config).result()
            return [dict(row) for row in rows]
        except Exception:
            logger.exception("BigQuery search query failed")
            return []

    def get_all_author_names(self):
        """Fetch prominent S2 authors for the in-memory search index.

        Loads from the daily-materialized ranked_author_current_table,
        filtered to well-established researchers:
        - h-index >= 20
        - Total citations > 5,000
        This yields ~360K authors (~70MB in memory). For less-known
        researchers, the search service falls back to the Semantic
        Scholar API which covers all 102M S2 authors.
        """
        if Config.IS_GS:
            # Every profiled GS author (~16K), from the gs_statistics view.
            sql = f"""
                SELECT scholar_id, name, affiliation, citedby, hindex
                FROM {Config.bq_view('ranked_author_current')}
                ORDER BY name
            """
            profiled = self._query(sql)
            if not profiled:
                return []  # never publish an index of only unprofiled names
            return profiled + merge_unprofiled(self.get_wikidata_author_names(),
                                               self.get_coauthor_names())
        sql = f"""
            SELECT scholar_id, name, affiliation, citedby, hindex
            FROM {Config.bq_view('ranked_author_current_table')}
            WHERE hindex >= 20
              AND citedby > 5000
            ORDER BY name
        """
        return self._query(sql)

    def get_wikidata_author_names(self):
        """Unprofiled researchers whose GS ID is on Wikidata (~130K), GS mode only.

        GS name search needs sign-in, so this is how the app finds people it has
        not crawled yet; the results page crawls them on demand. Returns [] if
        the table is missing or the query fails, leaving the profiled index intact.
        """
        sql = f"""
            SELECT w.scholar_id, w.name, w.description AS affiliation, w.sitelinks,
                   'wikidata' AS source
            FROM {Config.bq_gs_table(Config.WIKIDATA_AUTHORS_TABLE)} w
            WHERE w.scholar_id NOT IN (
              SELECT scholar_id FROM {Config.bq_view('ranked_author_current')})
              -- Profiles Google Scholar no longer serves: offering them would lead to a dead end.
              AND w.scholar_id NOT IN (SELECT scholar_id FROM {Config.bq_gs_table(Config.RETIRED_PROFILES_VIEW)})
            ORDER BY w.name
        """
        return self._query(sql)

    def get_coauthor_names(self):
        """Unprofiled people listed as co-authors on profiled GS authors (~190K), GS mode only.

        Each comes with the name and affiliation shown in the profile's co-author box,
        plus how many profiled authors list them (`coauthor_of`, for ranking). Returns []
        if the query fails, leaving the rest of the index intact.

        The lists come from every snapshot of a profiled author, not only the latest one.
        SerpApi returns only the 20 co-authors in the profile's sidebar, while the legacy
        crawls hold the full lists (up to 345). Once the legacy snapshots were re-crawled
        (2026-12-12), the latest lists alone would have dropped ~82K names from the index.
        Name and affiliation come from the most recent snapshot that lists the person.
        """
        sql = f"""
            SELECT c.scholar_id,
                   ARRAY_AGG(c.name ORDER BY s.fetched_at DESC LIMIT 1)[OFFSET(0)] AS name,
                   ARRAY_AGG(NULLIF(TRIM(c.affiliation), '') IGNORE NULLS
                             ORDER BY s.fetched_at DESC LIMIT 1)[SAFE_OFFSET(0)] AS affiliation,
                   COUNT(DISTINCT s.scholar_id) AS coauthor_of, 'coauthor' AS source
            FROM {Config.bq_gs_table(Config.AUTHOR_SNAPSHOTS_TABLE)} s, UNNEST(s.coauthors) c
            -- Lists of retired profiles are left out, as before.
            WHERE s.scholar_id IN (SELECT scholar_id FROM {Config.bq_gs_table(Config.AUTHORS_LATEST_VIEW)})
              AND REGEXP_CONTAINS(c.scholar_id, r'^[A-Za-z0-9_-]{{12}}$')
              AND TRIM(IFNULL(c.name, '')) != ''
              AND c.scholar_id NOT IN (
                SELECT scholar_id FROM {Config.bq_view('ranked_author_current')})
              AND c.scholar_id NOT IN (SELECT scholar_id FROM {Config.bq_gs_table(Config.RETIRED_PROFILES_VIEW)})
            GROUP BY c.scholar_id
        """
        return self._query(sql)


def merge_unprofiled(wikidata, coauthors):
    """Wikidata entries plus the co-authors not on Wikidata, one entry per GS ID.

    For people in both, the co-author box's affiliation ("Professor, NYU") replaces
    the Wikidata description ("American computer scientist"), and coauthor_of is kept.
    """
    by_id = {c["scholar_id"]: c for c in coauthors}
    merged = []
    for w in wikidata:
        c = by_id.pop(w["scholar_id"], None)
        if c:
            w = dict(w, affiliation=c.get("affiliation") or w.get("affiliation"),
                     coauthor_of=c.get("coauthor_of"))
        merged.append(w)
    merged.extend(by_id.values())
    return merged
