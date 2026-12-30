"""Canonical Firestore collection names and author-ID patterns shared across services."""

import re

# Firestore cache collections (written by cache_layer, read by frontend, invalidated by gs_crawler)
CACHE_AUTHOR_PUB_STATS = "v3_author_pub_stats"
CACHE_AUTHOR_STATS = "v3_author_stats"
CACHE_PUB_STATS = "v3_pub_stats"
CACHE_AUTHOR_TEMPORAL = "v3_author_temporal"
CACHE_AUTHOR_FRESHNESS = "v3_author_freshness"
CACHE_RECENT_AUTHORS = "v3_recent_authors"
CACHE_QUERY_LOG = "v3_query_log"
GS_CRAWL_LOCKS = "v3_gs_crawl_locks"

AUTHOR_CACHE_COLLECTIONS = (
    CACHE_AUTHOR_FRESHNESS,  # first: the frontend checks freshness before the data
    CACHE_AUTHOR_STATS,
    CACHE_AUTHOR_PUB_STATS,
    CACHE_AUTHOR_TEMPORAL,
)

# Homepage featured authors (written by gs_crawler/featured.py, read by frontend)
FEATURED_AUTHORS_COLLECTION = "v3_featured_authors"
FEATURED_AUTHORS_DOC_ID = "featured_gs"

# Public GS dataset statistics for /data (written by gs_crawler/dataset_stats.py, read by frontend)
DATASET_STATS_COLLECTION = "v3_dataset_stats"
DATASET_STATS_DOC_ID = "stats_gs"

# Canonical author ID patterns
S2_ID_RE = re.compile(r"^\d+$")
GS_ID_RE = re.compile(r"^[A-Za-z0-9_-]{12}$")
