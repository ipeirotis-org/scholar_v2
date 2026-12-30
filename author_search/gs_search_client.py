"""Live Google Scholar profile lookup by name, through SerpApi.

Google Scholar's own author search needs a signed-in browser, but a regular
Scholar search for a name still returns a "User profiles for <name>" block,
and links the authors of the listed papers to their profiles. SerpApi exposes
both (engine=google_scholar: `profiles.authors` and
`organic_results[].publication_info.authors`), which is enough to turn a name
into Google Scholar IDs. Checked 2026-11-16.

One request is one paid SerpApi search; the caller caches results and caps
lookups per day (see AuthorSearchService._supplement_with_gs).
API docs: https://serpapi.com/google-scholar-api
"""

import logging
import os
import re
import threading
import time
import unicodedata

import requests

from author_search.config import Config

logger = logging.getLogger(__name__)

SERPAPI_SEARCH_URL = "https://serpapi.com/search.json"

_GS_ID_RE = re.compile(r"^[A-Za-z0-9_-]{12}$")
_EMAIL_DOMAIN_RE = re.compile(r"\bat\s+([a-z0-9.-]+\.[a-z]{2,})\s*$", re.IGNORECASE)
_FOLD_EXTRA = str.maketrans({"ø": "o", "ł": "l", "đ": "d", "ß": "ss", "æ": "ae", "œ": "oe"})
_KEY_RETRY_SECONDS = 300

_api_key = None
_api_key_checked_at = 0.0
_api_key_lock = threading.Lock()


def _get_api_key():
    """Retrieve the SerpApi key from env var or Secret Manager (cached)."""
    global _api_key, _api_key_checked_at
    if _api_key:
        return _api_key

    with _api_key_lock:
        if _api_key:
            return _api_key
        key = os.environ.get("SERPAPI_KEY")
        if key:
            _api_key = key.strip()
            return _api_key
        if time.monotonic() - _api_key_checked_at < _KEY_RETRY_SECONDS and _api_key_checked_at > 0:
            return ""
        _api_key_checked_at = time.monotonic()
        try:
            from google.cloud import secretmanager
            client = secretmanager.SecretManagerServiceClient()
            response = client.access_secret_version(name=Config.SERPAPI_KEY_SECRET)
            _api_key = response.payload.data.decode("utf-8").strip()
            return _api_key
        except Exception:
            logger.warning("Could not load the SerpApi key; live Google Scholar search disabled")
            return ""


def _plain(text):
    """Lowercase letters without accents, for comparing names."""
    text = unicodedata.normalize("NFKD", (text or "").lower().translate(_FOLD_EXTRA))
    return "".join(c for c in text if not unicodedata.combining(c))


def _name_words(text):
    return [w for w in re.split(r"[^\w'’-]+", _plain(text)) if w]


def _same_person_abbreviated(query_words, abbreviated):
    """Whether a paper's author label ("I Triantafyllopoulos") fits the name searched for.

    The surname must be the query's last word, and when the query has a first
    name, the label's initials must start with its first letter.
    """
    words = _name_words(abbreviated)
    if not words or not query_words or words[-1] != query_words[-1]:
        return False
    if len(query_words) == 1 or len(words) == 1:
        return True
    return words[0][0] == query_words[0][0]


def _title_matches_query(query: str, title: str) -> bool:
    """Whether a Scholar result's paper title matches a paper-title search.

    Only called when Google Scholar returned no matching author profiles or
    surname-matched bylines, so a person search that found nothing will not
    surface authors of unrelated papers.
    """
    q_words = _name_words(query)
    t_words = _name_words(title)
    if len(q_words) < 3 or not t_words:
        return False
    q_content = [w for w in q_words if len(w) >= 3]
    if len(q_content) < 2:
        return False
    q_norm = " ".join(q_words)
    t_norm = " ".join(t_words)
    if q_norm in t_norm:
        return True
    if len(q_content) < 3:
        return False
    t_set = set(t_words)
    matched = sum(1 for w in q_content if w in t_set)
    return matched / len(q_content) >= 0.7


def _byline_author(author: dict, title: str) -> dict:
    """Build a gs_live author entry from a paper byline."""
    clean_title = (title or "").strip()
    if len(clean_title) > 70:
        clean_title = clean_title[:67].rstrip() + "..."
    return {
        "scholar_id": author["author_id"],
        "name": author["name"],
        "affiliation": f"Author of “{clean_title}”" if clean_title else "",
        "email_domain": "",
        "citedby": None,
        "hindex": None,
        "source": "gs_live",
    }


def parse_profiles(data: dict, name: str, max_results: int = 10) -> list[dict]:
    """Author dicts from a SerpApi Google Scholar response, profile block first.

    Each has scholar_id, name, affiliation, email_domain, citedby, hindex (None:
    the search page does not show it) and source "gs_live". Authors known only
    from a paper's byline get that paper as their description, since the page
    gives no affiliation for them.

    When neither the profile block nor surname-matched bylines find anyone,
    falls back to linked authors of organic results whose title matches the
    query (paper-title lookup).
    """
    results, seen = [], set()

    for author in ((data.get("profiles") or {}).get("authors") or []):
        sid = author.get("author_id") or ""
        if not _GS_ID_RE.match(sid) or sid in seen or not author.get("name"):
            continue
        seen.add(sid)
        domain = _EMAIL_DOMAIN_RE.search(author.get("email") or "")
        results.append({
            "scholar_id": sid,
            "name": author["name"],
            "affiliation": author.get("affiliations") or "",
            "email_domain": domain.group(1).lower() if domain else "",
            "citedby": author.get("cited_by"),
            "hindex": None,
            "source": "gs_live",
        })

    query_words = _name_words(name)
    for paper in (data.get("organic_results") or []):
        for author in ((paper.get("publication_info") or {}).get("authors") or []):
            sid = author.get("author_id") or ""
            if (not _GS_ID_RE.match(sid) or sid in seen
                    or not _same_person_abbreviated(query_words, author.get("name"))):
                continue
            seen.add(sid)
            results.append(_byline_author(author, paper.get("title") or ""))

    if not results:
        for paper in (data.get("organic_results") or []):
            title = (paper.get("title") or "").strip()
            if not _title_matches_query(name, title):
                continue
            for author in ((paper.get("publication_info") or {}).get("authors") or []):
                sid = author.get("author_id") or ""
                if not _GS_ID_RE.match(sid) or sid in seen or not author.get("name"):
                    continue
                seen.add(sid)
                results.append(_byline_author(author, title))

    return results[:max_results]


def search_profiles(name: str, max_results: int = 10) -> list[dict] | None:
    """Look a name or paper title up on Google Scholar.

    Returns a list of author dicts (empty when Google Scholar shows no profile
    for the query), or None when the lookup itself failed and should not be cached.
    """
    api_key = _get_api_key()
    if not api_key:
        return None

    params = {"engine": "google_scholar", "q": name, "hl": "en", "num": 20, "api_key": api_key}
    try:
        resp = requests.get(SERPAPI_SEARCH_URL, params=params, timeout=Config.GS_LIVE_TIMEOUT_SECONDS)
        data = resp.json()
    except (requests.RequestException, ValueError) as exc:
        # Not logger.exception: the request URL in the traceback carries the API key.
        logger.warning("Live Google Scholar search failed for '%s': %s", name, type(exc).__name__)
        return None

    if not isinstance(data, dict):
        return None
    error = data.get("error")
    if error:
        if "hasn't returned any results" in str(error):
            return []
        logger.warning("Live Google Scholar search failed for '%s': %s", name, error)
        return None
    if (data.get("search_metadata") or {}).get("status") != "Success":
        logger.warning("Live Google Scholar search for '%s' did not complete", name)
        return None

    results = parse_profiles(data, name, max_results)
    logger.info("Live Google Scholar search '%s': %d profiles", name, len(results))
    return results
