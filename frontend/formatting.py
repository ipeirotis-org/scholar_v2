"""Plain-language formatting of percentiles for the author results page.

Percentiles arrive from the cache as fractions (0.771) and are shown in one
form everywhere: percentiles with one decimal, always ("77.1st percentile",
"86.0th percentile", "86.0" in table columns). The paper explorer
(static/js/paper_explorer.js) follows the same rule.
"""

from datetime import datetime, timezone
import math
import re

from jinja2 import Undefined


def _number(value):
    """Return value as a float, or None when missing or NaN (pandas fills gaps with NaN)."""
    if value is None or isinstance(value, Undefined):
        return None
    try:
        value = float(value)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(value) else value


def _text(value):
    """Return value as a non-empty string, or None (pandas stores NULL strings as NaN)."""
    if value is None or isinstance(value, float):
        return None
    text = str(value).strip()
    return text or None


def percentile_value(fraction):
    """Percentile for display, one decimal: 0.7713 -> 77.1, clamped to 0.1..99.9; None when missing.

    Clamped so the top author of a cohort reads "99.9th" rather than "100th" and
    the bottom one "0.1st" rather than "0th". Missing and non-finite values (cached
    NaN for authors without a PiP score) give None instead of raising.
    """
    value = _number(fraction)
    if value is None or math.isinf(value):
        return None
    return min(99.9, max(0.1, round(100 * value, 1)))


def percentile_text(fraction):
    """Template filter for table columns: '77.1' for 0.771, '86.0' for 0.86, '' when missing."""
    value = percentile_value(fraction)
    return "" if value is None else f"{value:.1f}"


def score_text(value):
    """Template filter for 0-to-1 scores: '0.5950', '0.0000', '' when missing or NaN."""
    num = _number(value)
    if num is None or math.isinf(num):
        return ""
    return f"{num:.4f}"


def _standing_curve(raw):
    """40-point standing curve [g_0, ..., g_39] as floats in [0, 1], or None when absent."""
    if not isinstance(raw, list) or len(raw) != 40:
        return None
    curve = []
    for item in raw:
        val = _number(item)
        if val is None or math.isinf(val):
            return None
        curve.append(max(0.0, min(1.0, val)))
    return curve


def ordinal_percentile(fraction):
    """0.771 -> '77.1st', 0.86 -> '86.0th', 0.682 -> '68.2nd'; '' when missing."""
    value = percentile_value(fraction)
    if value is None:
        return ""
    text = f"{value:.1f}"
    return text + {"1": "st", "2": "nd", "3": "rd"}.get(text[-1], "th")


def standing_phrase(fraction):
    """'at the 77.1st percentile', or None when missing."""
    if fraction is None:
        return None
    return f"at the {ordinal_percentile(fraction)} percentile"


def _career_window(start, end):
    """'whose career started 1998\u20132002' (or 'in 1998'), or None when unknown."""
    start, end = _number(start), _number(end)
    if start is None or end is None:
        return None
    if int(start) == int(end):
        return f"whose career started in {int(start)}"
    return f"whose career started {int(start)}\u2013{int(end)}"


_METRICS = [
    ("hindex", "h-index", "Largest h such that h publications have at least h citations."),
    ("citedby", "Total citations", "Citations across all publications on the profile."),
    ("i10index", "i10-index", "Publications with at least 10 citations."),
    ("total_publications_with_citations", "Cited publications",
     "Publications with at least one citation. Only these enter the PiP score."),
]


def _metric_rows(stats, percentiles):
    """Rows for the metric scale: each metric's value from stats, its percentile from
    percentiles[f"{key}_percentile"] (the stats doc itself, or one field's entry)."""
    rows = []
    for key, label, help_text in _METRICS:
        value = _number(stats.get(key))
        pct = _number(percentiles.get(f"{key}_percentile"))
        if value is None or pct is None:
            continue
        rows.append({
            "label": label,
            "help": help_text,
            "value": int(value),
            "position": round(100 * pct, 1),
            "ordinal": ordinal_percentile(pct),
        })
    return rows


def field_comparison(stats, requested=None):
    """The standing within each field group, for the author's field page.

    stats["field_percentiles"] (GS mode; see
    bigquery/gs_statistics/ranked_author_pip_scores_current.sql and
    ranked_author_current.sql) lists every field group with the career-start window
    of its peers, their count, and the author's PiP and metric percentiles among
    them. The page starts on `requested` (the ?field= URL parameter) when that group
    can be ranked, else on the author's own group (field_group), else on nothing,
    so the viewer picks.

    Returns None when the cache entry has no field percentiles (S2 mode, no
    PiP score, or an entry cached before field percentiles existed).
    """
    choices = []
    for row in stats.get("field_percentiles") or []:
        if not isinstance(row, dict):
            continue
        name = _text(row.get("field_group"))
        if not name:
            continue
        pct = _number(row.get("percentile"))
        peers = _number(row.get("peer_count"))
        rankable = pct is not None and bool(peers)
        field_pip_score = _number(row.get("field_pip_score")) if rankable else None
        field_standing = _standing_curve(row.get("field_pip_standing")) if rankable else None
        choices.append({
            "name": name,
            "rankable": rankable,
            "phrase": standing_phrase(pct) if rankable else None,
            "position": round(100 * pct, 1) if rankable else None,
            "ordinal": ordinal_percentile(pct) if rankable else None,
            "peers": int(peers) if rankable else 0,
            "cohort": _career_window(row.get("cohort_start"), row.get("cohort_end")),
            "field_pip_score": field_pip_score,
            "has_field_pip": rankable and field_pip_score is not None,
            "standing_curve": field_standing,
            "metrics": _metric_rows(stats, row) if rankable else [],
        })
    if not choices:
        return None
    by_name = {c["name"]: c for c in choices}
    own = _text(stats.get("field_group"))
    own = own if own in by_name else None
    requested = _text(requested)
    if requested in by_name and by_name[requested]["rankable"]:
        selected = requested
    elif own and by_name[own]["rankable"]:
        selected = own
    else:
        selected = None
    return {
        "choices": choices,
        "own": own,
        "own_from_coauthors": _text(stats.get("field_source")) == "coauthors",
        "own_from_venues": _text(stats.get("field_source")) == "venues",
        "selected": selected,
        "current": by_name.get(selected),
    }


def build_standing(stats, data_source):
    """Collect what the results page headline and metric scale need.

    Everything comes from the author stats document, so the page stays
    consistent even when the publication list failed to load. Uses `pip_score`
    and `pip_score_percentile` when present, falling back to `pip_auc_score`
    and `pip_auc_score_percentile` only for S2 mode or legacy cache entries
    not yet refreshed after the PiP migration (labeled `PiP-AUC` so the two
    metrics are never confused).

    Args:
        stats: cached author stats (percentiles as 0-1 fractions).
        data_source: "gs" or "s2"; picks the wording of the comparison group.
    """
    first_year = _number(stats.get("year_of_first_pub"))
    first_year = int(first_year) if first_year is not None else None
    if data_source == "gs":
        group = "tracked active authors"
    else:
        group = "active Semantic Scholar authors"
    # year_of_first_pub is the career-start year (in GS it skips stray early
    # items), matching the "Career start" label in the page header.
    cohort = f"whose career started in {first_year}" if first_year else None

    pip_auc_score = _number(stats.get("pip_auc_score"))
    if "pip_score" in stats:
        pip_score = _number(stats.get("pip_score"))
        pip_pct = _number(stats.get("pip_score_percentile"))
        has_pip = pip_score is not None and pip_pct is not None
        score_label = "PiP"
    else:
        pip_score = pip_auc_score
        pip_pct = _number(stats.get("pip_auc_score_percentile"))
        has_pip = pip_score is not None and pip_pct is not None
        score_label = "PiP-AUC" if has_pip else "PiP"

    metrics = _metric_rows(stats, stats)
    # The field comparison lives on its own page; the results page links to it,
    # naming the author's own field when there is one.
    fields = field_comparison(stats) if has_pip else None

    return {
        "name": stats.get("name") or "This author",
        "group": group,
        "cohort": cohort,
        "has_pip": has_pip,
        "score_label": score_label,
        "pip_score": pip_score if has_pip else None,
        "pip_auc_score": pip_auc_score,
        "standing_curve": _standing_curve(stats.get("pip_standing")),
        "phrase": standing_phrase(pip_pct) if has_pip else None,
        "pip_position": round(100 * float(pip_pct), 1) if has_pip else None,
        "pip_ordinal": ordinal_percentile(pip_pct) if has_pip else None,
        "field_link": {"own": fields["own"]} if fields else None,
        "metrics": metrics,
        "num_cited": int(_number(stats.get("total_publications_with_citations")) or 0),
        "num_records": int(_number(stats.get("total_publications")) or 0),
    }


def citation_text(standing, calculated_at=None):
    """One line for citing a profile, without the address (the page appends its own).

    "Ada Lovelace: PiP 0.6752, at the 69.2nd percentile of tracked active authors whose
    career started in 2001. PiP Score (pip-score.org), statistics of 2026-12-17."
    None when the profile has no score to cite.
    """
    if not standing or not standing.get("has_pip"):
        return None
    text = (f"{standing['name']}: {standing['score_label']} {standing['pip_score']:.4f}, "
            f"{standing['phrase']} of {standing['group']}")
    if standing.get("cohort"):
        text += f" {standing['cohort']}"
    text += ". PiP Score (pip-score.org)"
    if calculated_at is not None and hasattr(calculated_at, "strftime"):
        text += f", statistics of {calculated_at.strftime('%Y-%m-%d')}"
    return text + "."


def _parse_utc_dt(value):
    """Parse a datetime or ISO timestamp string into a UTC-aware datetime, or None."""
    if value is None or isinstance(value, (float, Undefined)):
        return None
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc) if value.tzinfo else value.replace(tzinfo=timezone.utc)
    text = str(value).strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def build_confidence(stats, pub_stats=None, data_source="gs", now=None, selected_field=None):
    """Assess profile data quality and return a transparent confidence summary.

    Uses only fields already present on cached author stats and publication rows:
    active benchmark threshold, publication sample size, career-start cohort (and
    excluded stray pre-career works), snapshot age, verified email domain, title
    and venue completeness, and field peer cohort size.

    Returns a dict with:
      - level: "high" | "medium" | "low"
      - label: "High confidence" | "Medium confidence" | "Low confidence"
      - summary: short one-line summary for collapsed UI headers
      - signals: ordered list of {status: "good"|"note"|"warn", label, detail}
      - warn_count, note_count, good_count
    """
    stats = stats or {}
    now_dt = _parse_utc_dt(now) or datetime.now(timezone.utc)
    signals = []

    hindex = _number(stats.get("hindex"))
    num_cited = _number(stats.get("total_publications_with_citations"))
    first_year = _number(stats.get("year_of_first_pub"))
    below_benchmark = (hindex is not None and hindex < 3) or (num_cited is not None and num_cited < 3)

    # 1. Benchmark & publication sample size
    if below_benchmark:
        signals.append({
            "status": "warn",
            "label": "Benchmark threshold",
            "detail": (
                "Below the active-author benchmark (h-index ≥ 3 and ≥ 3 cited works); "
                "percentiles are indicative only."
            ),
        })
    elif num_cited is not None and num_cited < 5:
        signals.append({
            "status": "warn",
            "label": "Publication sample",
            "detail": (
                f"Very small sample ({int(num_cited)} cited works) — "
                "individual papers have a large effect on percentiles."
            ),
        })
    elif num_cited is not None and num_cited < 10:
        signals.append({
            "status": "note",
            "label": "Publication sample",
            "detail": (
                f"Small sample ({int(num_cited)} cited works) — "
                "individual papers can noticeably shift percentiles."
            ),
        })
    elif num_cited is not None:
        signals.append({
            "status": "good",
            "label": "Publication sample",
            "detail": f"{int(num_cited):,} cited works scored against same-year peers.",
        })

    valid_pubs = [p for p in pub_stats if isinstance(p, dict)] if isinstance(pub_stats, list) else []

    # 2. Career-start cohort & stray pre-career works
    if first_year is None:
        signals.append({
            "status": "warn",
            "label": "Career-start cohort",
            "detail": "No career-start year available; cannot place into a career-stage cohort.",
        })
    else:
        start_int = int(first_year)
        earlier_works = 0
        for p in valid_pubs:
            py = _number(p.get("pub_year"))
            if py is not None and int(py) < start_int:
                earlier_works += 1
        if earlier_works > 0:
            noun = "work" if earlier_works == 1 else "works"
            signals.append({
                "status": "note",
                "label": "Career-start cohort",
                "detail": (
                    f"Career start estimated as {start_int} ({earlier_works} earlier {noun} "
                    "ignored when estimating career start as likely misdated or namesake entries, "
                    "though they remain in the publication list and score)."
                ),
            })
        else:
            signals.append({
                "status": "good",
                "label": "Career-start cohort",
                "detail": f"Compared with active peers whose career started in {start_int}.",
            })

    # 3. Profile snapshot freshness
    crawled_dt = _parse_utc_dt(stats.get("last_updated"))
    if crawled_dt is not None:
        age_days = max(0, (now_dt - crawled_dt).days)
        date_str = crawled_dt.strftime("%Y-%m-%d")
        if age_days <= 90:
            day_word = "day" if age_days == 1 else "days"
            signals.append({
                "status": "good",
                "label": "Profile freshness",
                "detail": f"Recent profile snapshot (crawled {date_str}, {age_days} {day_word} ago).",
            })
        elif age_days <= 270:
            months = max(3, round(age_days / 30))
            signals.append({
                "status": "note",
                "label": "Profile freshness",
                "detail": (
                    f"Profile snapshot is ~{months} months old (crawled {date_str}); "
                    "recent papers or citations may not appear yet."
                ),
            })
        else:
            months = max(9, round(age_days / 30))
            signals.append({
                "status": "warn",
                "label": "Profile freshness",
                "detail": (
                    f"Profile snapshot is ~{months} months old (crawled {date_str}) — "
                    "over 9 months stale."
                ),
            })

    # 4. Identity verification (GS mode)
    if data_source == "gs":
        email_domain = _text(stats.get("email_domain"))
        if email_domain:
            signals.append({
                "status": "good",
                "label": "Profile identity",
                "detail": f"Verified institutional email domain on Google Scholar ({email_domain}).",
            })
        else:
            signals.append({
                "status": "note",
                "label": "Profile identity",
                "detail": (
                    "No verified institutional email domain on Google Scholar — "
                    "confirm authorship if the name is common."
                ),
            })

    # 5. Publication title & venue completeness (when pub_stats provided)
    # Cached rows from cache_layer store the venue inside "citation" (GS: venue or
    # bare pub_year; S2: "venue, year" or bare year) rather than a separate "venue" key.
    def _pub_venue(pub):
        explicit = _text(pub.get("venue"))
        if explicit:
            return explicit
        citation = _text(pub.get("citation"))
        if not citation:
            return None
        py = _number(pub.get("pub_year"))
        if py is not None:
            stripped = re.sub(rf"[,\s]*\b{int(py)}\s*$", "", citation).strip()
            return stripped or None
        return citation

    if valid_pubs:
        total_p = len(valid_pubs)
        untitled = 0
        missing_venue = 0
        for p in valid_pubs:
            title = _text(p.get("title"))
            if not title or title.lower() == "untitled":
                untitled += 1
            if not _pub_venue(p):
                missing_venue += 1
        untitled_share = untitled / total_p
        if untitled > 0 and untitled_share >= 0.10:
            signals.append({
                "status": "warn" if untitled_share >= 0.20 else "note",
                "label": "Publication titles",
                "detail": (
                    f"{untitled} of {total_p} scored works lack titles in this snapshot "
                    "(scores are unaffected, only display labels)."
                ),
            })
        venue_share = missing_venue / total_p
        if venue_share >= 0.40:
            signals.append({
                "status": "note",
                "label": "Venue metadata",
                "detail": (
                    f"{round(100 * venue_share)}% of scored works have no venue listed "
                    "on Google Scholar."
                ),
            })

    # 6. Field classification & peer cohort size (GS mode)
    field_rows = stats.get("field_percentiles")
    if data_source == "gs" and isinstance(field_rows, list) and field_rows:
        own = _text(stats.get("field_group"))
        target = _text(selected_field) or own
        target_row = None
        if target:
            for row in field_rows:
                if isinstance(row, dict) and _text(row.get("field_group")) == target:
                    target_row = row
                    break
        if target and target_row:
            peers = int(_number(target_row.get("peer_count")) or 0)
            cohort = _career_window(target_row.get("cohort_start"), target_row.get("cohort_end"))
            field_src = _text(stats.get("field_source")) if target == own else None
            if field_src == "coauthors":
                src = " (inferred from co-authors)"
            elif field_src == "venues":
                src = " (inferred from publication venues)"
            else:
                src = ""
            if peers >= 100:
                signals.append({
                    "status": "good",
                    "label": "Field benchmark",
                    "detail": f"{peers:,} active peers in {target}{src}{(' ' + cohort) if cohort else ''}.",
                })
            elif peers >= 30:
                signals.append({
                    "status": "note",
                    "label": "Field benchmark",
                    "detail": f"Smaller field cohort ({peers:,} active peers in {target}{src}{(', ' + cohort) if cohort else ''}).",
                })
            else:
                signals.append({
                    "status": "note",
                    "label": "Field benchmark",
                    "detail": f"Too few active peers ({peers}) in {target} near this career start for a field percentile.",
                })
        else:
            signals.append({
                "status": "note",
                "label": "Field benchmark",
                "detail": "No recognized field tags on Google Scholar — select a field manually on the field comparison page.",
            })

    warn_count = sum(1 for s in signals if s["status"] == "warn")
    note_count = sum(1 for s in signals if s["status"] == "note")
    good_count = sum(1 for s in signals if s["status"] == "good")

    if warn_count >= 2 or below_benchmark or first_year is None:
        level, label = "low", "Low confidence"
    elif warn_count == 1 or note_count >= 2:
        level, label = "medium", "Medium confidence"
    else:
        level, label = "high", "High confidence"

    parts = []
    if warn_count:
        parts.append(f"{warn_count} caveat{'s' if warn_count != 1 else ''}")
    if note_count:
        parts.append(f"{note_count} note{'s' if note_count != 1 else ''}")
    summary = " · ".join(parts) if parts else f"All {good_count} checks strong"

    return {
        "level": level,
        "label": label,
        "summary": summary,
        "signals": signals,
        "warn_count": warn_count,
        "note_count": note_count,
        "good_count": good_count,
    }

