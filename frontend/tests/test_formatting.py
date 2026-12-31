"""Tests for the plain-language percentile formatting on the results page."""

import bisect
import math

from jinja2 import Undefined
import pytest

from frontend.formatting import (
    build_standing,
    field_comparison,
    ordinal_percentile,
    percentile_text,
    percentile_value,
    score_text,
    standing_phrase,
)


@pytest.mark.parametrize("fraction, expected", [
    (0.771, "77.1st"),
    (0.86, "86.0th"),    # always one decimal
    (0.682, "68.2nd"),
    (0.453, "45.3rd"),
    (0.7994, "79.9th"),
    (0.11, "11.0th"),
    (0.12, "12.0th"),
    (0.13, "13.0th"),
    (0.112, "11.2nd"),
    (0.21, "21.0th"),
    (0.211, "21.1st"),
    (0.913, "91.3rd"),
    (0.022, "2.2nd"),
])
def test_ordinal_percentile(fraction, expected):
    assert ordinal_percentile(fraction) == expected


@pytest.mark.parametrize("fraction, expected", [
    (0.7534, 75.3),
    (0.29, 29.0),        # 100 * 0.29 is 28.999... in floating point
    (0.9996, 99.9),      # the top of a cohort reads 99.9th, not 100th
    (1.0, 99.9),
    (0.0, 0.1),          # and the bottom 0.1st, not 0th
    (None, None),
    (float("nan"), None),  # cached for authors without a PiP score
    (float("inf"), None),
])
def test_percentile_value_rounds_to_one_decimal_and_clamps(fraction, expected):
    assert percentile_value(fraction) == expected


def test_percentile_text_keeps_one_decimal_for_table_columns():
    assert percentile_text(0.753) == "75.3"
    assert percentile_text(0.86) == "86.0"
    assert percentile_text(float("nan")) == "" and percentile_text(None) == ""
    assert percentile_text(Undefined()) == ""
    assert ordinal_percentile(float("nan")) == ""


def test_score_text_formats_zero_and_rejects_missing():
    assert score_text(0.595) == "0.5950"
    assert score_text(0.0) == "0.0000"
    assert score_text(0) == "0.0000"
    assert score_text(None) == ""
    assert score_text(float("nan")) == ""
    assert score_text(float("inf")) == ""
    assert score_text(Undefined()) == ""


def test_standing_phrase_is_a_percentile_on_both_sides_of_the_median():
    assert standing_phrase(0.771) == "at the 77.1st percentile"
    assert standing_phrase(0.5) == "at the 50.0th percentile"
    assert standing_phrase(0.312) == "at the 31.2nd percentile"
    assert standing_phrase(None) is None
    assert ordinal_percentile(None) == ""


CURVE_40 = [round(1.0 - j / 50, 6) for j in range(40)]

MILANFAR = {
    "name": "Peyman Milanfar",
    "citedby": 38080, "citedby_percentile": 0.799,
    "hindex": 90, "hindex_percentile": 0.86,
    "i10index": 172, "i10index_percentile": 0.707,
    "total_publications": 282,
    "total_publications_with_citations": 237,
    "total_publications_with_citations_percentile": 0.682,
    "pip_score": 0.5123, "pip_score_percentile": 0.812,
    "pip_standing": CURVE_40,
    "pip_auc_score": 0.4272, "pip_auc_score_percentile": 0.771,
    "year_of_first_pub": 1990,
}


def test_build_standing_gs_wording_and_metric_order():
    s = build_standing(MILANFAR, "gs")
    assert s["phrase"] == "at the 81.2nd percentile"
    assert s["group"] == "tracked active authors"
    assert s["cohort"] == "whose career started in 1990"
    assert s["pip_ordinal"] == "81.2nd"
    assert s["score_label"] == "PiP"
    assert s["pip_score"] == 0.5123
    assert s["pip_auc_score"] == 0.4272
    assert s["standing_curve"] == CURVE_40
    assert [m["label"] for m in s["metrics"]] == [
        "h-index", "Total citations", "i10-index", "Cited publications"]
    assert s["metrics"][0]["ordinal"] == "86.0th"
    assert s["metrics"][3]["value"] == 237
    assert (s["num_cited"], s["num_records"]) == (237, 282)


def test_build_standing_zero_pip_score_is_valid():
    stats = dict(MILANFAR, pip_score=0.0, pip_score_percentile=0.052)
    s = build_standing(stats, "gs")
    assert s["has_pip"] is True
    assert s["score_label"] == "PiP"
    assert s["pip_score"] == 0.0
    assert s["phrase"] == "at the 5.2nd percentile"


def test_build_standing_legacy_fallback_without_pip_score():
    legacy = {k: v for k, v in MILANFAR.items()
              if k not in ("pip_score", "pip_score_percentile", "pip_standing")}
    s = build_standing(legacy, "s2")
    assert s["has_pip"] is True
    assert s["score_label"] == "PiP-AUC"
    assert s["pip_score"] == 0.4272
    assert s["pip_ordinal"] == "77.1st"
    assert s["standing_curve"] is None


def test_build_standing_s2_wording():
    s = build_standing(MILANFAR, "s2")
    assert s["group"] == "active Semantic Scholar authors"
    assert s["cohort"] == "whose career started in 1990"


def _row(group, pct, peers=200, start=1988, end=1992):
    return {"field_group": group, "cohort_start": start, "cohort_end": end,
            "peer_count": peers, "percentile": pct}


FIELDS = {
    "field_group": "Computer Science", "field_source": "interests",
    "field_percentiles": [
        dict(_row("Computer Science", 0.6547, peers=412), hindex_percentile=0.73, citedby_percentile=0.82),
        _row("Economics & Business", 0.95, peers=243, start=1990, end=1990),
        _row("Physics & Astronomy", None, peers=21),  # window too thin to rank
    ],
}


def test_field_comparison_starts_on_the_authors_field():
    fc = field_comparison(dict(MILANFAR, **FIELDS))
    assert fc["own"] == "Computer Science" and fc["selected"] == "Computer Science"
    assert fc["own_from_coauthors"] is False
    assert fc["current"] == {
        "name": "Computer Science", "rankable": True, "phrase": "at the 65.5th percentile",
        "position": 65.5, "ordinal": "65.5th", "peers": 412,
        "cohort": "whose career started 1988\u20131992",
        "field_pip_score": None,
        "has_field_pip": False,
        "standing_curve": None,
        "metrics": [  # h-index and citations among the same peers; others not in this entry
            {"label": "h-index", "help": "Largest h such that h publications have at least h citations.",
             "value": 90, "position": 73.0, "ordinal": "73.0th"},
            {"label": "Total citations", "help": "Citations across all publications on the profile.",
             "value": 38080, "position": 82.0, "ordinal": "82.0th"},
        ],
    }
    assert [c["name"] for c in fc["choices"]] == [
        "Computer Science", "Economics & Business", "Physics & Astronomy"]
    econ, physics = fc["choices"][1], fc["choices"][2]
    assert econ["phrase"] == "at the 95.0th percentile" and econ["cohort"] == "whose career started in 1990"
    assert econ["metrics"] == []  # PiP only for that field
    assert physics["rankable"] is False and physics["phrase"] is None and physics["metrics"] == []


def test_field_comparison_parses_field_pip_score_and_standing_curve():
    curve = [round(0.85 - j * 0.005, 4) for j in range(40)]
    stats = dict(
        MILANFAR,
        field_group="Economics & Business",
        field_source="interests",
        field_percentiles=[
            dict(_row("Economics & Business", 0.903, peers=260),
                 field_pip_score=0.8835, field_pip_standing=curve),
            # Unrankable field drops score and curve even if present in payload.
            dict(_row("Physics & Astronomy", None, peers=12),
                 field_pip_score=0.4, field_pip_standing=curve),
        ],
    )
    fc = field_comparison(stats)
    assert fc["current"]["has_field_pip"] is True
    assert fc["current"]["field_pip_score"] == 0.8835
    assert fc["current"]["standing_curve"] == curve
    phys = fc["choices"][1]
    assert phys["has_field_pip"] is False
    assert phys["field_pip_score"] is None
    assert phys["standing_curve"] is None


def test_field_comparison_honours_a_requested_field():
    stats = dict(MILANFAR, **FIELDS)
    assert field_comparison(stats, "Economics & Business")["selected"] == "Economics & Business"
    # Unknown or unrankable requests fall back to the author's own field
    for bad in ("Astrology", "Physics & Astronomy", "", None):
        assert field_comparison(stats, bad)["selected"] == "Computer Science"


def test_field_comparison_without_an_own_field_waits_for_a_choice():
    # Firestore keeps a NULL field_group as NaN
    stats = dict(MILANFAR, **dict(FIELDS, field_group=float("nan"), field_source=float("nan")))
    fc = field_comparison(stats)
    assert fc["own"] is None and fc["selected"] is None and fc["current"] is None
    assert field_comparison(stats, "Economics & Business")["selected"] == "Economics & Business"
    # Own field present but too thin to rank: nothing selected either
    thin = dict(FIELDS, field_group="Physics & Astronomy", field_source="coauthors")
    fc = field_comparison(thin)
    assert fc["own"] == "Physics & Astronomy" and fc["own_from_coauthors"] is True
    assert fc["selected"] is None


def test_field_link_on_the_results_page():
    assert build_standing(dict(MILANFAR, **FIELDS), "gs")["field_link"] == {"own": "Computer Science"}
    no_own = dict(MILANFAR, **dict(FIELDS, field_group=float("nan")))
    assert build_standing(no_own, "gs")["field_link"] == {"own": None}
    assert build_standing(MILANFAR, "gs")["field_link"] is None  # cached before field percentiles
    assert field_comparison(dict(FIELDS, field_percentiles=[])) is None
    # No overall PiP score: no field link either
    assert build_standing(dict(MILANFAR, **FIELDS, pip_score=None), "gs")["field_link"] is None


def test_build_standing_treats_nan_as_missing():
    # When pip_score is present as NaN, do NOT silently fall back to pip_auc_score.
    stats = dict(MILANFAR, pip_score=float("nan"), pip_score_percentile=float("nan"),
                 hindex_percentile=float("nan"), year_of_first_pub=None)
    s = build_standing(stats, "gs")
    assert s["has_pip"] is False
    assert s["score_label"] == "PiP"
    assert s["phrase"] is None and s["pip_score"] is None
    assert s["cohort"] is None
    assert "h-index" not in [m["label"] for m in s["metrics"]]


def test_pip_sql_lookup_matches_paper_sym_tau50_formula():
    """Verify the dist_pip_thresholds lookups (RANGE_BUCKET(n_j - 1, m_arr) and
    RANGE_BUCKET(n_j, m_arr)) match the mid-rank standing of 14_gs_variant_impact.sql."""
    # Active peers in cohort 2010: each entry is a list of paper citation percentiles in [0, 1].
    cohort_peers = {
        "peer_zero_high": [0.10, 0.22, 0.49],               # all below 0.50 -> tied at zero above the cutoff
        "peer_tie_a": [0.20, 0.50, 0.75, 0.99],
        "peer_tie_b": [0.30, 0.51, 0.76, 0.98],             # ties peer_tie_a at j=20, 30, 39
        "peer_prolific": [0.55, 0.60, 0.70, 0.80, 0.92, 1.0],
        "peer_modest": [0.05, 0.40, 0.52],
    }
    # Include a non-cohort author (e.g. hindex < 3) whose papers exceed every peer at j=39.
    all_authors = dict(cohort_peers, outsider=[0.99, 0.995, 1.0])

    def paper_class(y):
        return min(39, int(math.floor(40.0 * y)))

    # Build dist_pip_thresholds arrays exactly as bigquery/gs_statistics/dist_pip_thresholds.sql
    cohort_size = len(cohort_peers)
    dist = {}
    for j in range(40):
        counts = {}
        for papers in cohort_peers.values():
            m = sum(1 for y in papers if paper_class(y) >= j)
            counts[m] = counts.get(m, 0) + 1
        m_arr = sorted(counts)
        cum_arr = []
        running = 0
        for m in m_arr:
            running += counts[m]
            cum_arr.append(running)
        dist[j] = (m_arr, cum_arr)

    # BigQuery RANGE_BUCKET(x, arr) == bisect.bisect_right(arr, x)
    def sql_lookup(papers):
        curve = []
        for j in range(40):
            n_j = sum(1 for y in papers if paper_class(y) >= j)
            m_arr, cum_arr = dist[j]
            idx = bisect.bisect_right(m_arr, n_j - 1)  # 1-based SAFE_ORDINAL index
            strictly_below = cum_arr[idx - 1] if idx >= 1 else 0
            idx = bisect.bisect_right(m_arr, n_j)
            at_most = cum_arr[idx - 1] if idx >= 1 else 0
            curve.append((strictly_below + at_most) / (2 * cohort_size))
        pip_50 = round(sum(curve[20:]) / 20.0, 4)
        return curve, pip_50

    # Reference formula from paper/sql/14_gs_variant_impact.sql (sym_tau50):
    # g(n_j) = share of cohort peers with count < n_j plus half the share with count == n_j
    # (a tie counts one half, also at n_j == 0).
    def paper_direct(papers):
        curve = []
        for j in range(40):
            n_j = sum(1 for y in papers if paper_class(y) >= j)
            peer_counts = [sum(1 for y in peer_papers if paper_class(y) >= j)
                           for peer_papers in cohort_peers.values()]
            below = sum(1 for m in peer_counts if m < n_j)
            tied = sum(1 for m in peer_counts if m == n_j)
            curve.append((below + 0.5 * tied) / cohort_size)
        pip_50 = round(sum(curve[20:]) / 20.0, 4)
        return curve, pip_50

    for author_id, papers in all_authors.items():
        got_curve, got_pip = sql_lookup(papers)
        exp_curve, exp_pip = paper_direct(papers)
        assert got_curve == pytest.approx(exp_curve), author_id
        assert got_pip == exp_pip, author_id
    # A peer with no paper >= 0.50 stands at half the share of peers with none at each class:
    # alone at j = 20 (0.5 / 5), and with peer_modest at j = 21 (1 / 5)
    zero_curve, zero_pip = sql_lookup(cohort_peers["peer_zero_high"])
    assert zero_curve[20] == pytest.approx(0.1) and zero_curve[21] == pytest.approx(0.2)
    assert 0 < zero_pip < min(sql_lookup(p)[1] for k, p in cohort_peers.items() if k != "peer_zero_high")
    # A tie counts one half, so the peers' standings average exactly 0.5 at every class
    for j in range(40):
        assert sum(sql_lookup(p)[0][j] for p in cohort_peers.values()) / cohort_size == pytest.approx(0.5)
    # The outsider (not a peer) beats every peer at j = 39 and ties with none
    assert sql_lookup(all_authors["outsider"])[0][39] == 1.0
    # Peers tied across all classes >= 20 receive identical high-half standing and PiP score
    assert sql_lookup(cohort_peers["peer_tie_a"])[0][20:] == sql_lookup(cohort_peers["peer_tie_b"])[0][20:]
    assert sql_lookup(cohort_peers["peer_tie_a"])[1] == sql_lookup(cohort_peers["peer_tie_b"])[1]
    # Outsider exceeding every peer at j=39 gets g_39 == 1.0
    assert sql_lookup(all_authors["outsider"])[0][39] == 1.0


def test_build_confidence_high_profile():
    from datetime import datetime, timezone
    from frontend.formatting import build_confidence

    now = datetime(2026, 12, 30, 12, 0, tzinfo=timezone.utc)
    stats = dict(
        MILANFAR,
        **FIELDS,
        email_domain="google.com",
        last_updated="2026-12-20T00:00:00+00:00",
    )
    # Match actual cache_layer schema: venue arrives in "citation" (no "venue" key).
    pubs = [
        {"title": f"Paper {i}", "citation": f"IEEE TPAMI, {2000 + i}", "pub_year": 2000 + i}
        for i in range(10)
    ]
    conf = build_confidence(stats, pubs, data_source="gs", now=now)
    assert conf["level"] == "high"
    assert conf["label"] == "High confidence"
    assert conf["warn_count"] == 0
    assert conf["note_count"] == 0
    assert conf["summary"] == f"All {conf['good_count']} checks strong"
    assert any("google.com" in s["detail"] for s in conf["signals"])
    assert any("10 days ago" in s["detail"] for s in conf["signals"])
    assert not any("no venue listed" in s["detail"] for s in conf["signals"])


def test_build_confidence_medium_for_notes_or_single_caveat():
    from datetime import datetime, timezone
    from frontend.formatting import build_confidence

    now = datetime(2026, 12, 30, 12, 0, tzinfo=timezone.utc)
    # 1) Two minor notes: aging snapshot (150d) + unverified email -> Medium
    # Bare pub_year in "citation" (when BQ venue is NULL) counts as missing venue.
    stats = dict(
        MILANFAR,
        **FIELDS,
        email_domain=None,
        last_updated="2026-08-01T00:00:00+00:00",
    )
    pubs = [
        {"title": "Stray 1975 report", "citation": "1975", "pub_year": 1975},
        {"title": "Real 2005 paper", "citation": "2005", "pub_year": 2005},
    ]
    conf = build_confidence(stats, pubs, data_source="gs", now=now)
    assert conf["level"] == "medium"
    assert conf["warn_count"] == 0
    assert conf["note_count"] >= 2
    assert any(
        "ignored when estimating career start" in s["detail"]
        and "remain in the publication list and score" in s["detail"]
        for s in conf["signals"]
    )
    assert any("no venue listed" in s["detail"] for s in conf["signals"])

    # 2) One major caveat (snapshot > 9 months old) with otherwise clean profile -> Medium
    stale_stats = dict(
        MILANFAR,
        **FIELDS,
        email_domain="nyu.edu",
        last_updated="2026-01-15T00:00:00+00:00",
    )
    stale_conf = build_confidence(stale_stats, None, data_source="gs", now=now)
    assert stale_conf["level"] == "medium"
    assert stale_conf["warn_count"] == 1
    assert "1 caveat" in stale_conf["summary"]


def test_build_confidence_low_below_benchmark_or_multiple_caveats():
    from datetime import datetime, timezone
    from frontend.formatting import build_confidence

    now = datetime(2026, 12, 30, 12, 0, tzinfo=timezone.utc)
    # Below active benchmark (hindex < 3)
    junior = dict(
        MILANFAR,
        hindex=2,
        total_publications_with_citations=2,
        email_domain="nyu.edu",
        last_updated="2026-12-25T00:00:00+00:00",
    )
    conf_junior = build_confidence(junior, None, data_source="gs", now=now)
    assert conf_junior["level"] == "low"
    assert any("Below the active-author benchmark" in s["detail"] for s in conf_junior["signals"])

    # Multiple major caveats: stale snapshot (>270d) + >=20% untitled works
    messy = dict(
        MILANFAR,
        email_domain="nyu.edu",
        last_updated="2025-11-01T00:00:00+00:00",
    )
    untitled_pubs = [
        {"title": "Untitled", "citation": "Conf, 2005", "pub_year": 2005},
        {"title": "", "citation": "Conf, 2006", "pub_year": 2006},
        {"title": "Titled Paper", "citation": "Conf, 2007", "pub_year": 2007},
    ]
    conf_messy = build_confidence(messy, untitled_pubs, data_source="gs", now=now)
    assert conf_messy["level"] == "low"
    assert conf_messy["warn_count"] >= 2
    assert any("lack titles" in s["detail"] for s in conf_messy["signals"])


def test_venue_field_source_in_comparison_and_confidence():
    from datetime import datetime, timezone
    from frontend.formatting import build_confidence

    now = datetime(2026, 12, 30, 12, 0, tzinfo=timezone.utc)
    stats = dict(
        MILANFAR,
        **dict(FIELDS, field_group="Computer Science", field_source="venues"),
        email_domain="nyu.edu",
        last_updated="2026-12-20T00:00:00+00:00",
    )
    fc = field_comparison(stats)
    assert fc["own"] == "Computer Science"
    assert fc["own_from_venues"] is True
    assert fc["own_from_coauthors"] is False
    conf = build_confidence(stats, None, data_source="gs", now=now)
    assert any("inferred from publication venues" in s["detail"] for s in conf["signals"])

