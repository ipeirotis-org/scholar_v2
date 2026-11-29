"""Pedagogical 4-panel walkthrough figure for the lecture version of the manuscript (lecture-carbon.tex).

Builds fig_pip_lecture.{pdf,png} from paper/figures/data/fig3_curves.csv without modifying any existing figures used by main.tex.
Run: python3 paper/figures/make_lecture_figures.py
"""
import csv
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib import font_manager

HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(HERE, "data")

BLUE, ORANGE, AQUA = "#2a78d6", "#eb6834", "#1baf7a"
BLUE_LIGHT, ORANGE_LIGHT = "#cfe0f6", "#f9d8c8"
INK, INK2, INK3 = "#0b0b0b", "#52514e", "#8a8984"
GRID, SHADE, SURFACE = "#e6e5e1", "#f1f0ec", "#ffffff"


def read(name):
    with open(os.path.join(DATA, name)) as f:
        return list(csv.DictReader(f))


def setup():
    names = {f.name for f in font_manager.fontManager.ttflist}
    plt.rcParams.update({
        "font.family": "Inter" if "Inter" in names else "DejaVu Sans",
        "font.size": 8,
        "axes.titlesize": 8.2,
        "axes.labelsize": 8,
        "xtick.labelsize": 7.5,
        "ytick.labelsize": 7.5,
        "axes.edgecolor": INK3,
        "axes.labelcolor": INK2,
        "xtick.color": INK2,
        "ytick.color": INK2,
        "text.color": INK,
        "pdf.fonttype": 42,
        "legend.frameon": False,
        "legend.fontsize": 7,
    })


def clean(ax, title=None, grid_axis="y", titlesize=8.0):
    ax.set_facecolor(SURFACE)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    if grid_axis:
        ax.grid(axis=grid_axis, color=GRID, linewidth=0.6)
    ax.set_axisbelow(True)
    if title:
        ax.set_title(title, loc="left", color=INK, fontweight="semibold", pad=6, fontsize=titlesize)


def dots(ax, x, y, color, **kw):
    ax.plot(
        x, y, linestyle="none",
        marker=kw.pop("marker", "o"),
        markersize=kw.pop("ms", 4.6),
        markerfacecolor=color,
        markeredgecolor=SURFACE,
        markeredgewidth=1.0,
        zorder=kw.pop("zorder", 5),
        **kw,
    )


def build_walkthrough(
    stem: str,
    title_a: str,
    callout_a2: str,
    title_b: str,
):
    rows = read("fig3_curves.csv")
    pts = [r for r in rows if r["sym_tau50_quantile"] == "50"]
    pip = float(pts[0]["sym_tau50"])

    # Illustrative raw citations for the same 7-article scholar (1995 cohort, evaluated in 2005 at career age 10)
    raw_papers = [("#1", 22), ("#3", 11), ("#4", 8), ("#5", 6), ("#2", 3), ("#6", 2), ("#7", 1)]
    # Within-year citation percentiles: #1..#4 are >= 0.50; #5 sits just below 0.50 in [0.475, 0.50); #6, #7 < 0.50
    ys = [0.975, 0.925, 0.725, 0.625, 0.488, 0.350, 0.300]

    fig, axes = plt.subplots(2, 2, figsize=(7.0, 4.55), facecolor=SURFACE)
    ax_a, ax_b = axes[0]
    ax_c, ax_d = axes[1]

    # --- Panel (a): Raw citations vs. rank (why the h-index fails) ---
    clean(ax_a, title_a)
    for k, (lab, c_val) in enumerate(raw_papers, start=1):
        ax_a.bar(k - 1, c_val, width=1.0, align="edge", color=BLUE_LIGHT, edgecolor=SURFACE, linewidth=0.9, zorder=1)
    ax_a.fill_between([0, 4], [0, 0], [4, 4], color=ORANGE_LIGHT, linewidth=0, zorder=2)
    ax_a.plot([0, 4, 4], [4, 4, 0], color=ORANGE, linewidth=1.5, zorder=3)
    ax_a.text(2.0, 2.0, "h × h square\n(h = 4)", color=INK, fontsize=6.6, fontweight="semibold", ha="center", va="center", zorder=4)
    ax_a.step(range(len(raw_papers) + 1), [v for _, v in raw_papers] + [0], where="post", color=BLUE, linewidth=1.6, zorder=3)
    dots(ax_a, [k - 0.5 for k, (lab, _) in enumerate(raw_papers, start=1) if lab != "#2"],
         [v for lab, v in raw_papers if lab != "#2"], BLUE, ms=4.4)
    dots(ax_a, [4.5], [3], ORANGE, ms=5.2)
    for k, (lab, v) in enumerate(raw_papers, start=1):
        if lab == "#5":
            ax_a.text(k - 0.5, 4.90, lab, color=INK2, fontsize=6.3, ha="center", va="center", zorder=4)
        elif k <= 4:
            ax_a.text(k - 0.5, (4.0 + v) / 2, lab, color=INK2, fontsize=6.3, ha="center", va="center", zorder=4)
        elif lab == "#2":
            ax_a.text(k - 0.5, 1.45, lab, color=ORANGE, fontsize=6.5, fontweight="semibold", ha="center", va="center", zorder=4)
        else:
            ax_a.text(k - 0.5, v + 1.25, lab, color=INK2, fontsize=6.3, ha="center", va="center", zorder=4)
    ax_a.annotate(
        "excess citations on\ntop papers ignored",
        xy=(1.02, 16.0), xytext=(1.85, 19.2),
        color=INK2, fontsize=6.3, ha="left", va="center",
        arrowprops=dict(arrowstyle="->", color=INK3, linewidth=0.8, shrinkA=2, shrinkB=2),
    )
    ax_a.annotate(
        callout_a2,
        xy=(4.5, 3.45), xytext=(2.95, 10.9),
        color=ORANGE, fontsize=6.2, ha="left", va="center",
        arrowprops=dict(arrowstyle="->", color=ORANGE, linewidth=0.9, shrinkA=2, shrinkB=2),
    )
    ax_a.set_xlim(0, 8.2)
    ax_a.set_ylim(0, 24)
    ax_a.set_xticks([0, 2, 4, 6, 8])
    ax_a.set_yticks([0, 4, 10, 15, 20])
    ax_a.set_xlabel("Paper rank k (sorted by raw citations)")
    ax_a.set_ylabel("Raw citations")

    # --- Panel (b): Step 1 — Within-year paper percentiles ---
    clean(ax_b, title_b)
    for k, y in enumerate(ys, start=1):
        fill = BLUE_LIGHT if y >= 0.50 else SHADE
        ax_b.bar(k - 1, y, width=1.0, align="edge", color=fill, edgecolor=SURFACE, linewidth=0.9, zorder=1)
    ax_b.axhline(0.50, color=INK3, linewidth=0.95, linestyle=(0, (3, 2)), zorder=2)
    ax_b.text(8.05, 0.515, "cutoff τ = .50", color=INK2, fontsize=6.2, ha="right", va="bottom", zorder=4)
    ax_b.step(range(len(ys) + 1), ys + [0.0], where="post", color=BLUE, linewidth=1.6, zorder=3)
    dots(ax_b, [k - 0.5 for k in range(1, len(ys) + 1) if k != 2],
         [y for k, y in enumerate(ys, start=1) if k != 2], BLUE, ms=4.4)
    dots(ax_b, [1.5], [ys[1]], ORANGE, ms=5.2)
    for k, y in enumerate(ys, start=1):
        y_pos = 0.25 if y >= 0.50 else y / 2
        ax_b.text(
            k - 0.5, y_pos, f"#{k}",
            color=ORANGE if k == 2 else INK2,
            fontsize=6.5 if k == 2 else 6.3,
            fontweight="semibold" if k == 2 else "normal",
            ha="center", va="center", zorder=4,
        )
    ax_b.annotate(
        "recent paper #2 leaps\nto top 10% of its year",
        xy=(1.62, ys[1]), xytext=(2.75, 0.915),
        color=ORANGE, fontsize=6.3, ha="left", va="center",
        arrowprops=dict(arrowstyle="->", color=ORANGE, linewidth=0.9, shrinkA=2, shrinkB=2),
    )
    ax_b.annotate(
        "papers below τ = .50\nearn no credit (#5–#7)",
        xy=(5.5, 0.365), xytext=(4.35, 0.70),
        color=INK2, fontsize=6.2, ha="left", va="center",
        arrowprops=dict(arrowstyle="->", color=INK3, linewidth=0.8, shrinkA=2, shrinkB=2),
    )
    ax_b.set_xlim(0, 8.2)
    ax_b.set_ylim(0, 1.04)
    ax_b.set_xticks([0, 2, 4, 6, 8])
    ax_b.set_yticks([0, 0.25, 0.5, 0.75, 1.0])
    ax_b.set_yticklabels(["0", ".25", ".5", ".75", "1"])
    ax_b.set_xlabel("Paper rank k (sorted by within-year percentile)")
    ax_b.set_ylabel("Paper citation percentile")

    # Shared drop locations from fig3_curves.csv for panels (c) and (d)
    xs = [float(r["theta"]) for r in pts] + [1.0]
    ns = [int(r["n_j"]) for r in pts] + [int(pts[-1]["n_j"])]
    gs = [float(r["g_mid"]) for r in pts] + [float(pts[-1]["g_mid"])]
    n_at = {int(r["j"]): int(r["n_j"]) for r in pts}
    g_at = {int(r["j"]): float(r["g_mid"]) for r in pts}
    drops = []
    for j in range(40):
        d = n_at[j] - n_at.get(j + 1, 0)
        if d > 0:
            hi_rank = n_at[j]
            lo_rank = n_at.get(j + 1, 0) + 1
            lab = f"#{lo_rank}" if d == 1 else f"#{lo_rank}–{hi_rank}"
            drops.append(((j + 1) / 40, lab, n_at[j], n_at.get(j + 1, 0), g_at[j], g_at.get(j + 1, g_at[j])))

    # --- Panel (c): Step 2 — Count curve n(theta) across impact thresholds ---
    clean(ax_c, "(c) Step 2: count papers at each threshold\nQualifying paper count n(θ) from θ = 0 to 1")
    ax_c.axvspan(0, 0.5, color=SHADE, zorder=0, linewidth=0)
    ax_c.fill_between(xs, ns, step="post", where=[x >= 0.5 for x in xs], color=BLUE_LIGHT, linewidth=0, zorder=1)
    ax_c.step(xs, ns, where="post", color=BLUE, linewidth=1.6, zorder=3)
    for x_p, lab, n0, n1, _, _ in drops:
        ax_c.plot([x_p], [0.0], linestyle="none", marker="^", markersize=5.0,
                  markerfacecolor=ORANGE, markeredgecolor="none", zorder=6, clip_on=False)
        if n1 < n0 and x_p < 1.0:
            ax_c.plot([x_p, x_p], [n1, n0], color=ORANGE, linewidth=2.0, solid_capstyle="butt", zorder=5)
        if lab == "#6":
            x_lab, y_lab, box = x_p, 0.85, True
        elif lab == "#2":
            x_lab, y_lab, box = x_p - 0.012, 0.22, False
        elif lab == "#1":
            x_lab, y_lab, box = x_p - 0.008, 1.25, False
        else:
            x_lab, y_lab, box = x_p, 0.22, False
        bg = BLUE_LIGHT if x_p >= 0.5 else SHADE
        ax_c.text(
            x_lab, y_lab, lab, color=ORANGE, fontsize=5.8, fontweight="semibold",
            ha="center", va="bottom", zorder=6,
            bbox=dict(facecolor=bg, edgecolor="none", pad=0.2) if box else None,
        )
    dots(ax_c, [0.90], [2], AQUA, ms=5.4, zorder=6)
    ax_c.annotate(
        "at θ = .90 (top 10%): n(.90) = 2\n63% of peers have < 2; 14% have 2",
        xy=(0.90, 2.15), xytext=(0.40, 5.85),
        color=INK, fontsize=6.2, ha="left", va="center", zorder=6,
        bbox=dict(facecolor=SURFACE, edgecolor=GRID, boxstyle="round,pad=0.25", alpha=0.95),
        arrowprops=dict(arrowstyle="->", color=AQUA, linewidth=0.95, shrinkA=2, shrinkB=2),
    )
    ax_c.text(0.16, 1.55, "θ < τ:\nnot counted", color=INK2, fontsize=6.2, ha="center", va="bottom")
    ax_c.set_xlim(0, 1.0)
    ax_c.set_ylim(0, 8.0)
    ax_c.set_xticks([0, 0.25, 0.5, 0.75, 0.9, 1.0])
    ax_c.set_xticklabels(["0", ".25", ".5", ".75", ".9", "1"])
    ax_c.set_yticks([0, 2, 4, 6, 8])
    ax_c.set_xlabel("Paper percentile threshold θ")
    ax_c.set_ylabel("Papers at or above θ: n(θ)")

    # --- Panel (d): Step 3 — Peer standing curve g(theta) and PiP ---
    clean(ax_d, f"(d) Step 3: rank against peers & average\nStanding curve g(θ), giving PiP = {pip:.2f}")
    ax_d.axvspan(0, 0.5, color=SHADE, zorder=0, linewidth=0)
    ax_d.fill_between(xs, gs, step="post", where=[x >= 0.5 for x in xs], color=BLUE_LIGHT, linewidth=0, zorder=1)
    ax_d.step(xs, gs, where="post", color=BLUE, linewidth=1.6, zorder=3)
    ax_d.hlines(pip, 0.5, 1.0, color=INK, linewidth=1.2, linestyle=(0, (3, 2)), zorder=4)
    for x_p, lab, _, _, y0, y1 in drops:
        ax_d.plot([x_p], [0.0], linestyle="none", marker="^", markersize=5.0,
                  markerfacecolor=ORANGE, markeredgecolor="none", zorder=6, clip_on=False)
        if y1 < y0 and x_p < 1.0:
            ax_d.plot([x_p, x_p], [y1, y0], color=ORANGE, linewidth=2.0, solid_capstyle="butt", zorder=5)
        stagger = lab in ("#6", "#1")
        y_lab = 0.11 if stagger else 0.035
        dx = -0.025 if lab == "#1" else (-0.008 if lab == "#2" else 0.0)
        bg = BLUE_LIGHT if x_p >= 0.5 else SHADE
        ax_d.text(
            x_p + dx, y_lab, lab, color=ORANGE, fontsize=5.8, fontweight="semibold",
            ha="center", va="bottom", zorder=6,
            bbox=dict(facecolor=bg, edgecolor="none", pad=0.2) if stagger else None,
        )
    dots(ax_d, [0.90], [g_at[36]], AQUA, ms=5.4, zorder=6)
    ax_d.annotate(
        "at θ = .90:\ng(.90) = .63 + ½(.14) = .70",
        xy=(0.90, g_at[36] + 0.015), xytext=(0.43, 0.89),
        color=INK, fontsize=6.2, ha="left", va="center", zorder=6,
        bbox=dict(facecolor=SURFACE, edgecolor=GRID, boxstyle="round,pad=0.25", alpha=0.95),
        arrowprops=dict(arrowstyle="->", color=AQUA, linewidth=0.95, shrinkA=2, shrinkB=2),
    )
    ax_d.annotate(
        "climbs between papers\nas peers drop out",
        xy=(0.825, 0.535), xytext=(0.515, 0.685),
        color=INK2, fontsize=6.1, ha="left", va="center", zorder=6,
        arrowprops=dict(arrowstyle="->", color=BLUE, linewidth=0.85, shrinkA=2, shrinkB=2),
    )
    ax_d.annotate(
        f"average height above τ = .50\ngives PiP = {pip:.2f}",
        xy=(0.65, pip), xytext=(0.525, 0.215),
        color=INK, fontsize=6.2, fontweight="semibold", ha="left", va="center", zorder=6,
        arrowprops=dict(arrowstyle="->", color=INK, linewidth=0.8, shrinkA=2, shrinkB=2),
    )
    ax_d.set_xlim(0, 1.0)
    ax_d.set_ylim(0, 1.02)
    ax_d.set_xticks([0, 0.25, 0.5, 0.75, 0.9, 1.0])
    ax_d.set_xticklabels(["0", ".25", ".5", ".75", ".9", "1"])
    ax_d.set_yticks([0, 0.25, 0.5, 0.75, 1.0])
    ax_d.set_yticklabels(["0", ".25", ".5", ".75", "1"])
    ax_d.set_xlabel("Paper percentile threshold θ")
    ax_d.set_ylabel("Standing among peers g(θ)")

    fig.tight_layout(h_pad=1.35, w_pad=1.15)
    for ext, kw in (("pdf", {}), ("png", {"dpi": 300})):
        fig.savefig(os.path.join(HERE, f"{stem}.{ext}"), facecolor=SURFACE, **kw)
    plt.close(fig)
    print(f"wrote {stem}")


def fig_pip_lecture():
    build_walkthrough(
        stem="fig_pip_lecture",
        title_a="(a) Starting point: raw citations vs. rank\n7 articles, h-index = 4",
        callout_a2="recent top-10% paper (#2)\nhas only 3 citations (< h)",
        title_b="(b) Step 1: rank each paper in its year\nSame-year citation percentiles on [0, 1]",
    )
    build_walkthrough(
        stem="fig_pip_walkthrough",
        title_a="(a) Illustrative raw citations vs. rank\n7 articles, h-index = 4",
        callout_a2="hypothetical recent top-10% (#2)\nhas only 3 citations (< h)",
        title_b="(b) Step 1: within-year paper percentiles\nObserved percentiles on [0, 1]",
    )


if __name__ == "__main__":
    setup()
    fig_pip_lecture()
