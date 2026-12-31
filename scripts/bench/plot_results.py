#!/usr/bin/env python3
"""Render README charts from measured transfer-summary JSON.

Host-side only (matplotlib). Refuses to invent numbers: requires a summary
written by scripts/bench/run_repeated.py.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

try:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.transforms import Bbox
except ImportError as e:  # pragma: no cover
    sys.stderr.write(
        "matplotlib is required to regenerate charts "
        "(host-side only: pip install matplotlib).\n"
    )
    raise SystemExit(1) from e

REPO = Path(__file__).resolve().parents[2]
DEFAULT_SUMMARY = REPO / "include" / "results" / "bench_capability_transfer_summary.json"
DEFAULT_OUT = REPO / "docs" / "images" / "transfer_compare.png"
DEFAULT_OUT_ZOOM = REPO / "docs" / "images" / "transfer_compare_no_odbc.png"

# Wider than a narrow README column so three "stock GenericTransfer" ticks clear.
FIGSIZE = (11.5, 5.2)
DPI = 200
ERR_COLOR = "#24292F"
ERR_UNDERLAY = "#FFFFFF"
LABEL_OFFSET_PT = 4
XTICK_FONTSIZE = 7

# Slowest stock → fastest local path (left → right). Plain labels for readers
# who know Airflow but not this repo's class names.
PATH_ORDER = [
    ("stock_generic_transfer_odbc", "stock GenericTransfer\n(ODBC)"),
    ("stock_generic_transfer_libpq", "stock GenericTransfer\n(libpq)"),
    ("stock_generic_transfer_adbc", "stock GenericTransfer\n(ADBC)"),
    ("adbc_arrow_transfer_dest_ingest", "Arrow write only"),
    ("capability_generic_transfer_adbc_columnar", "Arrow end-to-end"),
    ("postgres_copy_transfer", "Postgres\nCOPY→COPY"),
]
# Companion chart: ODBC dwarfs the competitive bars at README width.
PATH_ORDER_NO_ODBC = [p for p in PATH_ORDER if p[0] != "stock_generic_transfer_odbc"]

COLORS = {
    "stock_generic_transfer_odbc": "#6E7781",
    "stock_generic_transfer_adbc": "#0969DA",
    "stock_generic_transfer_libpq": "#1A7F37",
    "adbc_arrow_transfer_dest_ingest": "#8250DF",
    "capability_generic_transfer_adbc_columnar": "#CF222E",
    "postgres_copy_transfer": "#BF8700",
}


def assert_text_layout_ok(fig, *, min_gap_px: float = 2.0) -> None:
    fig.canvas.draw()
    renderer = fig.canvas.get_renderer()
    fig_bbox = fig.bbox
    items: list[tuple[str, Bbox]] = []
    artists = []
    if fig._suptitle is not None and fig._suptitle.get_text():
        artists.append(("suptitle", fig._suptitle))
    for i, ax in enumerate(fig.axes):
        if ax.get_title():
            artists.append((f"ax{i}.title", ax.title))
        if ax.yaxis.label.get_text():
            artists.append((f"ax{i}.ylabel", ax.yaxis.label))
        for j, t in enumerate(ax.get_xticklabels()):
            if t.get_text():
                artists.append((f"ax{i}.xtick{j}", t))
        for j, t in enumerate(ax.get_yticklabels()):
            if t.get_text():
                artists.append((f"ax{i}.ytick{j}", t))
        for j, t in enumerate(ax.texts):
            if t.get_text():
                artists.append((f"ax{i}.text{j}", t))
    for name, artist in artists:
        if not artist.get_visible():
            continue
        # Inflate x-tick boxes so near-miss collisions fail the check.
        expand = 1.12 if ".xtick" in name else (1.04 if ".tick" not in name else 1.0)
        bbox = artist.get_window_extent(renderer).expanded(expand, expand)
        if bbox.width <= 0 or bbox.height <= 0:
            continue
        items.append((name, bbox))
        pad = 0.5
        outside = (
            bbox.x0 < fig_bbox.x0 - pad
            or bbox.y0 < fig_bbox.y0 - pad
            or bbox.x1 > fig_bbox.x1 + pad
            or bbox.y1 > fig_bbox.y1 + pad
        )
        if outside:
            raise SystemExit(f"text '{name}' extends outside the figure")
    for i in range(len(items)):
        for j in range(i + 1, len(items)):
            a_name, a = items[i]
            b_name, b = items[j]
            same_ax = a_name.split(".")[0] == b_name.split(".")[0]
            # Adjacent y-tick labels often share a grid line; skip those.
            # X-tick labels must not collide.
            if same_ax and (".ytick" in a_name and ".ytick" in b_name):
                continue
            inter = Bbox.intersection(a, b)
            if inter is None:
                continue
            if inter.width <= min_gap_px or inter.height <= min_gap_px:
                continue
            raise SystemExit(f"text overlap: '{a_name}' ∩ '{b_name}'")


def plot_transfer_compare(
    summary: dict,
    out: Path,
    *,
    path_order: list[tuple[str, str]] | None = None,
    title_suffix: str = "",
) -> None:
    paths = summary["paths"]
    order = path_order or PATH_ORDER
    present = [(k, label) for k, label in order if k in paths]
    if not present:
        raise SystemExit("summary has no timed paths")

    xs = list(range(len(present)))
    meds = [paths[k]["median_seconds"] for k, _ in present]
    yerr_lo = [paths[k]["median_seconds"] - paths[k]["min_seconds"] for k, _ in present]
    yerr_hi = [paths[k]["max_seconds"] - paths[k]["median_seconds"] for k, _ in present]
    tops = [paths[k]["max_seconds"] for k, _ in present]
    colors = [COLORS[k] for k, _ in present]
    labels = [label for _, label in present]
    n = summary.get("measured_runs") or paths[present[0][0]]["n"]
    row_count = summary.get("row_count") or 1_000_000
    headline = summary.get("headline") or {}

    fig, ax = plt.subplots(figsize=FIGSIZE, layout="constrained", facecolor="#FFFFFF")
    title = (
        f"Postgres↔Postgres transfer, N={row_count:,}, median of n={n} "
        "(warmup excluded)  ·  error bars: min–max"
    )
    if title_suffix:
        title += title_suffix
    elif headline.get("speedup_columnar_vs_best_stock") and headline.get(
        "best_stock_baseline"
    ):
        title += (
            f"\nArrow end-to-end is {headline['speedup_columnar_vs_best_stock']}× "
            f"vs best stock GenericTransfer ({headline['best_stock_baseline']})"
        )
    fig.suptitle(title, fontsize=10, fontweight="bold", color="#24292F")

    ax.bar(xs, meds, color=colors, width=0.62, edgecolor="#FFFFFF", linewidth=0.5, zorder=3)
    common = dict(fmt="none", capsize=3.5, zorder=5)
    ax.errorbar(
        xs, meds, yerr=[yerr_lo, yerr_hi], ecolor=ERR_UNDERLAY, elinewidth=2.8, capthick=2.8, **common
    )
    ax.errorbar(
        xs, meds, yerr=[yerr_lo, yerr_hi], ecolor=ERR_COLOR, elinewidth=1.2, capthick=1.2, **common
    )
    for x, med, top in zip(xs, meds, tops):
        ax.annotate(
            f"{med:.2f}s",
            xy=(x, top),
            xytext=(0, LABEL_OFFSET_PT),
            textcoords="offset points",
            ha="center",
            va="bottom",
            fontsize=9,
            fontweight="bold",
            color="#24292F",
            annotation_clip=False,
            zorder=6,
        )

    ax.set_xticks(xs)
    ax.set_xticklabels(labels, fontsize=XTICK_FONTSIZE, linespacing=1.2)
    ax.set_ylabel("Task duration (s)", fontsize=9, color="#24292F")
    ax.set_ylim(0, max(tops) * 1.22)
    ax.set_axisbelow(True)
    ax.yaxis.grid(True, color="#D0D7DE", linewidth=0.7)
    ax.xaxis.grid(False)
    for spine in ("top", "right"):
        ax.spines[spine].set_visible(False)
    ax.spines["left"].set_color("#8B949E")
    ax.spines["bottom"].set_color("#8B949E")
    ax.tick_params(axis="y", colors="#24292F", labelsize=9)
    ax.tick_params(axis="x", colors="#24292F", labelsize=XTICK_FONTSIZE, pad=2)

    engine = fig.get_layout_engine()
    engine.set(w_pad=0.06, h_pad=0.1, hspace=0.12, wspace=0.08, rect=(0.02, 0.04, 0.98, 0.84))
    fig.canvas.draw()
    assert_text_layout_ok(fig)

    out.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out, dpi=DPI, facecolor=fig.get_facecolor(), edgecolor="none")
    plt.close(fig)
    print(f"Wrote {out}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--summary", type=Path, default=DEFAULT_SUMMARY)
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT)
    parser.add_argument("--out-zoom", type=Path, default=DEFAULT_OUT_ZOOM)
    args = parser.parse_args()
    if not args.summary.exists():
        raise SystemExit(
            f"missing {args.summary}; run `just bench-transfer` (or "
            "scripts/bench/run_repeated.py) first — charts are never hand-drawn"
        )
    summary = json.loads(args.summary.read_text())
    if not summary.get("paths"):
        raise SystemExit(f"{args.summary} has no paths; refusing to plot")
    plot_transfer_compare(summary, args.out)
    plot_transfer_compare(
        summary,
        args.out_zoom,
        path_order=PATH_ORDER_NO_ODBC,
        title_suffix="\n(ODBC omitted — same session; see transfer_compare.png)",
    )


if __name__ == "__main__":
    main()
