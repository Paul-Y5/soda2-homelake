"""Figures for the report, from the CSVs in experiments/results/.

    uv run --extra experiments python experiments/plots.py

Writes experiments/results/figures/*.png (300 dpi).
"""

from __future__ import annotations

import csv
from pathlib import Path
from statistics import median

import matplotlib.pyplot as plt

RESULTS = Path(__file__).resolve().parent / "results"
OUT = RESULTS / "figures"

BLUE, ORANGE, RED = "#257de0", "#f47230", "#ec4647"
TEXT, MUTED, GRID = "#191919", "#666666", "#e6e6e6"

plt.rcParams.update(
    {
        "font.size": 9,
        "axes.edgecolor": MUTED,
        "axes.labelcolor": TEXT,
        "axes.titlesize": 10,
        "axes.titleweight": "bold",
        "axes.spines.top": False,
        "axes.spines.right": False,
        "axes.grid": True,
        "axes.grid.axis": "y",
        "grid.color": GRID,
        "grid.linewidth": 0.8,
        "axes.axisbelow": True,
        "xtick.color": MUTED,
        "ytick.color": MUTED,
        "legend.frameon": False,
        "savefig.bbox": "tight",
    }
)


def read(name: str) -> list[dict]:
    with (RESULTS / name).open() as f:
        return list(csv.DictReader(f))


def save(fig, name: str) -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    fig.savefig(OUT / f"{name}.png", dpi=300)
    plt.close(fig)
    print("->", OUT / f"{name}.png")


def bar_labels(ax, bars, fmt="{:.0f}") -> None:
    for b in bars:
        ax.annotate(
            fmt.format(b.get_height()),
            (b.get_x() + b.get_width() / 2, b.get_height()),
            xytext=(0, 2),
            textcoords="offset points",
            ha="center",
            va="bottom",
            fontsize=7,
            color=TEXT,
        )


def e1_scale() -> None:
    """Same join federated (read in place) vs ingested (lake Parquet), as data grows."""
    rows = read("e1_scale.csv")
    n = [int(r["readings"]) for r in rows]
    fed = [float(r["federated_ms"]) for r in rows]
    ing = [float(r["ingested_ms"]) for r in rows]
    fig, ax = plt.subplots(figsize=(6.5, 3))
    ax.plot(n, fed, color=ORANGE, lw=2, marker="o", ms=5, label="federated: read in place")
    ax.plot(n, ing, color=BLUE, lw=2, marker="o", ms=5, label="ingested: lake Parquet")
    for x, f, i in zip(n, fed, ing, strict=True):
        ax.annotate(
            f"{f / i:.1f}×",
            (x, f),
            xytext=(0, 7),
            textcoords="offset points",
            ha="center",
            fontsize=7,
            color=MUTED,
        )
    ax.set_xscale("log")
    ax.set_xticks(n, [f"{x:,}".replace(",", " ") for x in n])
    ax.minorticks_off()
    ax.set_xlabel("sensor readings (rows, log scale)")
    ax.set_ylabel("query latency, median (ms)")
    ax.text(
        0.01,
        0.97,
        "× = how much faster ingested is",
        transform=ax.transAxes,
        fontsize=7,
        color=MUTED,
        va="top",
    )
    ax.set_ylim(0, max(fed) * 1.15)
    ax.set_xlim(n[0] / 3, n[-1] * 2)
    ax.set_title("E1: readings (JSON) x devices (CSV) x tariffs (Parquet) x owners (PostgreSQL)")
    ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.22), ncol=2)
    save(fig, "e1_scale")


def e3_before_after() -> None:
    """Latency of each query on 10k small files vs after compaction (128 MB target)."""
    rows = {r["target_mb"]: r for r in read("e3_sweep.csv")}
    before, after = rows["none"], rows["128MB"]
    queries = ["scan", "group", "point", "room"]
    labels = ["full scan", "group by", "point lookup", "partition filter"]
    x = range(len(queries))
    w = 0.38
    fig, ax = plt.subplots(figsize=(6, 3))
    b1 = ax.bar(
        [i - w / 2 for i in x],
        [float(before[f"{q}_ms"]) for q in queries],
        w - 0.02,
        color=ORANGE,
        label=f"{before['files_after']} small files",
    )
    b2 = ax.bar(
        [i + w / 2 for i in x],
        [float(after[f"{q}_ms"]) for q in queries],
        w - 0.02,
        color=BLUE,
        label=f"{after['files_after']} files after compaction",
    )
    bar_labels(ax, b1)
    bar_labels(ax, b2)
    ax.set_xticks(list(x), labels)
    ax.set_ylabel("median latency (ms), end to end")
    ax.set_title("E3: query latency before and after compaction")
    ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.12), ncol=2)
    save(fig, "e3_before_after")


def e3_sweep() -> None:
    """Target size sweep: files left, and where the time of a full scan goes."""
    rows = read("e3_sweep.csv")
    labels = ["none" if r["target_mb"] == "none" else r["target_mb"] for r in rows]
    files = [int(r["files_after"]) for r in rows]
    total = [float(r["scan_ms"]) for r in rows]
    exec_ = [float(r["scan_exec_ms"]) for r in rows]
    x = range(len(rows))
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(7.5, 3))

    b = a1.bar(x, files, 0.6, color=BLUE)
    bar_labels(a1, b)
    a1.set_yscale("log")
    a1.set_xticks(list(x), labels)
    a1.set_xlabel("compaction target size")
    a1.set_ylabel("data files (log scale)")
    a1.set_title("Files in the snapshot")

    a2.plot(x, total, color=BLUE, lw=2, marker="o", ms=5, label="end to end")
    a2.plot(x, exec_, color=ORANGE, lw=2, marker="o", ms=5, label="DuckDB execution only")
    a2.set_xticks(list(x), labels)
    a2.set_xlabel("compaction target size")
    a2.set_ylabel("full scan, median (ms)")
    a2.set_title("Full-scan latency")
    a2.set_ylim(bottom=0)
    a2.legend(loc="upper right")
    fig.suptitle("E3: target size sweep (10 000 small files, 4 partitions)", fontweight="bold")
    fig.tight_layout()
    save(fig, "e3_sweep")


def e3_local_vs_s3() -> None:
    """Full scan on the small files and after compaction, local folder vs S3 (RustFS)."""
    stores = {"local folder": read("e3_sweep.csv"), "S3 (RustFS)": read("e3_sweep_s3.csv")}
    small, merged = [], []
    for rows in stores.values():
        by = {r["target_mb"]: r for r in rows}
        small.append(float(by["none"]["scan_ms"]))
        merged.append(float(by["128MB"]["scan_ms"]))
    first = next(iter(stores.values()))
    n_small = first[0]["files_after"]
    n_merged = {r["target_mb"]: r for r in first}["128MB"]["files_after"]
    x = range(len(stores))
    w = 0.38
    fig, ax = plt.subplots(figsize=(5, 3))
    b1 = ax.bar(
        [i - w / 2 for i in x], small, w - 0.02, color=ORANGE, label=f"{n_small} small files"
    )
    b2 = ax.bar(
        [i + w / 2 for i in x],
        merged,
        w - 0.02,
        color=BLUE,
        label=f"{n_merged} files after compaction",
    )
    bar_labels(ax, b1)
    bar_labels(ax, b2)
    for i, (s, m) in enumerate(zip(small, merged, strict=True)):
        ax.annotate(
            f"{s / m:.0f}× faster",
            (i, max(s, m)),
            xytext=(0, 14),
            textcoords="offset points",
            ha="center",
            fontsize=7,
            color=MUTED,
        )
    ax.set_xticks(list(x), list(stores))
    ax.set_ylim(0, max(small) * 1.25)
    ax.set_ylabel("full scan, median (ms), end to end")
    ax.set_title("E3: compaction on a local folder and on S3")
    ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.12), ncol=2)
    save(fig, "e3_local_vs_s3")


def e3_policy() -> None:
    """One throttled cycle: latency of the queried dataset under each policy."""
    rows = read("e3_policy.csv")
    x = range(len(rows))
    w = 0.38
    fig, ax = plt.subplots(figsize=(5, 3))
    b1 = ax.bar(
        [i - w / 2 for i in x],
        [float(r["hot_scan_before_ms"]) for r in rows],
        w - 0.02,
        color=ORANGE,
        label="before the cycle",
    )
    b2 = ax.bar(
        [i + w / 2 for i in x],
        [float(r["hot_scan_after_ms"]) for r in rows],
        w - 0.02,
        color=BLUE,
        label="after one cycle",
    )
    bar_labels(ax, b1)
    bar_labels(ax, b2)
    names = {"baseline": "baseline\n(small files only)", "workload": "workload-aware\n(× reads)"}
    ax.set_xticks(list(x), [names.get(r["policy"], r["policy"]) for r in rows])
    ax.set_ylabel("hot dataset full scan, median (ms)")
    ax.set_title(f"E3: compaction policy, budget {rows[0]['budget_mb']} MB per cycle")
    ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.2), ncol=2)
    save(fig, "e3_policy")


def e4_timeline() -> None:
    """Every query over time, one panel per mode; failed queries marked."""
    rows = read("e4_timeline.csv")
    modes = list(dict.fromkeys(r["mode"] for r in rows))
    titles = {"leases": "with read leases", "no-leases": "without read leases (ablation)"}
    fig, axes = plt.subplots(1, len(modes), figsize=(7.5, 3), sharey=True)
    axes = [axes] if len(modes) == 1 else axes
    top = max(float(r["ms"]) for r in rows) * 1.1
    for ax, mode in zip(axes, modes, strict=True):
        mine = [r for r in rows if r["mode"] == mode]
        ok = [r for r in mine if not r["error"]]
        bad = [r for r in mine if r["error"]]
        ax.scatter(
            [float(r["t_s"]) for r in ok],
            [float(r["ms"]) for r in ok],
            s=8,
            color=BLUE,
            alpha=0.6,
            linewidths=0,
            label="correct result",
        )
        if bad:
            ax.scatter(
                [float(r["t_s"]) for r in bad],
                [top * 0.95] * len(bad),
                s=40,
                marker="x",
                color=RED,
                linewidths=1.5,
                label="failed query",
            )
        pct = 100 * len(bad) / len(mine)
        ax.set_title(
            f"{titles.get(mode, mode)}\n{len(bad)} errors / {len(mine)} queries ({pct:.1f}%)"
        )
        ax.set_xlabel("time (s)")
        ax.set_ylim(0, top)
        ax.grid(axis="x", visible=False)
    hold = rows[0].get("hold_ms") or read("e4_summary.csv")[0]["hold_ms"]
    axes[0].set_ylabel(f"session latency (ms, incl. {hold} ms pause)")
    handles = {h.get_label(): h for ax in axes for h in ax.collections}
    fig.legend(
        handles.values(), handles.keys(), loc="lower center", ncol=2, bbox_to_anchor=(0.5, -0.06)
    )
    fig.suptitle("E4: queries during ingestion + compaction + GC (retention 0)", fontweight="bold")
    fig.tight_layout()
    save(fig, "e4_timeline")


def e5_adaptive() -> None:
    """Cumulative cost (conversion + queries) per strategy along the workload."""
    rows = read("e5_adaptive.csv")
    style = {
        "native": (ORANGE, "native: always read in place"),
        "eager": (BLUE, "eager: convert at ingestion"),
        "auto": (RED, "auto: in place, ingest when hot"),
        "lazy": (TEXT, "lazy: bronze, rebuild when hot"),
    }
    reps = sorted({r.get("repeat", "1") for r in rows})
    fig, ax = plt.subplots(figsize=(6.5, 3))
    for name, (color, label) in style.items():
        rs = [r for r in rows if r["strategy"] == name]
        queries = sorted({int(r["query"]) for r in rs})
        # per query: the cumulative time of each repeat (query 0: setup only)
        at = {0: [float(r["setup_s"]) for r in rs if int(r["query"]) == 1]}
        for q in queries:
            at[q] = [float(r["cumulative_s"]) for r in rs if int(r["query"]) == q]
        x = sorted(at)
        ax.plot(x, [median(at[q]) for q in x], color=color, lw=2, label=label)
        if len(reps) > 1:
            lo, hi = [min(at[q]) for q in x], [max(at[q]) for q in x]
            ax.fill_between(x, lo, hi, color=color, alpha=0.15, lw=0)
        for q in sorted({int(r["query"]) for r in rs if r["promoted"]}):
            ax.plot(q, median(at[q]), "o", color=color, ms=5)
    first = reps[0]
    for r in rows:
        if r["strategy"] == "native" and r["dataset"] != "hot" and r.get("repeat", "1") == first:
            ax.axvline(int(r["query"]), color=MUTED, lw=0.6, ls=":")
    ax.set_xlabel("query (dotted: a cold dataset, read once; dot: promotion)")
    ax.set_ylabel("cumulative time (s)")
    ax.set_xlim(left=0)
    ax.set_ylim(bottom=0)
    ax.set_title(f"E5: when to convert native data to Parquet (median of {len(reps)} runs)")
    ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.25), ncol=2)
    save(fig, "e5_adaptive")


def e6_ducklake() -> None:
    """Query execution on the same small files, before/after each system's compaction."""
    rows = {(r["system"], r["phase"]): r for r in read("e6_ducklake.csv")}
    queries = ["scan", "group", "point", "room"]
    labels = ["full scan", "group by", "point lookup", "room filter"]
    series = [
        ("homelake", "before", "#f9b48c"),
        ("homelake", "after", ORANGE),
        ("ducklake", "before", "#93bff0"),
        ("ducklake", "after", BLUE),
    ]
    w = 0.2
    fig, ax = plt.subplots(figsize=(6.5, 3))
    for k, (system, phase, color) in enumerate(series):
        r = rows[(system, phase)]
        name = "HomeLake" if system == "homelake" else "DuckLake"
        n = int(r["files"])
        label = f"{name}, {n:,} file{'s' if n != 1 else ''}"
        if phase == "after":
            label += f" (compaction {float(r['compact_s']):.1f} s)"
        bars = ax.bar(
            [i + (k - 1.5) * w for i in range(len(queries))],
            [float(r[f"{q}_exec_ms"]) for q in queries],
            w - 0.02,
            color=color,
            label=label,
        )
        bar_labels(ax, bars)
    ax.set_yscale("log")
    ax.set_xticks(range(len(queries)), labels)
    ax.set_ylabel("median execution (ms, log)")
    ax.set_title("E6: our compactor vs DuckLake merge_adjacent_files, same files")
    ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.12), ncol=2, fontsize=7)
    save(fig, "e6_ducklake")


def main() -> None:
    for name, fn in [
        ("e1_scale.csv", e1_scale),
        ("e3_sweep.csv", e3_before_after),
        ("e3_sweep.csv", e3_sweep),
        ("e3_sweep_s3.csv", e3_local_vs_s3),
        ("e3_policy.csv", e3_policy),
        ("e4_timeline.csv", e4_timeline),
        ("e5_adaptive.csv", e5_adaptive),
        ("e6_ducklake.csv", e6_ducklake),
    ]:
        if (RESULTS / name).exists():
            fn()
        else:
            print(f"skip {fn.__name__}: run the experiment first ({name} missing)")


if __name__ == "__main__":
    main()
