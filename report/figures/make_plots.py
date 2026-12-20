"""Draws the MS5 evaluation figures from the results of scripts/experiments.ts.

Run from the report folder:  python3 figures/make_plots.py ../results/aws [output folder]
Writes figures/load.pdf, slow.pdf, crash.pdf and elastic.pdf (only those whose data exists)
and prints the medians of every run.
"""

import json
import statistics
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

RESULTS = Path(sys.argv[1] if len(sys.argv) > 1 else "../results/aws")
OUT = Path(sys.argv[2]) if len(sys.argv) > 2 else Path(__file__).parent

# A with W = 1/2/3 as light to dark steps of one hue (W is ordered), B in a second hue;
# markers and line styles keep the variants apart in grey-scale print
STYLE = {
    "A, W=1": dict(color="#84b9f3", marker="o", ls="--", label="A, $W{=}1$"),
    "A, W=2": dict(color="#257de0", marker="s", ls="-", label="A, $W{=}2$"),
    "A, W=3": dict(color="#0f4a96", marker="^", ls=":", label="A, $W{=}3$"),
    "B": dict(color="#f47230", marker="D", ls="-", label="B"),
}
FILE = {"A, W=1": "AW1", "A, W=2": "AW2", "A, W=3": "AW3", "B": "B"}

plt.rcParams.update({
    "font.size": 15,
    "axes.labelsize": 16,
    "legend.fontsize": 13,
    "xtick.labelsize": 14,
    "ytick.labelsize": 14,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.grid": True,
    "grid.color": "#e5e5e5",
    "grid.linewidth": 0.8,
    "lines.linewidth": 2,
    "lines.markersize": 8,
    "pdf.fonttype": 42,
})


def runs(experiment, run, variant):
    return [json.loads(p.read_text()) for p in sorted((RESULTS / experiment).glob(f"{run}_{FILE[variant]}_*.json"))]


def med(rs, f):
    return statistics.median(f(r) for r in rs)


def save(fig, name):
    fig.savefig(OUT / f"{name}.pdf", bbox_inches="tight", pad_inches=0.02)
    plt.close(fig)
    print("wrote", OUT / f"{name}.pdf")


def plot_load():
    if not (RESULTS / "load").exists():
        return
    fig, ax = plt.subplots(figsize=(6, 4))
    for v, st in STYLE.items():
        pts = []
        for n in [6, 12, 24, 48, 96]:
            rs = runs("load", f"s{n}", v)
            if rs:
                pts.append((med(rs, lambda r: r["movesPerSecond"]), med(rs, lambda r: r["commit"]["p99"])))
        if pts:
            ax.plot(*zip(*pts), **st)
    ax.set_xlabel("Throughput [moves/s]")
    ax.set_ylabel("p99 commit latency [ms]")
    ax.legend(frameon=False)
    save(fig, "load")


def plot_slow():
    if not (RESULTS / "slow").exists():
        return
    fig, ax = plt.subplots(figsize=(6, 4))
    delays = [0, 10, 20, 40, 80]
    for v, st in STYLE.items():
        pts = [(d, med(rs, lambda r: r["commit"]["p99"])) for d in delays if (rs := runs("slow", f"d{d}", v))]
        if pts:
            ax.plot(*zip(*pts), **st)
    ax.set_xlabel("Delay on two of three store nodes [ms]")
    ax.set_ylabel("p99 commit latency [ms]")
    ax.set_xticks(delays)
    ax.legend(frameon=False)
    save(fig, "slow")


def plot_crash():
    if not (RESULTS / "crash").exists():
        return
    variants = ["A, W=1", "A, W=2", "B"]
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(9, 3.6), gridspec_kw={"width_ratios": [3, 2]})
    width = 0.27
    for i, v in enumerate(variants):
        st = STYLE[v]
        for j, run in enumerate(["crash", "reload"]):
            rs = runs("crash", run, v)
            if not rs:
                continue
            lost = statistics.mean(r["lost"] for r in rs)
            x = j + (i - 1) * width
            ax1.bar(x, lost, width * 0.92, color=st["color"], label=st["label"] if j == 0 else None)
            ax1.text(x, lost, f"{lost:.1f}", ha="center", va="bottom", fontsize=12)
        rs = runs("crash", "twodown", v)
        if rs:
            stall = med(rs, lambda r: r["longestStall"]) / 1000
            ax2.bar(i, stall, 0.7, color=st["color"])
            ax2.text(i, stall, f"{stall:.1f}", ha="center", va="bottom", fontsize=12)
    ax2.set_ylim(top=ax2.get_ylim()[1] * 1.15)
    ax1.set_xticks([0, 1], ["Crash", "Crash + reload"])
    ax1.set_ylabel("Lost acked moves per run")
    ax1.set_ylim(top=ax1.get_ylim()[1] * 1.15)
    ax1.legend(frameon=False, loc="upper center", bbox_to_anchor=(0.5, 1.22), ncol=3, handlelength=1, columnspacing=1)
    ax1.grid(axis="x", visible=False)
    ax2.set_xticks(range(3), [STYLE[v]["label"] for v in variants])
    ax2.set_ylabel("Longest stall [s]")
    ax2.grid(axis="x", visible=False)
    fig.tight_layout(w_pad=2)
    save(fig, "crash")


def plot_elastic():
    if not (RESULTS / "elastic").exists():
        return
    fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(7, 4.6), sharex=True)
    events = None
    for v in ["A, W=2", "B"]:
        rs = runs("elastic", "elastic", v)
        if not rs:
            continue
        r = rs[0]
        st = {k: STYLE[v][k] for k in ("color", "ls", "label")}
        t = [x["second"] for x in r["timeline"] if x["moves"]]
        ax1.plot(t, [x["moves"] for x in r["timeline"] if x["moves"]], **st)
        ax2.plot(t, [x["p99"] for x in r["timeline"] if x["moves"]], **st)
        events = events or r["faults"]
    for e in events or []:
        for ax in (ax1, ax2):
            ax.axvspan(e["t"], max(e["done"], e["t"] + 0.4), color="#cccccc", lw=0)
        ax1.text(e["t"], 1.02, e["command"].replace("store", "s"), transform=ax1.get_xaxis_transform(), fontsize=12, va="bottom", ha="center")
    ax1.set_ylabel("Moves/s")
    ax1.set_ylim(bottom=0)
    ax2.set_ylabel("p99 [ms]")
    ax2.set_ylim(bottom=0)
    ax2.set_xlabel("Time [s]")
    ax1.legend(frameon=False, loc="lower right", ncol=2)
    fig.tight_layout(h_pad=0.5)
    save(fig, "elastic")


def print_summary():
    """Medians per run and variant, for the numbers in the text."""
    print("run, variant: p50 p99 [ms], moves/s, resume p50 [ms], stall [ms], lost per run")
    for path in sorted(RESULTS.glob("*/*_1.json")):
        run, variant = path.stem.rsplit("_", 2)[:2]
        rs = [json.loads(p.read_text()) for p in sorted(path.parent.glob(f"{run}_{variant}_*.json"))]
        m = lambda f: round(med(rs, f), 1)
        print(f"{path.parent.name}/{run}, {variant}: {m(lambda r: r['commit']['p50'])} {m(lambda r: r['commit']['p99'])}, "
              f"{m(lambda r: r['movesPerSecond'])}, {m(lambda r: r['resume']['p50'] or 0)}, {m(lambda r: r['longestStall'])}, "
              f"{[r['lost'] for r in rs]}")


for plot in (plot_load, plot_slow, plot_crash, plot_elastic, print_summary):
    plot()
