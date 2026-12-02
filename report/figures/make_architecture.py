"""Draws the MS1 architecture figure (figures/architecture.pdf).

Run from the report folder:  python3 figures/make_architecture.py
"""

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

OUT = Path(__file__).with_name("architecture.pdf")

INK = "#1f2933"
SLATE = "#3e4a5a"
LIGHT = "#e8ebef"
ACCENT = "#c9d3de"
RESEARCH = "#f3e3c3"

plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 15})

fig, ax = plt.subplots(figsize=(7.2, 7.4))
ax.set_xlim(0, 100)
ax.set_ylim(0, 104)
ax.axis("off")


def box(x, y, w, h, label, fc=LIGHT, bold=True, size=15, ec=SLATE, lw=1.8, ls="-"):
    ax.add_patch(
        FancyBboxPatch(
            (x, y), w, h,
            boxstyle="round,pad=0.4,rounding_size=2.2",
            fc=fc, ec=ec, lw=lw, ls=ls,
        )
    )
    ax.text(
        x + w / 2, y + h / 2, label,
        ha="center", va="center", color=INK,
        fontsize=size, fontweight="bold" if bold else "normal",
    )


def arrow(x1, y1, x2, y2, both=False, ls="-", color=SLATE):
    ax.add_patch(
        FancyArrowPatch(
            (x1, y1), (x2, y2),
            arrowstyle="<|-|>" if both else "-|>",
            mutation_scale=18, lw=2.0, color=color, ls=ls,
        )
    )


# Tier 1: browser clients
box(4, 88, 40, 12, "Browser A\n(game + move log)", size=14)
box(56, 88, 40, 12, "Browser B\n(game + move log)", size=14)

# Tier 2: stateless gateways (both players of a session on the same gateway)
ax.text(98, 81.0, "WebSocket\n(seq, ack, resume)", ha="right", va="center", fontsize=13, color=SLATE)
box(4, 62, 26, 12, "Gateway 1", fc=ACCENT)
box(37, 62, 26, 12, "Gateway 2", fc=ACCENT)
box(70, 62, 26, 12, "Gateway k", fc=ACCENT)
arrow(30, 87.5, 45, 74.6, both=True)
arrow(70, 87.5, 55, 74.6, both=True)
arrow(17, 87.5, 17, 74.6, both=True, ls=":", color="#8a94a0")
ax.text(15.5, 81.0, "fail-\nover", ha="right", va="center", fontsize=12, color="#8a94a0")
ax.text(50, 56.8, "request to coordinator replica (N, R, W)", ha="center", fontsize=13, color=SLATE)

# Tier 3: partitioned + replicated KV store (research component highlighted)
box(2, 1, 96, 52, "", fc=RESEARCH, ec="#9a7b3c", lw=2.2, ls="--")
ax.text(50, 48.0, "Partitioned & replicated KV store", ha="center", fontsize=16,
        fontweight="bold", color=INK)

import math
cx, cy, rx, ry = 50, 22, 33, 15
ring = matplotlib.patches.Ellipse((cx, cy), 2*rx, 2*ry, fill=False, ec=SLATE, lw=1.6, ls="--")
ax.add_patch(ring)
angles = [90, 18, -54, -126, 162]
names = ["S1", "S2", "S3", "S4", "S5"]
pos = {}
for a, n in zip(angles, names):
    x = cx + rx*math.cos(math.radians(a)); y = cy + ry*math.sin(math.radians(a))
    pos[n] = (x, y)
    fc = "white"
    box(x-6, y-3.6, 12, 7.2, n, fc=fc, size=14)
ax.text(cx, cy+1.5, "hash ring", ha="center", va="center", fontsize=13, color=SLATE)
ax.text(cx, cy-3.5, "N = 3 replicas", ha="center", va="center", fontsize=13, color=SLATE)
arrow(50, 61.4, pos["S1"][0], pos["S1"][1]+4.4)
arrow(pos["S1"][0]+6.6, pos["S1"][1]-1.5, pos["S2"][0]-3, pos["S2"][1]+4.0, ls=":")
arrow(pos["S2"][0], pos["S2"][1]-4.2, pos["S3"][0]+2, pos["S3"][1]+4.0, ls=":")

fig.tight_layout(pad=0.1)
fig.savefig(OUT, bbox_inches="tight")
print(f"wrote {OUT}")
