#!/usr/bin/env python3
"""make_graph.py <light|dark> <out.svg>: the CPU time of x IN (...) against the number of rows, for main, for this pull
request and for SQLite. The rows of panels are the kinds of the right side. The columns are the numbers of its values.
The data comes from cpu-time.csv. A browser converts the SVG to a PNG."""
import csv, math, os, sys
MODE, OUT = sys.argv[1], sys.argv[2]
C = {"light": dict(bg="#ffffff", ink="#191919", ink2="#59636e", grid="#e7e7e7", axis="#c2c2c2", new="#257de0", main="#f47230", sqlite="#00b894"),
     "dark": dict(bg="#0d1117", ink="#efefef", ink2="#9c9c9c", grid="#262c36", axis="#474747", new="#338ced", main="#e76624", sqlite="#00a888")}[MODE]
D = {}
for r in csv.DictReader(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "cpu-time.csv"))):
    D[(r["right_side"], int(r["rows"]), int(r["values"]))] = {"main": float(r["main_us"]), "new": float(r["this_pr_us"]), "sqlite": float(r["sqlite_us"])}
ROWS = [1, 10, 100, 1000, 10000, 100000]
KINDS = (("index", "IN (SELECT column FROM table), and the column has an index", [10, 100, 1000, 10000, 100000]),
         ("no index", "IN (SELECT column FROM table), and the column has no index", [10, 100, 1000, 10000, 100000]),
         ("list", "IN (list of integers)", [10, 30, 100, 300, 1000]))
W, L, R, GAP = 860, 56, 16, 14
PW, PH = (W - L - R - GAP * 4) / 5, 190
TOP, ROWGAP, BOTTOM = 140, 84, 48
H = TOP + len(KINDS) * PH + (len(KINDS) - 1) * ROWGAP + BOTTOM
Y0, Y1, PAD = math.log10(0.2), math.log10(1200000), 12
o = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H:.0f}" viewBox="0 0 {W} {H:.0f}" font-family="Inter, system-ui, -apple-system, \'Segoe UI\', sans-serif">',
     f'<rect width="{W}" height="{H:.0f}" fill="{C["bg"]}"/>']
def text(x, y, s, size=11.5, fill="ink2", anchor="start", weight=400, extra=""):
    o.append(f'<text x="{x:.1f}" y="{y:.1f}" font-size="{size}" fill="{C[fill]}" text-anchor="{anchor}" font-weight="{weight}" {extra}>{s}</text>')
def line(x1, x2, y, color): o.append(f'<line x1="{x1:.1f}" x2="{x2:.1f}" y1="{y:.1f}" y2="{y:.1f}" stroke="{C[color]}" stroke-width="1"/>')
def factor(x): return f"{float(f'{x:.2g}'):,.0f}" if x >= 99.5 else f"{x:.0f}" if x >= 9.95 else f"{x:.1f}" if x >= 0.095 else f"{x:.2f}"
TAB = 'style="font-variant-numeric:tabular-nums"'
text(L, 24, "CPU time of SELECT count(*) FROM t WHERE column IN (...)", 15.5, "ink", weight=600)
text(L, 45, "Release build on x86-64, minimum of 5 runs. Half of the rows match. Both axes are logarithmic.", 12)
x = L
for key, name, width in (("main", "main", 50), ("new", "This pull request", 122), ("sqlite", "SQLite 3.50.2", 104)):
    o.append(f'<line x1="{x}" x2="{x+22}" y1="69" y2="69" stroke="{C[key]}" stroke-width="2" stroke-linecap="round"/><circle cx="{x+11}" cy="69" r="4" fill="{C[key]}"/>')
    text(x + 29, 73, name, 12.5, "ink"); x += 29 + width
B = f'<tspan font-weight="600" fill="{C["ink"]}">'
text(x, 73, f'{B}1.5x</tspan>: 1.5 times as fast as main, {B}0.5x</tspan>: half as fast as main', 12.5)
for ri, (kind, noun, values) in enumerate(KINDS):
    top = TOP + ri * (PH + ROWGAP)
    ys = lambda us: top + PH - (math.log10(us) - Y0) / (Y1 - Y0) * PH
    text(L, top - 28, noun, 13, "ink", weight=600)
    for ci, n in enumerate(values):
        left = L + ci * (PW + GAP); xs = lambda r: left + PAD + math.log10(r) / 5 * (PW - 2 * PAD)
        text(left, top - 9, f"{n:,} values", 12, "ink2")
        for t in (1, 10, 100, 1000, 10000, 100000, 1000000):
            line(left, left + PW, ys(t), "grid")
            if ci == 0: text(L - 8, ys(t) + 4, f"{t:g} us" if t < 1000 else f"{t/1000:g} ms" if t < 1000000 else "1 s", anchor="end", extra=TAB)
        line(left, left + PW, top + PH, "axis")
        for r, s in ((1, "1"), (100, "100"), (10000, "10K")): text(xs(r), top + PH + 17, s, anchor="middle", extra=TAB)
        for key in ("sqlite", "main", "new"):
            pts = [(xs(r), ys(D[(kind, r, n)][key])) for r in ROWS]
            o.append(f'<polyline points="{" ".join(f"{a:.1f},{b:.1f}" for a, b in pts)}" fill="none" stroke="{C[key]}" stroke-width="2" stroke-linejoin="round" stroke-linecap="round"/>')
            for a, b in pts: o.append(f'<circle cx="{a:.1f}" cy="{b:.1f}" r="3.7" fill="{C[key]}" stroke="{C["bg"]}" stroke-width="1.2"/>')
        for r, anchor, dx in ((1, "start", -4), (100000, "end", 4)):
            q = D[(kind, r, n)]
            text(xs(r) + dx, ys(max(q.values())) - 10, f"{factor(q['main'] / q['new'])}x", 12, "ink", anchor, 600, f'paint-order="stroke" stroke="{C["bg"]}" stroke-width="3" stroke-linejoin="round"')
text(L + (W - L - R) / 2, H - 12, "Rows of t", 12, anchor="middle")
o.append("</svg>"); open(OUT, "w").write("\n".join(o) + "\n")
