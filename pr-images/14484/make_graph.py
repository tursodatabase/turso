#!/usr/bin/env python3
"""make_graph.py <light|dark> <out.svg>: the CPU time of NotIn and of a temporary index against the number of rows.
One panel for each length of the list. The rows of panels are integers, texts, and texts with COLLATE NOCASE. The
values come from cpu-time.csv. A browser converts the SVG to a PNG."""
import csv, math, os, sys
MODE, OUT = sys.argv[1], sys.argv[2]
C = {"light": dict(bg="#ffffff", ink="#191919", ink2="#59636e", grid="#e7e7e7", axis="#c2c2c2", new="#257de0", idx="#f47230"),
     "dark": dict(bg="#0d1117", ink="#efefef", ink2="#9c9c9c", grid="#262c36", axis="#474747", new="#338ced", idx="#e76624")}[MODE]
D = {}
for r in csv.DictReader(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "cpu-time.csv"))):
    D[(r["type"], int(r["rows"]), int(r["items"]))] = (float(r["notin_us"]), float(r["temporary_index_us"]), r["times_as_fast"])
ROWS, ITEMS = [1, 10, 100, 1000, 10000, 100000], [3, 10, 30, 100, 300, 1000]
KINDS = (("int", "Integers"), ("text", "Texts, compared byte by byte (COLLATE BINARY)"), ("nocase", "Texts with COLLATE NOCASE"))
W, L, R, GAP = 860, 56, 16, 13
PW, PH = (W - L - R - GAP * 5) / 6, 178
TOP, ROWGAP, BOTTOM = 136, 82, 48
H = TOP + len(KINDS) * PH + (len(KINDS) - 1) * ROWGAP + BOTTOM
Y0, Y1, PAD = math.log10(0.35), math.log10(120000), 10
o = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H:.0f}" viewBox="0 0 {W} {H:.0f}" font-family="Inter, system-ui, -apple-system, \'Segoe UI\', sans-serif">',
     f'<rect width="{W}" height="{H:.0f}" fill="{C["bg"]}"/>']
def text(x, y, s, size=11.5, fill="ink2", anchor="start", weight=400, extra=""):
    o.append(f'<text x="{x:.1f}" y="{y:.1f}" font-size="{size}" fill="{C[fill]}" text-anchor="{anchor}" font-weight="{weight}" {extra}>{s}</text>')
def line(x1, x2, y, color): o.append(f'<line x1="{x1:.1f}" x2="{x2:.1f}" y1="{y:.1f}" y2="{y:.1f}" stroke="{C[color]}" stroke-width="1"/>')
TAB = 'style="font-variant-numeric:tabular-nums"'
text(L, 24, "CPU time of SELECT count(*) FROM t WHERE column IN (list)", 15.5, "ink", weight=600)
text(L, 45, "Release build on x86-64, minimum of 5 runs. No row is in the list. Both axes are logarithmic.", 12)
x = L
for key, name, width in (("new", "NotIn (this pull request)", 172), ("idx", "Temporary index in Turso (design of SQLite)", 286)):
    o.append(f'<line x1="{x}" x2="{x+22}" y1="69" y2="69" stroke="{C[key]}" stroke-width="2" stroke-linecap="round"/><circle cx="{x+11}" cy="69" r="4" fill="{C[key]}"/>')
    text(x + 29, 73, name, 12.5, "ink"); x += 29 + width
text(x, 73, f'<tspan font-weight="600" fill="{C["ink"]}">1.5x</tspan> means: NotIn is 1.5 times as fast', 12.5)
for ri, (kind, noun) in enumerate(KINDS):
    top = TOP + ri * (PH + ROWGAP)
    ys = lambda us: top + PH - (math.log10(us) - Y0) / (Y1 - Y0) * PH
    text(L, top - 28, noun, 13, "ink", weight=600)
    for ci, n in enumerate(ITEMS):
        left = L + ci * (PW + GAP); xs = lambda r: left + PAD + math.log10(r) / 5 * (PW - 2 * PAD)
        text(left, top - 9, f"{n:,} items", 12, "ink2")
        for t in (1, 10, 100, 1000, 10000, 100000):
            line(left, left + PW, ys(t), "grid")
            if ci == 0: text(L - 8, ys(t) + 4, f"{t:g} us" if t < 1000 else f"{t/1000:g} ms", anchor="end", extra=TAB)
        line(left, left + PW, top + PH, "axis")
        for r, s in ((1, "1"), (100, "100"), (100000, "100K")): text(xs(r), top + PH + 17, s, anchor="middle", extra=TAB)
        for key, j in (("idx", 1), ("new", 0)):
            pts = [(xs(r), ys(D[(kind, r, n)][j])) for r in ROWS]
            o.append(f'<polyline points="{" ".join(f"{a:.1f},{b:.1f}" for a, b in pts)}" fill="none" stroke="{C[key]}" stroke-width="2" stroke-linejoin="round" stroke-linecap="round"/>')
            for a, b in pts: o.append(f'<circle cx="{a:.1f}" cy="{b:.1f}" r="3.7" fill="{C[key]}" stroke="{C["bg"]}" stroke-width="1.2"/>')
        for r, anchor, dx in ((1, "start", -4), (100000, "end", 4)):
            q = D[(kind, r, n)]
            text(xs(r) + dx, ys(max(q[0], q[1])) - 9, f"{q[2]}x", 12, "ink", anchor, 600, f'paint-order="stroke" stroke="{C["bg"]}" stroke-width="3" stroke-linejoin="round"')
text(L + (W - L - R) / 2, H - 12, "Rows of the table", 12, anchor="middle")
o.append("</svg>"); open(OUT, "w").write("\n".join(o) + "\n")
