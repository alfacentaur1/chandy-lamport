"""Draws the leader's graph (GET /status of the leader, on stdin) as a tree
from the top down: the leader at the top, the leaves at the bottom.

Usage: curl -s http://<leader>/status | python3 scripts/demo/tree_view.py <leader-id>

The tree is the breadth-first tree from the leader; neighbors in port
order. Edges outside it (a graph with cycles) are listed below it.
"""
import json
import sys
from collections import deque

W = 7  # columns per leaf

graph = json.load(sys.stdin)["graph"]
root = sys.argv[1]
port = lambda node: node.rsplit(":", 1)[1]

children = {root: []}
seen = {root}
queue = deque([root])
while queue:
    u = queue.popleft()
    for v in sorted(graph.get(u) or [], key=port):
        if v not in seen:
            seen.add(v)
            children[u].append(v)
            children[v] = []
            queue.append(v)

pos = {}
leaves = 0


def place(u):
    global leaves
    if not children[u]:
        pos[u] = leaves * W + W // 2
        leaves += 1
        return
    for c in children[u]:
        place(c)
    pos[u] = (pos[children[u][0]] + pos[children[u][-1]]) // 2


place(root)
levels, frontier = [], [root]
while frontier:
    levels.append(frontier)
    frontier = [c for u in frontier for c in children[u]]

width = leaves * W + 2
lines = []
for i, level in enumerate(levels):
    row = [" "] * width
    for u in level:
        label = port(u)
        x = pos[u] - len(label) // 2
        row[x:x + len(label)] = label
    lines.append("".join(row).rstrip())
    if i + 1 == len(levels):
        break
    row = [" "] * width
    for u in level:
        cs = children[u]
        if not cs:
            continue
        a, b = pos[cs[0]], pos[cs[-1]]
        if a == b:
            row[a] = "│"
            continue
        for x in range(a, b + 1):
            row[x] = "─"
        for c in cs:
            row[pos[c]] = "┬"
        row[a], row[b] = "┌", "┐"
        row[pos[u]] = {"─": "┴", "┬": "┼"}.get(row[pos[u]], row[pos[u]])
    lines.append("".join(row).rstrip())

for line in lines:
    print("      " + line)

tree = {frozenset((u, c)) for u in children for c in children[u]}
extra = sorted({tuple(sorted((port(a), port(b)), key=int)) for a, nbs in graph.items()
                for b in nbs or [] if frozenset((a, b)) not in tree})
if extra:
    print("      other edges: " + "  ".join(a + "-" + b for a, b in extra))
missing = sorted(port(n) for n in graph if n not in seen)
if missing:
    print("      not connected: " + " ".join(missing))
