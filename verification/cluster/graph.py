"""Print each transition between different states of a graph that TLC wrote.

usage: graph.py GRAPH.dot VARIABLE...
"""
import re
import sys


def cells(label, name):
    """`<<{2, 1}, {}>>` becomes `{1,2} {}`."""
    text = re.search(r"/\\\\ " + name + r" = (.*?)(?:\\n/|$)", label)[1]
    text = text.replace('\\"', "").replace(" ", "").removeprefix("<<").removesuffix(">>")
    parts = re.findall(r"\{[^}]*\}|[^,{}]+", text)
    return " ".join("{" + ",".join(sorted(part[1:-1].split(","))) + "}" if part[0] == "{" else part for part in parts)


names, edges = {}, set()
for line in open(sys.argv[1]):
    if node := re.match(r'(-?\d+) \[label="(.*)"(?:,style = filled)?\];?$', line):
        names[node[1]] = "|".join(cells(node[2], name) for name in sys.argv[2:])
    elif edge := re.match(r"(-?\d+) -> (-?\d+) ", line):
        edges.add(edge.groups())
for a, b in edges:
    if names[a] != names[b]:
        print(names[a], "=>", names[b])
