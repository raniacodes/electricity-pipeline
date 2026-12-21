import sys, os, collections
src, out = sys.argv[1], sys.argv[2]
for h in ("1","6","15"):
    rows = collections.defaultdict(list)
    with open(os.path.join(src, f"consumption_{h}.txt")) as f:
        next(f)
        for line in f:
            p = line.split("\t")
            rows[p[2]].append(line)
    dates = sorted(rows)
    april = [d for d in dates if d.startswith("2015-04")]
    recent = dates[-30:]
    keep = sorted(set(april) | set(recent))
    print(f"house {h}: april days={len(april)}, recent {recent[0]}..{recent[-1]}, rows/day min={min(len(rows[d]) for d in keep)}")
    for d in keep:
        y, m, dd = d.split("-")
        p = os.path.join(out, "consumption", f"year{y}", f"month{m}", f"day{dd}")
        os.makedirs(p, exist_ok=True)
        with open(os.path.join(p, f"readings_{h}_{y}_{m}_{dd}.tsv"), "w", newline="\n") as g:
            g.writelines(rows[d])
