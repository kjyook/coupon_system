"""Summarize the measurements after verifying sample counts, positions and timing columns."""
import argparse
import csv
import math
from collections import defaultdict
from pathlib import Path
from statistics import median


def summarize(path, blocks):
    with path.open() as samples:
        rows = list(csv.DictReader(samples))
    groups = defaultdict(list)
    seen = set()
    for row in rows:
        key = (row["mode"], row["condition"])
        trial = int(row["block"]), *key, int(row["trial"])
        assert trial not in seen
        seen.add(trial)
        assert int(row["a_offset"]) + 1 == int(row["b_offset"])
        delay = float(row["after_202_ms"])
        assert delay >= 0 and abs(float(row["post_to_result_ms"]) - float(row["post_ms"]) - delay) < 0.01
        if row["condition"] == "held":
            assert float(row["unlock_after_202_ms"]) >= 1000
        groups[key].append(row)
    print(path.name, "mode condition n p50_ms p95_ms first_lookup")
    for mode in ("spring", "ring", "parallel"):
        for condition in ("free", "held"):
            group = groups[mode, condition]
            expected = {(i, j) for i in range(1, blocks + 1) for j in range(1, 11)}
            assert {(int(r["block"]), int(r["trial"])) for r in group} == expected
            values = sorted(float(r["after_202_ms"]) for r in group)
            p95 = values[math.ceil(0.95 * len(values)) - 1]
            first = sum(r["lookup_count"] == "1" for r in group)
            print(mode, condition, len(group), f"{median(values):.1f}", f"{p95:.1f}", first)
    assert len(rows) == 60 * blocks


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("api", type=Path)
    parser.add_argument("page", nargs="?", type=Path)
    args = parser.parse_args()
    summarize(args.api, 3)
    if args.page:
        summarize(args.page, 1)
