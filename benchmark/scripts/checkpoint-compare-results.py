"""Pair the timed slots against the foreground run for each revision."""
import itertools
import json
import statistics
import sys
from pathlib import Path


def percentile99(values):
    return sorted(values)[(len(values) * 99 + 99) // 100 - 1]


def main():
    directory, profile, base, candidate = sys.argv[1:]
    directory = Path(directory)
    prefix = "CHECKPOINT_COMPARISON "
    rows = [
        json.loads(line[len(prefix):])
        for line in (directory / "test.log").read_text().splitlines()
        if line.startswith(prefix)
    ]
    by_trial = {
        (row["revision"], row["index"], row["updates"], row["round"], row["arm"]): row
        for row in rows
    }
    indexes = ("btree",) if profile == "pilot" else ("btree", "memory")
    updates = ("first",) if profile == "pilot" else ("first", "spread")
    rounds = range(1, 2 if profile == "pilot" else 4)
    arms = ("foreground", "source", "ordered")
    keys = set(itertools.product((base, candidate), indexes, updates, rounds, arms))
    if set(by_trial) != keys or len(rows) != len(keys):
        raise SystemExit("missing or duplicate checkpoint comparison trials")
    states = {
        (row["selected_data_bytes"], row["selected_segments"], row["verified_keys"],
         row["verified_sequence"], row["memory_limit_bytes"], row["segment_target_bytes"], row["key_bytes"])
        for row in rows
    }
    if len(states) != 1:
        raise SystemExit("fixture sizes or reopened state differ between comparison arms")
    for row in rows:
        if len(row["put_ns"]) != 1024 or min(row["put_ns"]) <= 0:
            raise SystemExit("missing timed Put samples")
    (directory / "results.jsonl").write_text("".join(json.dumps(row) + "\n" for row in rows))
    header = (
        "index", "updates", "arm", "base p99/fg", "candidate p99/fg", "base service/fg",
        "candidate service/fg", "candidate/base common-slot p99", "base overlap", "candidate overlap",
    )
    print("\t".join(header))
    pairs = []
    for index, update, arm in itertools.product(indexes, updates, arms[1:]):
        ratios = {base: [], candidate: []}
        for revision, round_number in itertools.product((base, candidate), rounds):
            foreground = by_trial[revision, index, update, round_number, "foreground"]
            checkpoint = by_trial[revision, index, update, round_number, arm]
            slots = checkpoint["overlap_slots"] or []
            if not slots or slots != sorted(set(slots)) or not all(0 <= s < 1024 for s in slots):
                raise SystemExit("missing or invalid overlap positions")
            reference = [foreground["put_ns"][slot] for slot in slots]
            observed = [checkpoint["put_ns"][slot] for slot in slots]
            result = {
                "revision": revision,
                "index": index,
                "updates": update,
                "arm": arm,
                "round": round_number,
                "overlap": len(slots),
                "p99_ns": percentile99(observed),
                "p99_ratio": percentile99(observed) / percentile99(reference),
                "service_ratio": sum(reference) / sum(observed),
                "checkpoint_ns": checkpoint["checkpoint_ns"],
                "join_ns": checkpoint["join_ns"],
                "process_read_bytes": checkpoint["process_read_bytes"],
                "file_refaults": checkpoint["cgroup_file_refaults"],
            }
            ratios[revision].append(result)
            pairs.append(result)
        median = lambda revision, metric: statistics.median(row[metric] for row in ratios[revision])
        common_ratios = []
        for round_number in rounds:
            old = by_trial[base, index, update, round_number, arm]
            new = by_trial[candidate, index, update, round_number, arm]
            slots = sorted(set(old["overlap_slots"]) & set(new["overlap_slots"]))
            if not slots:
                raise SystemExit("no common overlap positions across revisions")
            old_p99 = percentile99([old["put_ns"][slot] for slot in slots])
            new_p99 = percentile99([new["put_ns"][slot] for slot in slots])
            common_ratios.append(new_p99 / old_p99)
        relative_p99 = statistics.median(common_ratios)
        print(
            f"{index}\t{update}\t{arm}\t{median(base, 'p99_ratio'):.4f}\t"
            f"{median(candidate, 'p99_ratio'):.4f}\t{median(base, 'service_ratio'):.4f}\t"
            f"{median(candidate, 'service_ratio'):.4f}\t{relative_p99:.4f}\t"
            f"{sum(row['overlap'] for row in ratios[base])}\t"
            f"{sum(row['overlap'] for row in ratios[candidate])}"
        )
    (directory / "paired.jsonl").write_text("".join(json.dumps(row) + "\n" for row in pairs))


if __name__ == "__main__":
    main()
