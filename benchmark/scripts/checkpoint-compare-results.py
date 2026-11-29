"""Pair the timed slots against the foreground run for each revision."""
import itertools
import json
import statistics
import sys
from pathlib import Path


def percentile99(values):
    return sorted(values)[(len(values) * 99 + 99) // 100 - 1]


def phase_overlap(directory, rows, revision):
    if sorted(row["updates"] for row in rows) != ["first", "spread"]:
        raise SystemExit("expected exactly one overlap trace per update pattern")
    expected = ("copy.source.scan", "copy.source.replay_finish", "copy.source.verify_moves")
    summaries = []
    print("updates\tepoch\tphase\tphase ms\tPut overlap ms\tPut calls touched\tafter last Put ms")
    for row in rows:
        if (row["revision"], row["index"], row["arm"], row["round"]) != (revision, "btree", "source", 1):
            raise SystemExit("expected a single traced baseline B+tree source arm per pattern")
        if row["memory_limit_bytes"] != 512 << 20 or row["selected_data_bytes"] <= row["memory_limit_bytes"]:
            raise SystemExit("trace fixture did not exceed the enforced cgroup limit")
        puts, phases = row["put_spans"], row["checkpoint_phases"]
        if len(puts) != 1024 or [p["end_ns"] - p["start_ns"] for p in puts] != row["put_ns"]:
            raise SystemExit("missing or inconsistent raw serial Put spans")
        if any(left["end_ns"] > right["start_ns"] for left, right in zip(puts, puts[1:])):
            raise SystemExit("foreground calls must be serial")
        for epoch in (1, 2):
            epoch_puts = [put for put in puts if put["epoch"] == epoch]
            epoch_phases = [phase for phase in phases if phase["epoch"] == epoch]
            if len(epoch_puts) != 512 or any(sum(p["phase"] == name for p in epoch_phases) != 1 for name in expected):
                raise SystemExit("missing or duplicate timed checkpoint phase")
            for phase in epoch_phases:
                start, end = phase["start_ns"], phase["end_ns"]
                if not 0 <= start <= end <= row["elapsed_ns"]:
                    raise SystemExit("checkpoint phase falls outside the trial")
                intersections = [
                    max(0, min(end, put["end_ns"]) - max(start, put["start_ns"]))
                    for put in epoch_puts
                ]
                overlap = sum(intersections)
                calls = sum(span > 0 for span in intersections)
                after = max(0, end - max(start, epoch_puts[-1]["end_ns"]))
                summaries.append(dict(
                    phase, updates=row["updates"], duration_ns=end - start,
                    put_overlap_ns=overlap, put_calls_touched=calls, after_last_put_ns=after,
                ))
                print(f"{row['updates']}\t{epoch}\t{phase['phase']}\t{(end - start) / 1e6:.3f}\t"
                      f"{overlap / 1e6:.3f}\t{calls}\t{after / 1e6:.3f}")
    (directory / "results.jsonl").write_text("".join(json.dumps(row) + "\n" for row in rows))
    (directory / "phase-overlap.jsonl").write_text("".join(json.dumps(row) + "\n" for row in summaries))


def main():
    directory, profile, base, candidate = sys.argv[1:]
    directory = Path(directory)
    prefix = "CHECKPOINT_COMPARISON "
    rows = [
        json.loads(line[len(prefix):])
        for line in (directory / "test.log").read_text().splitlines()
        if line.startswith(prefix)
    ]
    if profile == "overlap":
        phase_overlap(directory, rows, candidate)
        return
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
