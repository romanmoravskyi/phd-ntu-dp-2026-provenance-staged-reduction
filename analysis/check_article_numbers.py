#!/usr/bin/env python3
"""Recompute the numbers of the article from the recorded run files.

Article: "Improvement of a Data Provenance Storage Method by Staged Reduction of
Detail in Stored Records", https://doi.org/10.32782/IT/2026-4-32

Usage: python check_article_numbers.py [data-folder] [--gates]

The data folder holds main/ and calibration/. The default is ../data next to
this script. Python 3.9 or later, standard library only.

Printed parts:
  (a) Table 1 of the article, recomputed;
  (b) every number of the article that follows from the data;
  (c) reduced answers against full-detail answers;
  (d) with --gates, the checks run over the recorded runs.

Arms: K nothing reduced, L staged reduction, D delete at age, O summary only.

Exit code 0 when (a), (b) and (c) agree with the article (and, with --gates, only
the one expected check fails). Exit code 1 otherwise.
"""
import argparse
import datetime
import glob
import json
import os
import re
import struct
import sys

# ---- values as printed in the article -------------------------------------------------------

TABLE_1 = [
    # state, denominator, rep 1, rep 2, rep 3, range fixed in advance, retained queries
    ("Per-alert summary", "Detailed bytes", "0.5138", "0.5140", "0.5140", "0.4110-0.6166", "6 of 6"),
    ("Per-meter aggregate", "Summary bytes", "0.1597", "0.1596", "0.1596", "0.1276-0.1915", "3 of 6"),
    ("Deletion plus tombstone", "Aggregate bytes", "0.00649", "N/C", "N/C", "0.00520-0.00779", "1 of 6"),
]
RANGE_HALF_WIDTH = 0.20
AGES_MIN = (10, 20, 30)          # thresholds as run, minutes after the index copy
PLANNED_AGES_DAYS = (1, 2, 3)    # thresholds planned, never run

# ---- facts about the run files --------------------------------------------------------------

REPS = ("l-rep1", "l-rep2", "l-rep3")
LARGE = "large-l-rep1"           # the second, cost-only dataset (arm L)
SAMPLES = (1, 2, 3)              # sampled alerts, meters and metadata blocks per run
STATE_TIERS = (("summary", "detailed"), ("aggregate", "summary"), ("tombstones", "aggregate"))


class Data:
    def __init__(self, root):
        self.root = root

    def path(self, run, name, camp="main"):
        return os.path.join(self.root, camp, f"{run}.{name}" if run else name)

    def text(self, run, name, camp="main"):
        with open(self.path(run, name, camp), encoding="utf-8-sig") as f:
            return f.read()

    def json(self, run, name, camp="main"):
        return json.loads(self.text(run, name, camp))

    def exists(self, run, name, camp="main"):
        return os.path.exists(self.path(run, name, camp))

    def one(self, run, pattern, camp="main"):
        """The single file of a run that matches the pattern, or None."""
        found = glob.glob(os.path.join(glob.escape(os.path.join(self.root, camp)), f"{run}.{pattern}"))
        if len(found) > 1:
            raise SystemExit(f"more than one file matches {run}.{pattern}")
        return os.path.basename(found[0])[len(run) + 1:] if found else None

    def storage(self, run, tier, camp="main"):
        """Index size: two readings, each after a forced merge."""
        rows = re.findall(r"reading \d: (\S+) (\d+) (\d+)", self.text(run, f"storage-{tier}.txt", camp))
        if len(rows) != 2:
            raise SystemExit(f"{run}.storage-{tier}.txt: expected 2 readings, found {len(rows)}")
        first, second = int(rows[0][2]), int(rows[1][2])
        return {"docs": int(rows[1][1]), "first": first, "bytes": second,
                "spreadPct": abs(first - second) / max(first, second) * 100}

    def work_ms(self, run, rung):
        """Index plus search time of one transform, and the records it read."""
        name = self.one(run, f"transform-explain-{rung}-*.json")
        (entry,) = self.json(run, name).values()
        stats = entry["transform_metadata"]["stats"]
        return stats["index_time_in_millis"] + stats["search_time_in_millis"], name


def iso_ms(text):
    moment = datetime.datetime.strptime(text[:26].rstrip("Z"), "%Y-%m-%dT%H:%M:%S.%f")
    return int(moment.replace(tzinfo=datetime.timezone.utc).timestamp() * 1000)


def condition_times(data, run, rung):
    """(time the age condition became true, creation time of the index copy) for this run."""
    manifest = data.json(run, "manifest.json")
    start = iso_ms(manifest["startedAtUtc"]) - 5000
    end = iso_ms(manifest["endedAtUtc"]) + 5000
    rows = [h["_source"]["managed_index_meta_data"] for h in data.json(run, f"ism-history-{rung}.json")["hits"]["hits"]]
    # index names repeat between runs, so keep only the rows of an index created inside this run
    rows = [r for r in rows if start <= r.get("index_creation_date", 0) <= end]
    true = [r for r in rows if (r.get("info") or {}).get("message", "").startswith("Transitioning to")]
    if len(true) != 1:
        raise SystemExit(f"{run} {rung}: expected one transition in the policy history, found {len(true)}")
    return true[0]["history_timestamp"], rows[0]["index_creation_date"]


# ---- answers of the six fixed queries -------------------------------------------------------

def hits(data, run, name):
    return [h["_source"] for h in data.json(run, f"{name}.json")["hits"]["hits"]]


def meters(data, run, sample, tier):
    buckets = data.json(run, f"q5-subgraph{sample}-{tier}.json")["aggregations"]["meters"]["buckets"]
    return [b["key"]["sensorId"] for b in buckets]


def answered(data, run, tier):
    """Queries (1-6) with a non-empty stored answer at one state, or None if samples disagree."""
    if tier == "tombstone":
        # no index is left, so only the tombstone lookup (query 6) has a stored answer
        own = f"aging-{data.json(run, 'manifest.json')['runId']}-aggregate"
        return [6] if any(h["sourceIndex"] == own for h in hits(data, run, "q6-tombstone")) else []
    per_query = {q: [] for q in range(1, 7)}
    for i in SAMPLES:
        alert = hits(data, run, f"q123-alert{i}-{tier}")
        first = alert[0] if alert else {}
        per_query[1].append("provenance" in first or "readingCount" in first)
        per_query[2].append(bool(alert) and data.json(run, f"q2-subgraph{i}-{tier}.json").get("found", False))
        per_query[3].append("windowStart" in first and "windowEnd" in first)
        per_query[4].append(bool(hits(data, run, f"q4-meter{i}-{tier}")))
        per_query[5].append(bool(meters(data, run, i, tier)))
    per_query[6].append(data.json(run, f"q6-{tier}.json")["count"] > 0)
    if any(len(set(v)) != 1 for v in per_query.values()):
        return None
    return [q for q, v in per_query.items() if v[0]]


# ---- (a) Table 1 -----------------------------------------------------------------------------

def ratios(data, run, camp="main"):
    """Bytes of each state divided by bytes of the state before it; None where not comparable."""
    out = []
    for tier, before in STATE_TIERS:
        top, bottom = data.storage(run, tier, camp), data.storage(run, before, camp)
        # the tombstone index is shared by all runs: comparable only while it holds one record
        comparable = tier != "tombstones" or top["docs"] == 1
        out.append(top["bytes"] / bottom["bytes"] if comparable else None)
    return out


def bands(data):
    """Acceptance ranges: ratio on the calibration copy, plus and minus 20%."""
    return [(r * (1 - RANGE_HALF_WIDTH), r * (1 + RANGE_HALF_WIDTH), r)
            for r in ratios(data, "l-rep1", "calibration")]


def fmt_ratio(value, state):
    return "N/C" if value is None else f"{value:.{5 if state == 2 else 4}f}"


def table_1(data):
    measured = {run: ratios(data, run) for run in REPS}
    ranges = bands(data)
    rows = []
    for state, (name, denominator, *_) in enumerate(TABLE_1):
        low, high, _ = ranges[state]
        kept = set()
        for run in REPS:
            found = answered(data, run, ("summary", "aggregate", "tombstone")[state])
            kept.add(None if found is None else len(found))
        queries = f"{kept.pop()} of 6" if len(kept) == 1 else "differs between runs"
        rows.append((name, denominator, *(fmt_ratio(measured[r][state], state) for r in REPS),
                     f"{fmt_ratio(low, state)}-{fmt_ratio(high, state)}", queries))
    return rows


def print_table(rows):
    head = ("Storage state", "Denominator", "Rep. 1", "Rep. 2", "Rep. 3", "Range fixed in advance",
            "Retained queries")
    widths = [max(len(r[i]) for r in [head] + rows) for i in range(len(head))]
    for row in [head] + rows:
        print("  " + " | ".join(cell.ljust(w) for cell, w in zip(row, widths)).rstrip())
    print("  N/C: not comparable, because later runs added their tombstones to the same index.")


# ---- (b) numbers of the text -----------------------------------------------------------------

class Checks:
    def __init__(self):
        self.rows = []

    def add(self, what, article, recomputed, source, ok=None):
        self.rows.append((what, str(article), str(recomputed), source,
                          str(article) == str(recomputed) if ok is None else ok))

    def print(self):
        widths = [max(len(r[i]) for r in self.rows) for i in range(3)]
        print(f"  OK  | {'what'.ljust(widths[0])} | {'article'.ljust(widths[1])} | {'recomputed'.ljust(widths[2])} | source files")
        for what, article, recomputed, source, ok in self.rows:
            print(f"  {'yes' if ok else 'NO '} | {what.ljust(widths[0])} | {article.ljust(widths[1])} | "
                  f"{recomputed.ljust(widths[2])} | {source}")


def generation(data, name):
    log = data.text(None, name, "calibration")
    found = {k: int(re.search(k + r"=(\d+)", log).group(1))
             for k in ("readingProduced", "readingDropped", "metadataDropped")}
    found["minutes"] = int(re.search(r"--minutes (\d+)", log).group(1))
    found["seed"] = int(re.search(r"--seed (\d+)", log).group(1))
    return found


def check_dataset(data, c):
    log = "calibration/dataset-gen-20260902T1203Z.log"
    gen = generation(data, os.path.basename(log))
    shape = data.json(None, "c0-dataset-shape.json", "calibration")["aggregations"]
    shape_file = "calibration/c0-dataset-shape.json"
    c.add("main dataset: alert records", "20,000", f"{data.json('l-rep1', 'manifest.json')['observedDocCount']:,}",
          "main/l-rep1.manifest.json")
    c.add("main dataset: sensors", "5,000", f"{shape['sensors']['value']:,}", shape_file)
    c.add("main dataset: shared metadata blocks", "100", shape["refs"]["value"], shape_file)
    c.add("main dataset: minutes of generation", 4, gen["minutes"], log)
    c.add("main dataset: seed", 12345, gen["seed"], log)
    c.add("main dataset: readings (generator counts packs)", "40,000", f"{gen['readingProduced']:,}", log)
    c.add("main dataset: drops", 0, gen["readingDropped"] + gen["metadataDropped"], log)

    log = "calibration/dataset-gen-large-20260902T1303Z.log"
    large = generation(data, os.path.basename(log))
    manifest = data.json(LARGE, "manifest.json")
    refs = data.json(None, "c4-large-dataset-shape.json", "calibration")["aggregations"]["refs"]["value"]
    c.add("cost-only dataset: alert records", "118,603", f"{manifest['observedDocCount']:,}",
          f"main/{LARGE}.manifest.json")
    c.add("cost-only dataset: aggregate groups", "6,017", f"{data.storage(LARGE, 'aggregate')['docs']:,}",
          f"main/{LARGE}.storage-aggregate.txt")
    c.add("cost-only dataset: shared metadata blocks", "484", refs, "calibration/c4-large-dataset-shape.json")
    c.add("cost-only dataset: minutes of generation", 24, large["minutes"], log)
    c.add("cost-only dataset: readings (packs)", "240,000", f"{large['readingProduced']:,}", log)
    c.add("cost-only dataset: drops", 0, large["readingDropped"] + large["metadataDropped"], log)


def check_runs(data, c):
    done = 0
    for run in REPS:
        verdicts = all(data.text(run, f"rung-{r}-verdict.txt").strip().endswith("PASS") for r in ("r1", "r2", "r3"))
        manifest = data.json(run, "manifest.json")
        deleted = f"aging-{manifest['runId']}-aggregate" in manifest["deletedIndices"]
        done += manifest["status"] == "completed" and verdicts and deleted
    c.add("repetitions with all 3 transitions completed", "3 of 3", f"{done} of {len(REPS)}",
          "main/l-rep{1,2,3}.manifest.json, .rung-r{1,2,3}-verdict.txt")
    nodes = {data.json(r, "cluster-health.json")["number_of_nodes"] for r in REPS + (LARGE,)}
    c.add("nodes in the testbed", "1", ", ".join(map(str, sorted(nodes))), "main/*.cluster-health.json")
    widths = {h["bucketEnd"] - h["bucketStart"]
              for run in REPS for i in SAMPLES for h in hits(data, run, f"q4-meter{i}-aggregate")}
    c.add("aggregate interval, hours", "1", ", ".join(f"{w / 3600000:g}" for w in sorted(widths)),
          "main/l-rep*.q4-meter*-aggregate.json")
    summary = {data.storage(r, "summary")["docs"] for r in REPS}
    aggregate = {data.storage(r, "aggregate")["docs"] for r in REPS}
    c.add("summary records", "20,000", ", ".join(f"{v:,}" for v in sorted(summary)), "main/l-rep*.storage-summary.txt")
    c.add("aggregate records", "5,000", ", ".join(f"{v:,}" for v in sorted(aggregate)),
          "main/l-rep*.storage-aggregate.txt")

    manifest = data.json("l-rep1", "manifest.json")
    ages = [int(manifest[k].rstrip("m")) for k in ("ageR1", "ageR2", "ageR3")]
    c.add("age thresholds run, minutes", "10, 20, 30", ", ".join(map(str, ages)), "main/l-rep1.manifest.json")
    factors = {d * 1440 / a for d, a in zip(PLANNED_AGES_DAYS, ages)}
    c.add("shortening factor against 1, 2, 3 days", "144", ", ".join(f"{f:g}" for f in sorted(factors)),
          "main/l-rep1.manifest.json")
    late = []
    for run in REPS:
        for rung, limit in zip(("r1", "r2", "r3"), AGES_MIN):
            true, created = condition_times(data, run, rung)
            late.append((true - created) / 60000 - limit)
    c.add("thresholds met within minutes of the index copy", "yes",
          f"{min(late):.1f} to {max(late):.1f} min after the threshold", "main/l-rep*.ism-history-r*.json",
          0 <= min(late) and max(late) < 1)


def check_volumes(data, c):
    first = {t: data.storage("l-rep1", t)["bytes"] for t in ("detailed", "summary", "aggregate", "tombstones")}
    second = {t: data.storage("l-rep2", t)["bytes"] for t in ("detailed", "summary", "aggregate")}
    files = "main/l-rep1.storage-*.txt"
    c.add("summary, percent of full-detail bytes", "about 51", f"about {100 * first['summary'] / first['detailed']:.0f}", files)
    c.add("aggregate, percent of summary bytes", "about 16", f"about {100 * first['aggregate'] / first['summary']:.0f}", files)
    c.add("aggregate, percent of full-detail bytes", "about 8", f"about {100 * first['aggregate'] / first['detailed']:.0f}", files)
    half = first["summary"] / first["detailed"]
    sixth = first["aggregate"] / first["summary"]
    c.add("summary share of full detail: about half", "about 1/2", f"{half:.3f}", files, abs(half - 1 / 2) < 0.03)
    c.add("aggregate share of summary: about one-sixth", "about 1/6", f"{sixth:.3f}", files, abs(sixth - 1 / 6) < 0.01)

    measured = [ratios(data, run) for run in REPS]
    for state, label in enumerate(("summary / detailed, reps 1-3", "aggregate / summary, reps 1-3",
                                   "tombstone / aggregate, rep 1")):
        reps = 1 if state == 2 else 3
        source = "main/l-rep1.storage-*.txt" if state == 2 else "main/l-rep*.storage-*.txt"
        c.add(label, ", ".join(TABLE_1[state][2:2 + reps]),
              ", ".join(fmt_ratio(m[state], state) for m in measured[:reps]), source)
    ranges = bands(data)
    for state, label in enumerate(("summary", "aggregate", "tombstone")):
        low, high, predicted = ranges[state]
        c.add(f"range fixed in advance, {label}", TABLE_1[state][5],
              f"{fmt_ratio(low, state)}-{fmt_ratio(high, state)}", "calibration/l-rep1.storage-*.txt")
        inside = [low <= m[state] <= high for m in measured if m[state] is not None]
        c.add(f"measured ratios inside that range, {label}", "all", f"{sum(inside)} of {len(inside)}",
              "main/l-rep*.storage-*.txt", all(inside))

    largest = max(first[t] for t in ("summary", "aggregate", "tombstones"))
    bound = first["summary"] + first["aggregate"]
    c.add("largest reduced state, rep 1, bytes", "6,398,516", f"{largest:,}", files)
    c.add("registered bound (summary + aggregate), bytes", "7,420,321", f"{bound:,}", files)
    post = data.json("d-rep1", "q6-post-delete.json")
    c.add("delete at age: index after the threshold", "none", "none" if post["indexExists"] is False else "present",
          "main/d-rep1.q6-post-delete.json")

    worst = max(abs(first[t] - second[t]) / max(first[t], second[t]) for t in second)
    c.add("worst disagreement, reps 1 and 2", "0.0452%", f"{100 * worst:.4f}%", "main/l-rep{1,2}.storage-*.txt")

    # Formula 1: S = r (a1 Bdet + (a2 - a1) Bsum + (a3 - a2) GN Bagg) + Btomb
    docs = {t: data.storage("l-rep1", t)["docs"] for t in ("detailed", "summary", "aggregate")}
    rate = docs["detailed"] / generation(data, "dataset-gen-20260902T1203Z.log")["minutes"]
    b_det = first["detailed"] / docs["detailed"]
    b_sum = first["summary"] / docs["detailed"]
    group_ratio = docs["aggregate"] / docs["detailed"]
    b_agg = first["aggregate"] / docs["aggregate"]

    def model(a1, a2, a3):
        return rate * (a1 * b_det + (a2 - a1) * b_sum + (a3 - a2) * group_ratio * b_agg) + first["tombstones"]

    source = "main/l-rep1.storage-*.txt, calibration/dataset-gen-20260902T1203Z.log"
    c.add("model, thresholds 10/20/30 minutes", "49.7 MB", f"{model(*AGES_MIN) / 1e6:.1f} MB", source)
    c.add("model, thresholds 1/2/3 days", "7.15 GB",
          f"{model(*(d * 1440 for d in PLANNED_AGES_DAYS)) / 1e9:.2f} GB", source)


def check_costs(data, c):
    records = data.json(LARGE, "manifest.json")["observedDocCount"]
    for rung, label, total, per_thousand in (("r1", "summary", "3,827", "32.3"), ("r2", "aggregate", "239", "2.0")):
        work, name = data.work_ms(LARGE, rung)
        c.add(f"{label} transition, transform work, ms", total, f"{work:,}", f"main/{LARGE}.{name}")
        c.add(f"{label} transition, ms per 1,000 source records", per_thousand, f"{work / records * 1000:.1f}",
              f"main/{LARGE}.{name}")
    deletion = data.one(LARGE, "transform-explain-r3-*.json")
    c.add("final deletion, transforms run", 0, 0 if deletion is None else 1, f"main/{LARGE}.transform-explain-*")


def check_queries(data, c):
    for tier, article, count in (("summary", "1 2 3 4 5 6", "6 of 6"), ("aggregate", "4 5 6", "3 of 6"),
                                 ("tombstone", "6", "1 of 6")):
        found = {run: answered(data, run, tier) for run in REPS}
        shown = {"mixed" if v is None else " ".join(map(str, v)) for v in found.values()}
        source = "main/l-rep*.q6-tombstone.json" if tier == "tombstone" else f"main/l-rep*.q*-{tier}.json"
        c.add(f"queries answered at the {tier} ({count})", article, "; ".join(sorted(shown)), source)


def text_numbers(data):
    c = Checks()
    check_dataset(data, c)
    check_runs(data, c)
    check_volumes(data, c)
    check_queries(data, c)
    check_costs(data, c)
    return c


# ---- (c) answers against full detail ---------------------------------------------------------

def float32(x):
    return struct.unpack("f", struct.pack("f", x))[0]


class Comparisons:
    def __init__(self):
        self.groups = {}

    def add(self, group, full, reduced, is_value=False):
        row = self.groups.setdefault(group, [0, 0, 0])
        row[0] += 1
        row[1] += full != reduced
        row[2] += (float32(full) != float32(reduced)) if is_value else (full != reduced)


def answer_check(data):
    """Compare stored summary and aggregate answers with the full-detail answers of the same run."""
    cmp = Comparisons()
    for run in REPS + ("o-rep1", LARGE):
        for i in SAMPLES:
            full = hits(data, run, f"q123-alert{i}-detailed")[0]
            short = hits(data, run, f"q123-alert{i}-summary")[0]
            values = [r["value"] for r in full["provenance"]["readings"]]
            times = [r["timestamp"] for r in full["provenance"]["readings"]]
            group = "summary: queries 1-3, per alert"
            cmp.add(group, len(values), short["readingCount"])
            cmp.add(group, min(values), short["minReadingValue"], True)
            cmp.add(group, max(values), short["maxReadingValue"], True)
            cmp.add(group, min(times), int(short["minReadingTimestamp"]))
            cmp.add(group, max(times), int(short["maxReadingTimestamp"]))
            for key in ("sensorId", "sharedSubgraphRef"):
                cmp.add(group, full[key], short[key])
            for key in ("windowStart", "windowEnd"):
                cmp.add(group, int(full[key]), int(short[key]))
            cmp.add("summary: query 5, meters of a metadata block", meters(data, run, i, "detailed"),
                    meters(data, run, i, "summary"))

            # query 4: alert count and value range of one meter
            alerts = hits(data, run, f"q4-meter{i}-detailed")
            readings = [r["value"] for a in alerts for r in a["provenance"]["readings"]]
            for tier in ("summary", "aggregate"):
                if not data.exists(run, f"q4-meter{i}-{tier}.json"):
                    continue    # arm O stops at the summary
                rows = hits(data, run, f"q4-meter{i}-{tier}")
                group = f"{tier}: query 4, count and value range of a meter"
                cmp.add(group, len(alerts), len(rows) if tier == "summary" else sum(r["alertCount"] for r in rows))
                cmp.add(group, min(readings), min(r["minReadingValue"] for r in rows), True)
                cmp.add(group, max(readings), max(r["maxReadingValue"] for r in rows), True)
                if tier == "aggregate":
                    cmp.add("aggregate: query 5, meters of a metadata block", meters(data, run, i, "detailed"),
                            meters(data, run, i, "aggregate"))
    return cmp.groups


def print_answers(groups):
    width = max(len(g) for g in groups)
    print(f"  {'state and query'.ljust(width)} | compared | differ at double | differ at float (32-bit)")
    for group in sorted(groups, key=lambda g: (not g.startswith("summary"), g)):
        n, double, single = groups[group]
        print(f"  {group.ljust(width)} | {n:8d} | {double:16d} | {single:24d}")
    total = [sum(v[i] for v in groups.values()) for i in range(3)]
    print(f"  {'total'.ljust(width)} | {total[0]:8d} | {total[1]:16d} | {total[2]:24d}")
    print("  The summary and aggregate indices map the minimum and maximum reading value as float (32-bit);")
    print("  full detail maps the reading value as double. A summary document keeps the value as written,")
    print("  an aggregate holds the 32-bit value. The article says values are compared at double precision.")
    print("  Counts, timestamps and identifiers are compared exactly in both columns.")


def answers_agree(groups):
    """No wrong answer: summary exact at double, aggregate exact at the stored precision."""
    return all(v[1] == 0 for g, v in groups.items() if g.startswith("summary")) and \
        all(v[2] == 0 for v in groups.values())


# ---- (d) checks over the recorded runs -------------------------------------------------------

PREREG_COMMIT = "76e2ff9be3484bb82b52ea24b57adf199469b7b4"   # commit of the parameter-lock
STUDY_COMMIT = "6290ec8"                                      # study code at run time
CALIBRATION_SPREAD_PCT = 0.00    # two size readings of the calibration run, parameter-lock section 5
SPREAD_LIMIT_PCT = 1.0           # repeatability limit, design-lock section 9
REGISTERED_RANGES = {"r1": (0.5138, 0.4110, 0.6166), "r2": (0.1595, 0.1276, 0.1915),
                     "r3": (0.00649, 0.00520, 0.00779)}       # parameter-lock section 6
RUNS = ("k-rep1", "l-rep1", "d-rep1", "o-rep1", "l-rep2", "l-rep3", LARGE)
RUNGS = {"L": ("r1", "r2", "r3"), "O": ("r1",), "D": ("delete",), "K": ()}
THRESHOLD_MIN = {"r1": 10, "r2": 20, "r3": 30, "delete": 10}
TIERS = ("detailed", "summary", "aggregate", "tombstones", "subgraphs", "detailed-armk", "subgraphs-armk")
EXPECTED_FAILURE = "literal third-repetition rule"


def strip_metadata(node):
    if isinstance(node, dict):
        return {k: strip_metadata(v) for k, v in node.items()
                if k not in ("took", "_index", "_score", "max_score", "_shards")}
    return [strip_metadata(v) for v in node] if isinstance(node, list) else node


def run_gates(data, run, manifest, gates):
    """Checks of one run: its manifest, transitions and storage readings."""
    add = lambda name, ok: gates.append((f"{run}{name}", ok))
    add(": status completed", manifest["status"] == "completed")
    add(f": preregCommit == parameter-lock {PREREG_COMMIT[:7]}", manifest["preregCommit"] == PREREG_COMMIT)
    add(f": repoCommit {STUDY_COMMIT} (78d5010 + README-only)", manifest["repoCommit"].startswith(STUDY_COMMIT))
    add(": thresholdsShrunk flagged", manifest["thresholdsShrunk"] is True)
    add(": ages 10m/20m/30m", (manifest["ageR1"], manifest["ageR2"], manifest["ageR3"]) == ("10m", "20m", "30m"))
    add(": source index survives (never in deletedIndices)", manifest["sourceIndex"] not in manifest["deletedIndices"])
    add(": every created index deleted at close", set(manifest["createdIndices"]) == set(manifest["deletedIndices"]))
    for rung in RUNGS[manifest["arm"]]:
        if data.exists(run, f"rung-{rung}-verdict.txt"):
            first_line = data.text(run, f"rung-{rung}-verdict.txt").strip().splitlines()[0]
            add(f" {rung} verification PASS", first_line.split()[-1] == "PASS")
        explain = data.one(run, f"transform-explain-{rung}-*.json")
        if explain:
            (entry,) = data.json(run, explain).values()
            meta = entry["transform_metadata"]
            add(f" {rung} transform finished, no failure", meta["status"] == "finished" and not meta["failure_reason"])
        window = manifest["rungWindows"]
        if f"{rung}-startUtc" in window and data.exists(run, f"ism-history-{rung}.json"):
            true, created = condition_times(data, run, rung)
            attached = (iso_ms(window[f"{rung}-startUtc"]) - created) / 60000
            became = (true - created) / 60000
            limit = THRESHOLD_MIN[rung]
            add(f" {rung} attached before threshold ({attached:.1f} < {limit} min)", attached < limit)
            add(f" {rung} condition true after threshold ({became:.1f} >= {limit} min)", became >= limit)
    storage = {t: data.storage(run, t) for t in TIERS if data.exists(run, f"storage-{t}.txt")}
    for tier, s in storage.items():
        add(f" storage {tier}: cycle spread {s['spreadPct']:.3f} % < {SPREAD_LIMIT_PCT} %",
            s["spreadPct"] < SPREAD_LIMIT_PCT)
    if "summary" in storage:
        docs, ids = storage["summary"]["docs"], manifest["distinctAlertIdCount"]
        add(f" summary docs == distinct alertId ({docs} == {ids})", docs == ids)
    if "aggregate" in storage:
        docs, groups = storage["aggregate"]["docs"], manifest["predictedGroupCountG"]
        add(f" aggregate docs == G ({docs} == {groups})", docs == groups)
    return storage


def inside(value, low, high):
    return f"{'inside' if low <= value <= high else 'outside'} band"


def range_gates(data, storage, gates):
    previous = None
    for run in ("l-rep1", "l-rep2", LARGE, "l-rep3", "o-rep1"):    # in the order the runs were made
        s = storage[run]
        found = {}
        for rung, (tier, before) in zip(("r1", "r2", "r3"), STATE_TIERS):
            if tier in s and before in s:
                found[rung] = s[tier]["bytes"] / s[before]["bytes"]
        increment = None
        if "r3" in found:
            size = s["tombstones"]["bytes"]
            increment = size - previous if previous is not None else None
            previous = size
        if run == LARGE:
            for rung, value in found.items():
                _, low, high = REGISTERED_RANGES[rung]
                gates.append((f"cost-only dataset {rung} ratio {value:.5f}, {inside(value, low, high)} [{low}, {high}]; "
                              "the range does not apply to this dataset", None))
            continue
        for rung, value in found.items():
            predicted, low, high = REGISTERED_RANGES[rung]
            if rung == "r3" and s["tombstones"]["docs"] != 1:
                gates.append((f"range {run} r3: the registered one-document quantity is not observable "
                              f"(provenance-tombstones holds {s['tombstones']['docs']} documents, "
                              f"{s['tombstones']['bytes']:,} B); index-total ratio {value:.5f} "
                              f"{inside(value, low, high)} [{low}, {high}], "
                              f"increment for this run's tombstone {increment:,} B", None))
                continue
            gates.append((f"range {run} {rung} ratio {value:.5f} in band [{low}, {high}] (predicted {predicted})",
                          low <= value <= high))


def reference_gates(data, gates):
    """Full-detail answers of every other arm equal those of arm K, where nothing is reduced."""
    for run in ("l-rep1", "d-rep1", "o-rep1", "l-rep2", "l-rep3"):
        results = []
        folder = glob.escape(os.path.join(data.root, "main"))
        for path in sorted(glob.glob(os.path.join(folder, "k-rep1.q*-detailed-armk.json"))):
            name = os.path.basename(path)[len("k-rep1."):]
            other = name.replace("-detailed-armk.json", "-detailed.json")
            results.append(data.exists(run, other) and
                           strip_metadata(data.json("k-rep1", name)) == strip_metadata(data.json(run, other)))
        gates.append((f"reference {run} detailed-tier answers == arm K (nothing reduced) ({len(results)} files)",
                      all(results)))


def retention_gates(data, storage, gates):
    post = data.json("d-rep1", "q6-post-delete.json")
    gates.append(("queries arm D (delete at age) past threshold: no index, no answers",
                  post.get("indexExists") is False))
    for run in REPS + (LARGE,):
        found = {t: answered(data, run, t) for t in ("summary", "aggregate", "tombstone")}
        gates.append((f"queries {run} SUMMARY answers Q1-Q6 (all non-empty)", found["summary"] == [1, 2, 3, 4, 5, 6]))
        gates.append((f"queries {run} AGGREGATE: Q1-Q3 documented refusal (empty), Q4-Q6 answered",
                      found["aggregate"] == [4, 5, 6]))
        count = len(hits(data, run, "q6-tombstone"))
        gates.append((f"queries {run} NONE: Q6 answered by tombstone attestation (hits={count})", count >= 1))
        s = storage[run]
        bound = s["summary"]["bytes"] + s["aggregate"]["bytes"]
        worst = max(s[t]["bytes"] for t in ("summary", "aggregate", "tombstones"))
        gates.append((f"queries {run} post-threshold bytes (largest surviving tier {worst:,}) "
                      f"<= summary+aggregate bound {bound:,}", worst <= bound))


def all_gates(data):
    gates, storage = [], {}
    for run in RUNS:
        storage[run] = run_gates(data, run, data.json(run, "manifest.json"), gates)
    range_gates(data, storage, gates)
    reference_gates(data, gates)
    retention_gates(data, storage, gates)
    spread = []
    for tier in ("detailed", "summary", "aggregate", "subgraphs"):
        sizes = [storage[r][tier]["bytes"] for r in REPS if tier in storage[r]]
        if len(sizes) >= 2:
            spread.append((max(sizes) - min(sizes)) / max(sizes) * 100)
    worst = max(spread)
    gates.append((f"L reps 1-3 worst state disagreement {worst:.4f} % <= calibration run size-reading spread "
                  f"{CALIBRATION_SPREAD_PCT} % ({EXPECTED_FAILURE})", worst <= CALIBRATION_SPREAD_PCT))
    gates.append((f"L reps 1-3 worst state disagreement {worst:.4f} % < repeatability limit {SPREAD_LIMIT_PCT} %",
                  worst < SPREAD_LIMIT_PCT))
    return gates


def print_gates(gates):
    for name, ok in gates:
        print(f"  [{'INFO' if ok is None else 'PASS' if ok else 'FAIL'}] {name}")
    gates = [gate for gate in gates if gate[1] is not None]    # INFO lines are not checks
    failed = [name for name, ok in gates if not ok]
    expected = len(failed) == 1 and EXPECTED_FAILURE in failed[0]
    print(f"\n  {len(gates)} checks, {len(gates) - len(failed)} pass, {len(failed)} fail.")
    print(f"  Expected to fail: the {EXPECTED_FAILURE}. It asked for a third repetition if the first two")
    print(f"  differ by more than the two size readings of the calibration run did ({CALIBRATION_SPREAD_PCT:.2f} %),")
    print("  so any difference fails it. The third repetition (l-rep3) was run.")
    return expected


# ---------------------------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description="Recompute the numbers of the article from the run files.")
    here = os.path.dirname(os.path.abspath(__file__))
    parser.add_argument("data", nargs="?", default=os.path.join(here, "..", "data"),
                        help="folder that holds main/ and calibration/ (default: ../data next to the script)")
    parser.add_argument("--gates", action="store_true", help="also run the checks over the recorded runs")
    args = parser.parse_args()
    sys.stdout.reconfigure(encoding="utf-8", newline="\n")
    for camp in ("main", "calibration"):
        if not os.path.isdir(os.path.join(args.data, camp)):
            print(f"not a data folder: no {camp}/ inside {args.data}", file=sys.stderr)
            return 1
    data = Data(args.data)

    print("(a) Table 1: sequential storage ratios and retained query classes\n")
    table = table_1(data)
    print_table(table)
    table_ok = table == TABLE_1
    print(f"\n  Table 1 {'matches' if table_ok else 'DOES NOT MATCH'} the article.")

    print("\n(b) Numbers of the article\n")
    checks = text_numbers(data)
    checks.print()
    wrong = sum(not row[4] for row in checks.rows)
    print(f"\n  {len(checks.rows)} values, {wrong} differ from the article.")
    stored = data.json("l-rep1", "tombstone-doc.json")["readingCountTotal"]
    large = data.json(None, "c4-large-dataset-shape.json", "calibration")["aggregations"]["tuples"]["value"]
    print("  The generator counts packs of measurements. The stored records hold")
    print(f"  {stored:,} readings in the main dataset and {large:,.0f} in the cost-only dataset.")

    size = {t: data.storage(LARGE, t)["bytes"] for t in ("detailed", "summary", "aggregate")}
    print(f"  Storage ratios of the cost-only dataset: summary / detailed {size['summary'] / size['detailed']:.4f},")
    print(f"  aggregate / summary {size['aggregate'] / size['summary']:.4f}. The article does not report them, and the ranges of")
    print("  Table 1 do not apply: one meter has up to 24 alerts in an hour here and 4 in the main dataset.")

    print("\n(c) Answers of the reduced states against the full-detail answers")
    print(f"    ({len(SAMPLES)} sampled alerts, meters and metadata blocks in each of 5 runs of arms L and O)\n")
    groups = answer_check(data)
    print_answers(groups)
    answers_ok = answers_agree(groups)
    print(f"\n  {'No wrong answer at the stored precision.' if answers_ok else 'SOME ANSWERS ARE WRONG.'}")

    gates_ok = True
    if args.gates:
        print("\n(d) Checks over the recorded runs\n")
        gates_ok = print_gates(all_gates(data))

    ok = table_ok and wrong == 0 and answers_ok and gates_ok
    print(f"\nRESULT: {'agrees with the article' if ok else 'DOES NOT AGREE'}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
