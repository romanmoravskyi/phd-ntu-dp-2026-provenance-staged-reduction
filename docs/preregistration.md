# Pre-registration (excerpt)

This is an **excerpt**. It was written later, for this repository, from two documents that were fixed in a private repository before the main runs. The code and the data call them **design-lock** (rules, hypotheses, queries) and **parameter-lock** (values measured in calibration). The full documents are not published. Related work, schedule and working notes, including notes on how some choices were reached, are left out.

The dates below come from the author's private repository, so **an outside reader cannot check them independently**. The run manifests in this repository name the commit each run was made under (`preregCommit`). That is a record by the same author, not a proof.

## 1. Timeline (UTC)

| Time | Event |
|---|---|
| 2026-09-01 02:32:34 | design-lock, commit `97b7856` |
| 2026-09-02 07:16:59 | design-lock with addendum 1, commit `511d340`: only the condition for shortening the age thresholds changed (section 7) |
| 2026-09-02 12:03:09 | generation of the main dataset starts |
| 2026-09-02 12:12:03 to 16:07:32 | calibration runs, made under `511d340` |
| 2026-09-02 17:00:57 | parameter-lock, commit `76e2ff9` |
| 2026-09-02 17:02:46 to 17:35:15 | rehearsal of arm L, under `511d340`, not study data |
| 2026-09-02 17:35:19 | first main run (arm K), under `76e2ff9` |
| 2026-09-02 20:10:49 | last main run (arm L, repetition 3) ends |

A feasibility test on an older document format came before the first document. Its numbers enter no formula and no range.

## 2. States and reduction steps

`DETAILED --R1--> SUMMARY --R2--> AGGREGATE --R3--> NONE (tombstone)`

| Step | Result | Keeps | Adds | Drops |
|---|---|---|---|---|
| R1 | one summary per alert | alert, meter, reference to the shared metadata block, exact window start and end | number of readings, minimum and maximum value and time | the single readings, graph fields (`parentRefs`, `depth`, `fanIn`, `kind`), `tupleCount`, `timestamp`, `provenanceLevel` |
| R2 | one aggregate per meter, metadata block and 1-hour UTC interval | meter, reference to the metadata block, interval start and end | number of alerts, total number of readings, minimum and maximum value, first window start, last window end | alert identifiers, windows and reading counts of single alerts |
| R3 | one audit record (tombstone) per deleted index | proof that the records existed | index and policy name, time, totals of alerts, readings and meters, time range, path of states | everything else |

Each step is irreversible. It deletes its source index after the document count and the query answers are checked. This happens only on copies, never on the original dataset. The shared metadata index is not reduced.

The OpenSearch policy runs the R1 and R2 transforms and the final delete. After R2 the harness fills in the interval end (`bucketEnd`) with one update, because the transform cannot compute it. No policy action was found that writes the tombstone, so all runs use the fallback registered for this case: a script writes the tombstone, then the policy deletes the index.

## 3. Hypotheses and when each is false

| | Hypothesis | False if |
|---|---|---|
| H1 | All three steps run under policy control, and each storage ratio falls in its range (section 6) | a step fails, breaks a stated guarantee, or falls outside its range |
| H2 | For each query, the answer after a step is a documented coarser form of the answer before it | any answer contradicts the answer one state earlier |
| H3 | Past the delete threshold, staged reduction answers strictly more of the six queries than delete-at-age, and its storage is bounded by summary plus aggregate bytes | delete-at-age answers a query that staged reduction cannot, or the bound is exceeded |

The design-lock says in advance that delete-at-age always uses fewer bytes. It sets no target percentage.

## 4. Arms and order

| Arm | Policy |
|---|---|
| K | none: the reference for bytes and answers |
| L | all three steps |
| D | delete at the age at which R1 fires in L |
| O | R1 only (optional) |

Registered order: K, L, D, O, then L again on a fresh copy, never two arms at once. **A third L run happens only if the first two differ by more than the measurement spread found in calibration.** That spread was 0.00 %. The first two runs differed by up to 0.0452 % (summary state), so the third run was made. The order was K, L, D, O, L, then L on the second dataset (section 8), then the third L.

**Stop rule.** If a step fails its calibration check and no mechanism already in the design can fix it, the partial result is reported and no new mechanism is invented. The rule did not fire.

## 5. Six queries

| | Question | Last state that must answer |
|---|---|---|
| Q1 | Which readings contributed to alert X? After R1: count, value range, time range | SUMMARY |
| Q2 | Which meter, region, location and metadata block are behind alert X? | SUMMARY |
| Q3 | What window did alert X come from? | SUMMARY |
| Q4 | How many alerts did meter S raise in a period, and in what value range? | AGGREGATE |
| Q5 | Which meters in a region, or with a given metadata block, raised alerts in a period? | AGGREGATE |
| Q6 | Did provenance exist for a period, and where did it go? | NONE |

Below its last state a query must be refused. A wrong answer anywhere fails the arm.

**Sampling rule:** the first 3 alerts in ascending order of `alertId`, the meters that raised them (at most 3), and the metadata blocks of those meters. The period is always the full time span of the dataset.

## 6. Size measurement and predicted ratios

Size is the primary-store bytes of an index after a forced merge to one segment and a pause, read from `_cat/indices`, with the default codec everywhere. Two full cycles must differ by less than 1 %.

**This size check passed on the 4th attempt.** Attempt 1 (`l-rep1-attempt1-failed`) stopped on an error while saving evidence after the final delete. Attempts 2 and 3 (`l-rep1-attempt2-storage-spread`, `l-rep1-attempt3-storage-spread`) differed by 44.4 % and 44.3 % on the aggregate, because the merge ran before OpenSearch released retained copies of just-written documents. The harness now waits for that release. Attempt 4 (`l-rep1`) had a spread of 0.00 % and gave these inputs:

| State | Bytes | Documents | Bytes per document |
|---|---|---|---|
| full detail | 12,453,883 | 20,000 | 622.69 |
| summary | 6,398,842 | 20,000 | 319.94 |
| aggregate | 1,020,913 | 5,000 | 204.18 |
| tombstone | 6,630 | 1 | |

| Step | Ratio | Predicted | Range (±20 %) |
|---|---|---|---|
| R1 | summary / full detail | 0.5138 | 0.4110 to 0.6166 |
| R2 | aggregate / summary | 0.1595 | 0.1276 to 0.1915 |
| R3 | tombstone / aggregate | 0.00649 | 0.00520 to 0.00779 |

The ±20 % width was fixed in the design-lock, before calibration. The ratios come from calibration on the same dataset that the main runs use. The ranges therefore test repeatability, not an independent prediction.

## 7. Age thresholds

The design-lock fixed 1, 2 and 3 days. **These were never run.** Every run used **10, 20 and 30 minutes**, 144 times shorter. OpenSearch gives a copied index a new creation date, so the age of a copy starts at zero and the day thresholds could not be reached. Addendum 1, made before any calibration run, allows shorter thresholds in this case, if the managed index really reaches them. No clock is faked. The study shows nothing about operation over days.

## 8. Datasets

**Main:** 5,000 meters, 100 locations, 10 regions, 4 minutes, seed 12345, 0 drops: 20,000 alerts (the design-lock asked for at least 15,000) and 100 metadata blocks.

**Second, for the cost of a step only, arm L alone:** required if the R2 transform took less than 10.0 s in calibration. The same generator settings with 24 minutes gave 118,603 alerts, 6,017 aggregate groups and 484 metadata blocks. See deviation 2.

**The ranges of section 6 do not apply to the second dataset.** In its main run the summary took 0.5381 of the full detail (39,690,881 / 73,762,077 B) and the aggregate took 0.0355 of the summary (1,407,938 / 39,690,881 B). The second ratio is outside the R2 range of 0.1276 to 0.1915. The parameter-lock says why it is not a test of that range: here one meter has up to 24 alerts in an hour instead of 4, so one aggregate replaces more summaries and the ratio is a different quantity. This was written after the calibration run on the second dataset had shown its sizes, and before the main runs.

## 9. Deviations from the registered plan

1. **Values were compared as `float`, not `double`.** The design-lock says to cast to the mapped type and then require exact equality, and it expected 32-bit `float`. Calibration found the readings mapped as `double`, and the parameter-lock fixed: "Reading values compared after a cast to `double` (the mapped type)". The harness (`experiments/Run-Aging-Arm.ps1`, functions `Test-RungR1` and `Test-RungR2`) casts both sides to `[float]`, 32 bits. The minimum and maximum fields of the summary and the aggregate are also mapped as `float`. Recomputed from the stored answers of the main runs: the summary values agree exactly as `double`. All 24 minimum and maximum values of Q4 on the aggregate differ as `double` and agree as `float` (for example 513.6181640625 and 513.6181634826552).
2. **The reading of the 10-second rule was chosen after the figures were known.** The design-lock asks for the wall time of the transform. OpenSearch reports no start and end time per execution. Two figures were available from attempt 1: 0.486 s of index and search time, and 60.77 s from the scheduled start to the last update, which is about one scheduler period. The first requires the second dataset, the second does not. The author chose the first. The parameter-lock states this. The reported cost is therefore index plus search time, without paging and scheduler overhead.
3. **CPU was sampled less often.** The plan says every 5 s. The harness pauses 5 s after each reading, and the median interval in the main runs is 6.3 to 6.4 s.
4. **The automatic checks are narrower than the plan.** The plan checks all six queries at each state against arm K. The harness compares the summary with the full-detail copy of the same run for Q1, Q2, Q3 and Q5, but not for Q4 and Q6. It compares the aggregate with the summary. After R3 it runs only Q6. Q5 was run for a metadata block only, not for a region. Recomputed later from the stored answers: Q4 and Q6 on the summary agree with full detail, and the full-detail answers of the L, D and O runs on the main dataset are the same as those of arm K.

The article does not report arm O, the CPU samples or the policy delay (from age reached to step complete). Their raw data are in this repository.

**Added to the parameter-lock after the runs (2026-09-02 20:23:25):** the tombstone index is never cleared, so only the first L run measures a single tombstone, and the R3 range applies to that run alone. On the second dataset Q6 returned two tombstones, because two runs used the same index name.

## 10. Where the cited sections are

| Cited in the code or the data | In this excerpt |
|---|---|
| design-lock section 0 (document format; Rules A, B, C) | Rule C (value comparison): section 9, item 1. Not included: Rule A (region and location are read from the metadata block), Rule B (values are summarised per alert, not per type of reading) |
| design-lock section 1, "rung R1, R2, R3" | section 2. "Pending C2" in the manifests is older wording for the tombstone fallback. Not included: scheduler settings (1 minute, no jitter) |
| design-lock section 2 (H1, H2, H3) | section 3 |
| design-lock section 3 (arms, copies, order, third run) | sections 2 and 4 |
| design-lock section 4 (measurements) | section 6 for size; section 9, items 2 and 3, for cost and CPU. Item 4, policy delay, has a resolution of 1 minute |
| design-lock section 5 (queries, samples, period) | section 5 |
| design-lock section 6 (ratios, ranges) | section 6. Not included: the steady-state storage model, Formula 1 of the article, and the group count G, the number of different combinations of meter, metadata block and hour, which the harness counts before a run |
| design-lock section 7 (datasets, thresholds, "C4 fallback"), addendum 1 | sections 7 and 8 |
| design-lock section 8 (codec) | section 6 |
| design-lock section 9 (calibration checks C0 to C5) | C2: section 2. C3: section 6. C4: section 9, item 2. Not included: C0 (field types), C1 (R2 as one transform), C5 (trial of the queries) |
| design-lock section 11 | not included: the list of values the parameter-lock must record |
| parameter-lock sections 5 and 6 (size attempts, ranges) | section 6 |
| parameter-lock section 8 (R2 time, second dataset) | section 8; section 9, item 2 |
| parameter-lock section 12 | not included: policies and step times in calibration; the files are in the calibration data |
| "Gate 2", "verify.sh" | not included: the feasibility test named in section 1 and its script. The pause of 15 s before a size reading was taken from it |
