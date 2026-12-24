# Recorded data

These are the raw files of the runs of 2 September 2026. They are kept byte for byte, except for two text replacements
described in [Cleaning](#cleaning). The data is synthetic: the generator in this repository produced it.

Licence: [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). Please cite the article (see the main README).

## Folders

| Folder | Files | What it holds |
|---|---|---|
| `main/` | 476 | the runs behind the article: Table 1, Fig. 2 and the numbers in the text |
| `calibration/` | 489 | the generation of both datasets and earlier runs, mostly on the main dataset; they gave the predicted ratios and so the ranges of Table 1 |

`SHA256SUMS` covers both folders. To check it in Git Bash or on Linux:

```bash
cd data
sha256sum --check --quiet SHA256SUMS
```

## File names

A name is `<run>.<artefact>`. For example, `l-rep2.storage-summary.txt` is the size of the summary index in the second
repetition of the staged reduction.

### Runs

| Letter | What the run does | In the article |
|---|---|---|
| K | nothing is reduced | the never-reduced full-detail reference |
| L | staged reduction: summary, aggregate, deletion with a tombstone | the evaluated method |
| D | the index is deleted at the first age threshold | the delete-at-age baseline |
| O | only the first step, the summary | not reported |

| Prefix in `main/` | Dataset | Start, UTC | End, UTC |
|---|---|---|---|
| `rehearsal-l-rep1` | main | 17:02:46 | 17:35:15 |
| `k-rep1` | main | 17:35:19 | 17:36:21 |
| `l-rep1` | main | 17:36:25 | 18:08:13 |
| `d-rep1` | main | 18:08:17 | 18:19:50 |
| `o-rep1` | main | 18:19:54 | 18:33:30 |
| `l-rep2` | main | 18:33:34 | 19:05:25 |
| `large-l-rep1` | large (cost only) | 19:05:43 | 19:38:08 |
| `l-rep3` | main | 19:38:29 | 20:10:49 |

The rehearsal was a full trial of the scripts. It is not part of the results. `main-run-queue-transcript.log` is the console output of all
runs in this folder. Times in square brackets there are local, UTC+3.

| Prefix in `calibration/` | Start, UTC | What it is |
|---|---|---|
| `l-rep1-attempt1-failed` | 12:12:03 | stopped with an error: after the last deletion the harness did not expect the HTTP 400 answer of OpenSearch |
| `l-rep1-attempt2-storage-spread` | 13:31:25 | finished, but the two size readings of the aggregate differed (1,836,167 B and 1,021,048 B) |
| `d-rep1`, `o-rep1`, `k-rep1` | 14:03:28, 14:14:46, 14:28:06 | arms D, O and K |
| `l-rep1-attempt3-storage-spread` | 14:30:22 | finished, but the aggregate readings differed again (1,832,655 B and 1,020,939 B) |
| `large-l-rep1` | 15:03:05 | staged reduction of the large dataset |
| `l-rep1` | 15:35:44 | the accepted calibration run: both readings of every index are equal |

The unsuccessful attempts are included because they show why the size measurement was changed before the main runs.
The difference came from a forced merge that started too early: OpenSearch still kept a second copy of the documents that had just been
updated. The final harness waits until these copies are released and checks the size against the one remaining segment.

Files with other prefixes in `calibration/`:

| Files | What they are |
|---|---|
| `dataset-gen-20260902T1203Z.log` | generation of the main dataset |
| `dataset-gen-large-20260902T1303Z.log` | generation of the large dataset |
| `c0-*` | shape, mappings, settings, index list and two sample documents (an alert and a metadata block) of the main dataset |
| `c4-large-dataset-shape.json` | shape of the large dataset |
| `storeprobe-20260902T1457Z.log` | a check of when OpenSearch releases old segments |
| `*.transcript.log` | console output of the runs; times in square brackets are local, UTC+3 |

### Artefacts of a run

| Artefact | Content |
|---|---|
| `manifest.json` | parameters, sample identifiers, start and end times, status. `readingValueMappedType` is the type of a reading in the full-detail index (`double`). It is not the type of the comparison, which was `float` (32 bits). Some texts point to a comment block in the policy files or to `verify.sh`: neither exists here |
| `storage-<state>.txt` | two readings of the index after a forced merge: name, documents, bytes |
| `q123-alert<i>-<state>.json` | answer to queries 1 to 3 for sampled alert *i* |
| `q2-subgraph<i>-<state>.json` | the shared metadata block behind the alert (query 2) |
| `q4-meter<i>-<state>.json` | query 4 for sampled meter *i* |
| `q5-subgraph<i>-<state>.json` | query 5 for sampled metadata block *i* |
| `q6-<state>.json`, `q6-post-delete.json` | query 6, and the state after the deletion of arm D |
| `rung-<step>-verdict.txt` | result of the checks after a step: `r1` summary, `r2` aggregate, `r3` deletion |
| `transform-explain-<step>-<id>.json` | counters of the OpenSearch transform: documents, index time, search time |
| `policy-*.json` | the index policy as sent to OpenSearch |
| `ism-explain-*.json`, `ism-history-*.json` | state and history of the policy |
| `tombstone-doc.json` | the audit tombstone |
| `cpu-samples-<step>.csv` | CPU and memory of the OpenSearch container |
| `source-*.json`, `target-mapping-*.json` | mappings and settings of the indices |
| `cluster-*`, `transform-jobs-*` | state of the cluster |

`<state>` is `detailed`, `summary` or `aggregate`. For the tombstone it is `tombstone` in answers and `tombstones` in sizes.
`storage-subgraphs.txt` is the size of the index with the shared metadata blocks, which is not reduced. In run K the names end with `-armk`.

`design-lock` and `parameter-lock` in the files are the two documents of the pre-registration. An excerpt is in
[`docs/preregistration.md`](../docs/preregistration.md).

## Commit hashes

The harness wrote commit hashes into each `manifest.json` and into some logs. They point to two private repositories, so
you cannot open them. They are kept because they are part of the record.

| Field | Hash | Where | What it is |
|---|---|---|---|
| `preregCommit` | `511d340` | calibration and rehearsal | private repository of the thesis, 2026-09-02 07:16 UTC: experiment plan with its first addendum |
| `preregCommit` | `76e2ff9` | main runs | private repository of the thesis, 2026-09-02 17:00:57 UTC: parameters and ranges fixed |
| `repoCommit` | `380d20e` | log of the main dataset | private repository of the study code: code that generated the main dataset |
| `repoCommit` | `e75df45` | log of the large dataset, `l-rep1-attempt1-failed` | study code: two full cycles of the size measurement |
| `repoCommit` | `5928c7b` | `l-rep1-attempt2-storage-spread` | study code: HTTP 400 after a deletion is handled |
| `repoCommit` | `b52e3e9` | calibration `d-rep1`, `o-rep1`, `k-rep1` | study code: first attempt to correct the size reading, by releasing old segments |
| `repoCommit` | `271aa85` | `l-rep1-attempt3-storage-spread` | study code: clean-up after arm O |
| `repoCommit` | `78d5010` | calibration `l-rep1`, `large-l-rep1` | study code: final harness |
| `repoCommit` | `6290ec8` | rehearsal and main runs | study code: `78d5010` with a change to its README only |

The code in this repository was taken from `6290ec8`. The dataset job and the generator were the same in `380d20e`, `e75df45` and `6290ec8`.

## Cleaning

| What was replaced | With | Files |
|---|---|---|
| the local folder of the author's laptop in front of `results\...` | nothing, so a relative path is left | 9 logs |
| an internal name of the study in the `description` of the policies | `staged-provenance-reduction` | 34 policies |

The other 922 files are identical to the originals. In the 43 changed files only these strings differ. No measured value was
changed. The original analysis script and its two output files are not included, because
`analysis/check_article_numbers.py` replaces them. The scripts that started the runs are in `experiments/run/` in a cleaned form.

The policy descriptions keep the wording of the study. "Collapse" and "supernode collapse" mean that many records become one: the readings of an alert, or
the summaries of one meter, metadata block and hour. "Graph-database baseline" is the arm D.

Container and cluster names in the data start with `pav2-`. In this repository the prefix is `staged-`.
Addresses such as `172.19.0.4` belong to the internal network of Docker.
