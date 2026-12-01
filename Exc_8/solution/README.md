# Exercise 8: The crash report, live

## 1. Our decision: Architecture A — Wait

We chose **architecture A**: one stream with a watermark of **30 s** and output mode **`append`**.

**Why:** records arrive at most 30 s late. With a watermark of 30 s, every late record still arrives
while its interval is open, so no record is dropped and every alert is final and correct. The
operations team can read `crash_alerts` directly and gets a correct report. One stream is also the
simplest architecture: no second (batch) job and no updates to merge.

**What it costs:**
- **The on-call engineer waits.** An interval is only written once the watermark has passed its end,
  so about 30 s plus 1 to 2 micro-batches after the interval ends. That is more than the 20 s the
  on-call engineer needs (p95 `<p95> s`), so the on-call engineer is **not served**.
- **What every reader of `crash_alerts` must do:** there are no updates (each row is written once),
  but a reader must still ignore **repeats**: after a crash, a micro-batch can be written again
  (see section 3). Readers must therefore keep one message per key (*interval + user*).
- **Alerts vs report:** they cannot disagree, because there is only one stream and every alert is
  final. The pager and the operations team see the same counts.

## 2. Our query in Spark

### Micro-batches and alert delay (`ui-delay.png`)

![Batch duration and watermark gap](ui-delay.png)

The micro-batch duration lies between 1.2 s and 3.5 s, with an average of about 2 s. There is one
outlier of almost 0 ms: a micro-batch with (almost) no new data. Most of the time goes into the
actual work of the batch (`addBatch`: counting, updating the state and writing to Kafka).

The Global Watermark Gap lies between 31 s and 33 s and is very stable. It consists of two parts:
- 30 s: the watermark delay we set ourselves.
- 1 to 3 s extra: records first have to arrive in Kafka and be read by the next micro-batch, and
  Spark only applies a new watermark in the micro-batch after the one that computed it.

We use output mode `append`: an interval is only written once the watermark has passed the end of that
interval. This takes 30 s (the watermark) plus 1 to 2 micro-batches, so the alerts arrive about 32 to
35 s after the interval ends. This matches our measured p50 of `<p50> s` and p95 of `<p95> s`. All
alerts of one interval are written together, in the same micro-batch.

### What the query keeps and loses (`ui-state.png`)

![State rows and late rows dropped](ui-state.png)

**What the query keeps:** about 2,000–2,700 state rows (*Total State Rows*). That is one count per
(interval, user), including users with fewer than 3 crashes, because they can still reach 3. With a
30 s watermark, about 4 ten-second intervals are open at any time (≈ 600 users each). When the
watermark passes an interval's end, Spark removes the whole interval at once: the spikes of ≈ 600
*Removed State Rows* every 10 s. This keeps the state bounded at ≈ 0.6–1 MB.

**What the query loses:** nothing. *Late Rows Dropped By Watermark* is 0 for the whole run. Records
arrive at most 30 s late and the watermark waits 30 s, so every late record still lands in an open
interval and is counted. In the example (5 s watermark), late rows were dropped, which caused the
missing and wrong rows in the operations report (89.0 % correct). The cost of waiting is more state
in memory and alerts that only arrive about 30 s after the interval ends.

### The restart and the checkpoint (`ui-runs.png`)

![The two runs of crash_alerts](ui-runs.png)

Both runs have the same ID, but a different Run ID. The ID is the identity of the query: Spark writes
it into the checkpoint (the file `metadata`) the very first time the query starts. When the query is
restarted from the same checkpoint, Spark reads this ID back and gives it to the new run, so for Spark
it is the same query continuing. The Run ID is the identity of one execution: every time `.start()` is
called, Spark creates a new Run ID, even when it restarts from the same checkpoint.

In the Spark UI (Jobs tab), the job with `batch = 12` appears twice: once with the Run ID of the first
run and once with the Run ID of the second run. The first run's last completed batch was 11 (Latest
Batch in the query list); batch 12 had already written its alerts to Kafka, but the run crashed before
the batch was committed in the checkpoint. The second run therefore did not start at batch 0, but
re-ran batch 12 from the stored offsets and continued from there.

**What the restart reused from the checkpoint:**
- the query ID (`metadata`);
- the Kafka offsets of every batch (`offsets/`) and which batches were finished (`commits/`);
- the watermark (stored with the offsets);
- the state: the open counts per interval and user (`state/`). *Total State Rows* starts at ≈ 2,000
  in the second run, not at 0.

**Like which architecture of Exercise 7?** The checkpoint behaves like the architecture with a
separate **state file**: the job first writes its output and only afterwards notes where it stopped.
A crash in between means the last range is processed and written again: **at-least-once**, not
exactly-once. The output (Kafka) and the checkpoint are not updated in one transaction.

## 3. The pager

In our run, the pager ignored **`<repeats>` repeats** and **0 updates**.

- **Repeats:** the simulated crash happened after batch 12 had written its alerts to Kafka, but before
  Spark noted the batch as done in the checkpoint. After the restart, Spark ran batch 12 again from the
  same offsets and wrote the same alerts a second time (same key, same count).
- **Updates:** 0, because in `append` mode every row is written only once, when its interval is
  complete. A count never changes after it has been written.

**Without its `if`:** the pager would send a page for every message, so the on-call engineer would get
**`<repeats>` duplicate pages** for problems they were already paged for (`<messages>` pages instead of
`<pages>`).

## 4. Output of `check_all`

```text
    3 s  query started; writing 2,000 live records/s into `logs`
         watch it in the Spark UI (http://localhost:4040 -> Structured Streaming) and the topic crash_alerts in Kafka UI
   48 s  the query stopped right after writing alerts (simulated crash)
   50 s  query restarted from its checkpoint
  133 s  260,000 records written (13,015 late); waiting until the query has processed them

THE CHECK: 260,000 log records in 130 s, 13,015 of them late (by up to 30 s);
           your query was stopped once and restarted from its checkpoint.
THE TRUTH: 654 problems (a user with more than 2 severe crashes in one 10-second interval) in 8 intervals,
           counted over every record written, late ones included.

ON-CALL ENGINEER: a page at most 20 s after the interval ends, for 95 % of the problems
  delay of the page after the interval ends             p50 34.4 s · p95 35.7 s       NOT MET
  problems paged                                        654 of 654 (100.0 %)
  messages in crash_alerts → pages                      734 → 654
    ignored: repeats (written again after the restart)  80
    ignored: updates (a new count, same problem)        0

OPERATIONS TEAM: a correct report, at least 99 % of the rows right, late records included
  rows correct (right problem, right count)             654 of 654 (100.0 %)          MET
    missing: a problem not in the report                0
    wrong count                                         0
    extra: in the report, but not a problem             0
  read from                                             ops_view(messages)

RESULT: on-call engineer NOT served (p95 35.7 s, needs ≤ 20 s) · operations team served (100.0 % correct, needs ≥ 99 %)
```