# compactorV2 — TODO

Status as of 2026-08-11. Companion to `README.md` (which describes what exists
and what was measured); this file is only about **what is left**.

Everything below is written so it can be picked up cold, by someone who was not
here. Each item says what the gap actually is, why it matters, and what
"done" would look like.

---

## Legend

| Tag | Meaning |
|---|---|
| **BLOCKED** | Needs an input that does not exist yet in this environment |
| **SCOPE** | Deliberately not built; listed so it is not mistaken for an oversight |
| **RISK** | A known weakness in something that *is* built |
| **NEXT** | Ready to start, no blockers |

---

## 1. BLOCKED — verify the append-only path on real data

**Gap.** `events` is the only append-only table, and it is the one case where a
primary-key dedup would be actively *wrong* (identical event rows are real data,
not duplicates). The code handles this — `default_primary_keys("events")` returns
empty, so `merge_select_sql` skips both the dedup and the delete anti-join, and
there is a unit test (`append_only_table_never_dedups`) — but it has never run
against real rows.

**Why it's blocked.** The catalog's `events` table reports
`current-snapshot-id: -1`: zero snapshots, because the 2h15m Flink CDC replay
was never run in this environment. There is nothing to sync.

**Unblock.** Run the PoC's replay so `events` gets data:

```bash
cd poc
python3 scripts/run.py --speed 5          # ~27 min at 5x, or use the rehearsal dataset
```

Then re-run the acceptance loop; `REQ-AGREE`'s events skip should turn into a
pass:

```bash
cd compactorV2 && python3 tests/acceptance.py
```

**Done when.** `events` row counts from all four modes equal the catalog's
`total-records`, and a partition with two identical rows still reports two.

---

## 2. BLOCKED — exercise real merge-on-read delete pressure

**Gap.** This is the most important item in this file. Compaction exists
*because* equality deletes make queries slow, and no table in this catalog has
any: every snapshot reports `total-delete-files: 0`. So the delete-application
path — `deletes.parquet`, the generation-gated anti-join, and MAJOR's retirement
of deletes — is verified only against synthetic fixtures with hand-computed
ground truth, never against real accumulated delete pressure.

Two specific behaviors are therefore unproven at scale:

- The `__gen = 0` gate (a key deleted then re-inserted must survive). Correct on
  fixtures; never seen a real Iceberg equality-delete file.
- The claim that compaction *restores* query speed. The measured 3.4x win is
  against un-compacted **data** files, not against a table carrying millions of
  delete rows, which is the case the whole project is justified by.

**Why it's blocked.** Delete files are produced by the CDC replay's upserts.
No replay, no deletes.

**Unblock.** Same as item 1 — run the replay, which generates equality deletes
on `users`/`installations`, then let it accumulate before compacting.

**Done when.** A tenant with a non-zero `total-delete-files` is synced, and
mode 1 vs mode 4 are measured on it. Expect the gap to be far larger than 3.4x;
if it is not, that is a finding worth writing down.

---

## 3. NEXT — validate capacity beyond 8 concurrent servers

**Gap.** `tests/multitenant_capacity.py` shows the per-server memory estimate is
never optimistic (measured/predicted = 0.23x / 0.98x / 0.87x), but only up to
**8** concurrent query servers. SPEC §1 says "100s of clients". Going from 8 to
100 is an extrapolation, and the things that break at 100 (file descriptors, port
exhaustion, page-cache thrash, scheduler contention) do not show up at 8.

**Do.** Run with more tenants and smaller per-tenant data so it fits:

```bash
python3 tests/multitenant_capacity.py --tenants 32 --rows 1000000
python3 tests/multitenant_capacity.py --tenants 64 --rows 500000
```

**Done when.** The ratio is known at 32 and 64, and the README's capacity section
states the highest count actually tested. If the ratio ever exceeds 1.0, the
README's "safe to multiply" claim must be corrected with the observed factor —
that is the whole reason this is measured rather than assumed.

---

## 4. RISK — one-shot mode 1 has no cold-page-cache measurement

**Gap.** Mode 1's headline numbers (105ms prepare, 22ms `count(*)`) were measured
on a machine where the parquet files were already in the OS page cache from the
sync that had just written them. A genuinely cold ephemeral pod — the deployment
model this mode exists for (SPEC §2 Model A) — reads from disk.

**Do.** Drop the page cache between runs and re-measure:

```bash
# macOS
sudo purge
# Linux
sync && echo 3 | sudo tee /proc/sys/vm/drop_caches
```

**Done when.** The README's mode-1 latency table distinguishes warm-cache from
cold-cache, or states that it is warm-cache only. Right now it implies the
former without saying so.

---

## 5. SCOPE — MAJOR does not commit back to Iceberg

**Not a bug.** compactorV2 reorganizes a *local copy* and is read-only against
the catalog by construction (the commit method is deleted;
`tests/readonly_catalog.rs` fails the build if a write path reappears).

**If it is ever wanted**, it is not a small change: committing compaction results
to a live table needs the optimistic-concurrency discipline in the PoC's
`CompactTable.java` (`validateFromSnapshot`, `dataSequenceNumber` scoping,
conflict handling against a running Flink writer). Do not add it by re-porting
the monolith's `commit_rewrite_delete_files`, which had none of that.

---

## 6. SCOPE — no authentication on either API

Both the admin API (`:8890`) and the query surface (`:8888` / `:8815`) are
unauthenticated. Fine on a laptop, not for the multi-tenant deployment SPEC §4
describes, where the query surface is per-tenant and the admin API can trigger
work for any tenant.

SPEC §9 lists this as an open question (API keys, mTLS, cloud IAM) along with:
where compactor state lives, SLA monitoring, and the cost model. None are
answered.

---

## 7. SCOPE — QoS fields recorded but not acted on

`query_schedule`, `peak_hours` and `common_filters` are parsed, persisted and
served over the API, but nothing reads them. They are SPEC §7's inputs for
predictive pre-warming and pre-sorting (phase 4). Stated in the README as
recorded-only so nobody assumes pre-warming exists.

---

## 8. RISK — primary keys are hardcoded per table name

`users`→`user_id`, `installations`→`iid`, `events`→none, everything else→`id`.

A wrong key here is silent and severe: it drives both the dedup and the delete
anti-join, so a mis-guess produces a plausible wrong row count. It cannot come
from Iceberg, because the local parquet copies carry no such metadata and the
local one-shot modes are forbidden from calling Polaris (that is the point of
those modes).

**Do, when a second tenant shape appears.** Add an optional `primary_keys` map to
the QoS file, defaulting to the current table. The QoS file is already read by
the query server and already lives with the tenant's data, so no new plumbing.

---

## 9. RISK — residual transient errors under extreme compaction contention

`tests/concurrent_safety.py` passes with **zero wrong counts**, but at ~65,000x
the shipped compaction cadence it still shows ~0.1-0.5% *transient* query errors
(a view referencing a file a MAJOR just retired). Two retry layers absorb most of
them; a few exhaust 3 attempts in 150ms.

This is liveness, not correctness, and at a realistic cadence it measured 0.22%.
It is bounded and documented, not silent.

**Optionally.** Raise `QUERY_ATTEMPTS` / `PREPARE_ATTEMPTS` or the retry delay
in `src/queryserver/{exec,modes}.rs`. Weigh against making a genuinely broken
tenant wait longer before failing — the current 150ms cap is deliberate.

---

## 10. NEXT — Windows symlink atomicity

`replace_current_symlink` uses `rename(2)` on Unix, which is atomic. The Windows
branch still does remove-then-create, which has the exact race that caused silent
row loss on Unix (a reader globbing during the window sees fewer partitions).

Documented in the code as accepted, since this targets Linux containers and macOS
dev boxes. If Windows ever matters, it needs `MoveFileEx` with
`MOVEFILE_REPLACE_EXISTING` or an equivalent.

---

## Regression suite (run these before trusting any change)

```bash
cargo test                     # 41 unit + 3 read-only guards
cargo clippy --all-targets     # must stay clean

# needs the catalog: cd ../poc && python3 scripts/bring_up_catalog.py
python3 tests/acceptance.py                 # 28 REQ checks vs catalog ground truth
python3 tests/concurrent_safety.py --seconds 60
python3 tests/multitenant_capacity.py --tenants 4 --rows 8000000
```

`tests/acceptance.py` is the one to run if you only run one: it maps every
requirement to a verdict and reports SKIP-with-reason rather than passing
quietly. Last full run: **28 passed, 0 failed, 2 skipped** (the 2 skips are
items 1 and 2 above).
