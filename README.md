# Calibration artifact review cutover

A lab release broker stores immutable calibration samples in SQLite WAL. Admission freezes the generation and the set of independent reviewers required to release that artifact. The range reader tests physical limits and the sequence reader tests strictly increasing points. Each worker reads the artifact before sending its verdict. A failed review rejects a release; successful release requires every frozen reviewer. Exact admission and verdict retries are idempotent, while differing retries are rejected. The broker can change the policy online while old artifacts keep their original requirements.

The broker and workers assume a trusted internal network; verdicts are trusted worker observations. The demo drives reviews explicitly. There is no background polling or automatic reviewer repair. The store uses temporary databases in the demo.

Use Python 3.11 with standard-library SQLite. The synthetic demo processes 26 calibrations successfully across a concurrent change and rejects a separate descending calibration. Compose runs a broker, two independent reviewers and a client on an internal network using an existing cached image. `CALIBRATION_IMAGE` can select another compatible cached image.

```sh
python3 -B -m unittest -v
python3 -B demo.py
sh check.sh
```

## Durable operation receipts (`/ops`) and station installs (`/active`)

The broker additionally accepts durable, order-preserving instructions so a maintenance transaction holding the calibration SQLite write lock (up to several seconds) cannot make intake time out or hide the currently installed calibration.

- `POST /ops/<id>` accepts a JSON instruction; `id` and every identifier use `[A-Za-z0-9_-]{1,40}`. A syntactically valid new instruction is persisted before the response and returns `202`. Replaying the same `id` with the same instruction (JSON object key order ignored) returns `202` and keeps the original receipt; the same `id` with different content returns `409`; a malformed request returns `400`. Error responses never overwrite an existing receipt.
- `GET /ops/<id>` returns `{"state":"pending"}` (also while a worker is claiming/running it) or `{"state":"done","status":<http-status>,"result":<object>}`; unknown ids return `404`.
- Instruction kinds reuse the original request fields:
  - `{"kind":"policy","generation":0,"required":["range","sequence"]}` — terminal status/result of `POST /policy`;
  - `{"kind":"admit","artifact":"base","samples":[...]}` — terminal status/result of `POST /artifact/<artifact>`;
  - `{"kind":"review","artifact":"candidate","reviewer":"sequence","generation":1,"accepted":true}` — terminal status/result of `POST /review/<artifact>`;
  - `{"kind":"activate","station":"bench","artifact":"candidate","expected":"base"}` with `expected: null` when the station has no install.
- Instructions take effect in intake (`seq`) order; requests confirmed after the previous one was accepted queue behind it, while genuinely concurrent requests may order arbitrarily. A background dispatcher in every broker claims the oldest receipt atomically with a heartbeat lease and PID-liveness failover, so two brokers sharing one calibration path process the same backlog exactly once. Lock-contention errors requeue the receipt; after the lock is released or a broker is reopened the backlog drains. Policy effects are reconciled across the commit/ack crash window; admit/review are idempotent; the activate station switch and its terminal receipt commit in one transaction.
- `activate` succeeds only when the artifact is `released` under its frozen admission rules, the station's current artifact equals `expected` (`null` matches an uninstalled station), and the candidate generation is not below the installed generation. A missing artifact is a terminal `404`; any other failure is a terminal `409` and leaves the station's current calibration untouched. Success is `200` with the install snapshot `{"artifact","generation","samples"}`.
- `GET /active/<station>` returns that snapshot (and `404` for a station that was never enabled). A released artifact can be installed on any number of stations.

Receipts and station rows live in a sidecar database next to the calibration file (`<sqlite-path>.ops`, WAL, `synchronous=FULL`). This keeps intake and station reads independent of the calibration database's maintenance write lock; the original `rules`/`artifacts`/`reviews` schema and all original endpoints are unchanged, so databases created by the earlier version open directly. `test_ops.py` covers the contract and recovery semantics; `/workspace/qa/acceptance.py` (outside this directory) drives two real broker processes plus an external lock holder through the full cutover scenario and timing budgets.

