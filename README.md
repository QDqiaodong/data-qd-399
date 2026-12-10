# Calibration artifact review cutover

A lab release broker stores immutable calibration samples in SQLite WAL. Admission freezes the generation and the set of independent reviewers required to release that artifact. The range reader tests physical limits and the sequence reader tests strictly increasing points. Each worker reads the artifact before sending its verdict. A failed review rejects a release; successful release requires every frozen reviewer. Exact admission and verdict retries are idempotent, while differing retries are rejected. The broker can change the policy online while old artifacts keep their original requirements.

The broker and workers assume a trusted internal network; verdicts are trusted worker observations. The demo drives reviews explicitly. There is no background polling or automatic reviewer repair. The store uses temporary databases in the demo.

Use Python 3.11 with standard-library SQLite. The synthetic demo processes 26 calibrations successfully across a concurrent change and rejects a separate descending calibration. Compose runs a broker, two independent reviewers and a client on an internal network using an existing cached image. `CALIBRATION_IMAGE` can select another compatible cached image.

```sh
python3 -B -m unittest -v
python3 -B demo.py
sh check.sh
```
