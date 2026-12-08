# results/
Generated experiment output (git-ignored except this file). Layout: `<run-dir>/<scenario>/<policy>/rep<k>/…` plus `processed/`, `figures/`, `report.md` after `make analyze`.

Included snapshots (real measurements from a **1-core sandbox**, so only relative comparisons are meaningful):
* `core-eval-pre-restart-fix/` – 27 valid runs (clean / overload / dynamic-local × 3 policies × 3 reps) taken **before** the EWMA restart-on-stale fix. Superseded: re-run with `make experiment OUT=results/core-eval`.
* `recovery-ablation-before-restart-fix/` – 10 runs showing the recovery flaw that motivated the fix (default setting never recovered within 26 s).
 