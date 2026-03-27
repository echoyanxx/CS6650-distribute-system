# Load Tests

This folder stores the assignment-specific scenario configs.

- `baseline.json` targets `500,000` messages.
- `stress.json` targets `1,000,000` messages.
- `endurance.json` documents the `30 minute` run at `80%` of the measured peak rate.

Use these configs together with:

- `monitoring/run_queue_backed_load_test.sh`
- `monitoring/collect_local_persistence_metrics.py`
- `monitoring/run_persistence_tuning_matrix.sh`

Generated artifacts, screenshots, and collected outputs should be written to `load-tests/results/`.
