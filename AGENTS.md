# Repository Guidelines

## Project Structure & Module Organization
The system orchestrates multi-market data sync through `main.py`, which drives `SyncLauncher` and the task definitions in `sync/`. Exchange- and instrument-specific workers live under `sync`, while persistence helpers reside in `db/` (ClickHouse + Redis clients, SQLAlchemy models). Indicator pipelines and reusable analytics live in `indicators/`. Runtime configuration lives in `config/` and `env.sh`, shared utilities (logging, throttling) sit in `utils/`, and integration checks go in `tests/`. Use `logs/` for runtime output; do not commit generated files.

## Build, Test, and Development Commands
- `python3 -m venv .venv && source .venv/bin/activate`: isolate dependencies before installing requirements.
- `pip install -r requirements.txt`: install core runtime packages (cryptofeed, SQLAlchemy, ClickHouse drivers).
- `python main.py`: start the full multi-process launcher with priority-aware scheduling.
- `python sync_manager.py start --all [--include-repair]`: manage tasks from the CLI without touching supervisor scripts.
- `python -m sync.spot_trades_sync`: run any single worker module in isolation while debugging.
- `pytest tests -s`: execute regression checks (prints DB traces as seen in `tests/test_db.py`).

## Coding Style & Naming Conventions
Follow PEP 8 with 4-space indents, explicit type hints, and dataclasses for structured configs (`SyncTask`). Modules, packages, functions, and filenames stay `snake_case`; classes use `CamelCase`; constants are `UPPER_SNAKE`. Prefer dependency injection over globals—pass sessions and clients explicitly. Reuse `utils.logger.setup_logger` so log formatting stays consistent, and include instrument/exchange tags in every message.

## Testing Guidelines
Keep fast unit tests alongside their modules, but put integration or DB-bound flows in `tests/`. Name files `test_<area>.py` and expose `test_*` functions so `pytest` auto-discovers them. Mock network layers when feasible; otherwise, point to disposable ClickHouse/Redis instances via env vars. New workers must ship with at least one regression test that proves they ingest, normalize, and persist data correctly; add CLI smoke tests when you touch `sync_manager.py`.

## Commit & Pull Request Guidelines
History favors concise, module-scoped summaries (e.g., `指标计算引擎`, `启动器修复`). Mirror that style: start with the subsystem, follow with the action, keep it imperative, and prefer Chinese when describing China-facing logic. Group related changes per commit and ensure PRs describe the motivation, key risks, required env flags, and how to reproduce tests. Link ClickHouse schema migrations or exchange tickets, attach screenshots/log snippets for monitoring changes, and request reviews from both data and infra owners before merging.

## Security & Configuration Tips
Never commit secrets—load them via `env.sh` or exported variables (`CLICKHOUSE_HOST`, `DERIBIT_API_KEY`, etc.). Validate `.env` updates against `config/` defaults and document new flags in SYNC_USAGE.md. When adding a connector, note required scopes and throttle settings, and rotate credentials in the shared vault once code lands.
