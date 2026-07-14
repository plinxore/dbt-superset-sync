# Changelog

All notable changes to this project will be documented in this file.

## [0.1.0] — 2026-07-14

### Added
- Initial release
- `push` command: sync dbt column descriptions and metrics to Superset datasets
- `pull` command: generate dbt `sources.yml` exposures from Superset dashboards
- `init` command: create a `.env` configuration file interactively
- dbt 1.6+ MetricFlow support (`semantic_models` + `metrics`)
- Legacy dbt metrics support (< 1.6)
- `--no-overwrite` flag to preserve existing Superset descriptions
- `--tags` filter to restrict sync to specific dbt models
- `--model` filter to target a single dataset
- Column ordering from dbt manifest
