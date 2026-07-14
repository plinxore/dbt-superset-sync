# Contributing

Contributions are welcome! Here's how to get started.

## Development setup

```bash
git clone https://github.com/plinxore/dbt-superset-sync.git
cd dbt-superset-sync
pip install -e ".[dev]"
```

## Running tests

```bash
pytest
```

## Submitting changes

1. Fork the repository
2. Create a branch: `git checkout -b my-feature`
3. Make your changes and add tests
4. Run `pytest` and make sure everything passes
5. Open a pull request

## Reporting issues

Please open an issue on [GitHub](https://github.com/plinxore/dbt-superset-sync/issues) with:
- Your dbt version (`dbt --version`)
- Your Superset version
- The command you ran and the full error output
