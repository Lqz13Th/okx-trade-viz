# OKX Trade Viz

A read only CLI that pulls a fresh OKX account snapshot and public candles for every report. It keeps account data and candle data in memory for the run, then writes only the requested chart report.

## Run

Python 3.12+ and `uv` are required.

```bash
uv sync
uv run okx-trade-viz --help
uv run okx-trade-viz --latest --env-file /path/to/existing/.env
```

The API key must have read permission only, with withdrawals and trading disabled. The credential file contains `OKX_API_KEY`, `OKX_API_SECRET`, `OKX_API_PASSPHRASE`, and `OKX_DEMO=0` or `1`. Credentials are read from the existing file and are never copied to the report directory.

Every report run fetches the account fills, bills, orders, conditional orders, instruments, current positions, and public candles from OKX. The run fails when a required API window is incomplete or the live position cannot be reconciled with the in memory reconstruction. No account archive, raw API response, SQLite file, or candle cache is read or written.

`--latest` renders the trade containing the most recent fill. Without it, `--days` selects trades with opening or closing fills in that live window. `--instrument` filters instruments. `--bars` selects exact candle intervals and `--structure` selects the eight structure views. `--output-dir` chooses the report directory. `--relay` is optional for public candle fetching.

The command writes PNG charts, `index.md`, and `manifest.json` for the requested report. A missing verified R value leaves the chart metric blank. Exit fills are classified by the recorded order intent when available. A moving stop is one logical loss exit even when OKX returns multiple fills. Separate TP order IDs remain separate TP layers.

## Verify locally

```bash
uv run python -m unittest discover -s tests
```

The CLI help works without credentials. Report generation always requires the configured read only OKX credentials and live API access.

## License

Apache-2.0. See [LICENSE](LICENSE).
