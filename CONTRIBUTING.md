# Contributing to Kite

Kite is written and owned by **Yash Sharma**. It is source available under the [PolyForm Noncommercial License 1.0.0](LICENSE): free for non-commercial use, never free for commercial or company use ([COMMERCIAL.md](COMMERCIAL.md)).

## Before you contribute

- Issues and ideas are welcome. Open an issue before a pull request larger than a small fix, so we can agree on the approach.
- By sending a contribution you agree that Yash Sharma may use, change, relicense and sell it as part of Kite, including under a commercial licence, and you confirm that you have the right to give it.
- Never add code, data or text you may not share, and never real personal data: the test world in `packages/worlds` is invented on purpose.

## How the code is built

- Hexagonal: `packages/kernel` holds only contracts. Each layer package owns its domain and ports; adapters stay behind ports and can be switched off in `config/kite.toml`.
- A use case is declared once with `@capability`; surfaces, policy, telemetry and docs come from it. Prompts live in `prompts/`, settings in `config/kite.toml`, never in code.
- Dependencies must carry a permissive licence (MIT, Apache-2.0, BSD, ISC, PostgreSQL and similar); no GPL, AGPL, LGPL, SSPL, BSL or source-available dependencies.
- Few sharp tests over contracts and critical paths, folded into the package's existing suite.

## Checks

```sh
uv sync --all-packages --all-groups --all-extras --inexact
uv run python tools/gate.py          # licences, fingerprints, lint, types, imports, config, tests
uv run python tools/notice.py        # the author's notice in every new source file
```

Every source file carries the author's notice; run `tools/notice.py` after adding files. Pull requests go to `main` through review; `main` is protected.
