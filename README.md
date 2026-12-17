<p align="center">
  <img src="docs/assets/logo.svg" alt="Kite" width="300">
</p>

<p align="center">
  <strong>Enterprise context, signal and world-model engine</strong>
</p>

<p align="center">
  <a href="LICENSE"><img alt="Licence: PolyForm Noncommercial 1.0.0" src="https://img.shields.io/badge/licence-PolyForm%20Noncommercial%201.0.0-0f766e"></a>
  <img alt="Source available" src="https://img.shields.io/badge/source-available-14213d">
  <img alt="Python 3.14" src="https://img.shields.io/badge/python-3.14-3776ab?logo=python&amp;logoColor=white">
  <img alt="Rust kernels" src="https://img.shields.io/badge/kernels-Rust-b7410e?logo=rust&amp;logoColor=white">
  <img alt="TypeScript web app" src="https://img.shields.io/badge/web-TypeScript%20%2B%20React-3178c6?logo=typescript&amp;logoColor=white">
  <img alt="MCP and A2A" src="https://img.shields.io/badge/agents-MCP%20%7C%20A2A-d97706">
  <img alt="Status: first public version" src="https://img.shields.io/badge/status-early-f59e0b">
</p>

Kite is an engine for enterprise context, signals and a world model. It connects to the systems a company already has, works out what their tables mean, matches the same person or thing across systems, keeps the facts in a bi-temporal graph, watches for signals, and answers questions with cited, permission-cut context, for people and for AI agents alike.

Kite is **source available**: free for non-commercial use under the [PolyForm Noncommercial License 1.0.0](LICENSE). A company using it commercially needs a paid licence; see [COMMERCIAL.md](COMMERCIAL.md).

## Architecture in a few lines

<p align="center"><img src="docs/assets/architecture.svg" alt="Kite architecture: sources feed layers L0 to L9 on a kernel, wrapped by L10 governance, served as REST, MCP, A2A, a web app and exports" width="100%"></p>

- **Hexagonal.** `packages/kernel` holds only contracts: the IR envelope, ids, provenance, bi-temporal types, ports, config, telemetry and registries. Every layer is its own package with its own ports; adapters (LLMs, databases, buses, object stores, identity providers) sit behind ports and can each be switched off.
- **Glass box.** Everything induced or authored (ontology, metrics, policies, signals, use cases) is a declarative, Git-versioned IR resource with provenance.
- **One capability, every surface.** A use case is declared once with `@capability`; REST/OpenAPI, MCP tools, A2A skills, policy checks, telemetry and the generated docs come from that declaration.
- **Neuro-symbolic.** Models propose at induction and routing time; answers come from compiled SQL, SHACL, Cedar policy and graph kernels. Models never do the arithmetic.
- **Layers:** federated fabric and connectors, entity resolution, folksonomy and taxonomy, ontology, metric compiler, bi-temporal graph, signal plane, decision traces, process intelligence (OCEL 2.0), kinetic actions, governance (Cedar, audit ledger), and an MCP/A2A/REST mesh. Hot paths are Rust kernels (`kernels/`, PyO3).
- **Stack:** Python 3.14 with uv, Pydantic v2, FastAPI, DuckDB, Arrow and Iceberg, PostgreSQL for state, Rust for kernels, React and TypeScript for `apps/web`. Prompts live in `prompts/`, all settings in `config/kite.toml`.

## Quick start

Needs [uv](https://docs.astral.sh/uv/) and a Rust toolchain (for the kernels); the web app needs Node 26.15.0 and pnpm.

```sh
uv sync --all-packages --all-groups --all-extras --inexact
uv run kite check          # load every plugin, validate config and wiring
uv run kite demo           # seed the small demo enterprise
uv run kite serve          # REST/OpenAPI, MCP and A2A; API reference at /v1/docs
uv run kite docs           # architecture, security, capability and config docs from the code
uv run python tools/gate.py --fast   # licences, fingerprints, lint, types, imports, config
```

Web app: `cd apps/web && pnpm install --frozen-lockfile && pnpm dev`. To serve it from the same address as the API, build it and set `[mesh] web_dir`.

`packages/worlds` generates a fictional health group (50+ sources, thousands of tables, seasons, defects and access rules) to test at size: `uv run kite worlds --help`. Everything in it is invented.

## What works

- Connectors and federated reads, discovery, profiling and guided onboarding that proposes bindings and answers a first question.
- Entity resolution with a reviewable identity ledger; a bi-temporal graph with subgraph retrieval; context assembly with citations, cut to what the caller may see, watched for changes.
- Ontology, taxonomy and code value sets as IR; exports to OWL, SHACL and SKOS.
- A metric compiler with closed filters, protected totals and person guards; Cedar policies with a signed baseline, purposes of use, break-glass and an append-only audit ledger.
- Signals, process views, approvals with separation of duties, and actions carried out after approval.
- One server for REST, MCP and A2A with sign-in (OIDC, Entra ID, SAML, SCIM), rate limits and readiness probes; a web app with role start pages, explorer, onboarding, approvals and in-app docs; a Helm chart and OpenTofu for cloud installs.

## What is not finished

This is a first public version of a large design; much is built and tested only in parts.

- The last round of work was stopped while building, so some newest parts (identity authority and stewardship, document and query-log feeds, parts of privacy, graph and signals) are **not yet reviewed**, and the quality gate does not pass cleanly yet.
- Not yet built: mining slang and terms from chat and query logs, detecting conflicting definitions across teams, certification of definitions and metrics, passive capture of decisions, a visual flow designer, and running many businesses as tenants of one installation.
- Sign-in is not yet proven against real identity providers, and connectors are not yet proven against real vendor products. Figures measured so far come from one Mac and are not promises for a cloud installation.
- Tutorials are not made yet.

## Licence

[PolyForm Noncommercial 1.0.0](LICENSE), Copyright 2026 Yash Sharma. Free for non-commercial use; commercial use needs a licence ([COMMERCIAL.md](COMMERCIAL.md)). Vendored third-party parts keep their own licences and notices (for example `packages/mesh/src/kite_mesh/static/swagger-ui`).
