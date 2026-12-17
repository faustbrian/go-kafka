# Contributing

## Before Editing

1. Read [`AGENTS.md`](AGENTS.md) and the affected module's current docs.
2. Run the narrow baseline tests for the module.
3. Identify direct consumers of any changed public contract.
4. Preserve unrelated work and maintained fixtures.

## Changes

Keep commits focused and conventional. Update every affected changelog with
the behavior and migration impact. Public API changes require compatibility
evidence and documentation. Protocol or specification behavior requires an
executable contract and an explicit decision only when a material ambiguity
affects compatibility.

New direct dependencies and dependency updates must follow the
[dependency governance policy](AGENTS.md#dependencies-and-supply-chain). Package-local
update bots are forbidden; the root policy owns every module and action update.

Specification-backed changes must follow the
[design contract](AGENTS.md#design), update an affected stable decision when a
register owns the behavior, and complete the Specification Decisions section
of the pull request template. An unresolved material interpretation is
release-blocking; peer behavior cannot silently select policy.

Review the affected [root](docs/specification-decisions.md) or
[MSK IAM](adapters/mskiam/docs/specification-decisions.md) register before
changing behavior they own. OpenTelemetry behavior is owned by the canonical
[`adapters/otel`](adapters/otel) implementation and its executable tests.

When mutation testing is selected for a material risk, it must finish with zero
surviving viable mutants.

Do not add package-local workflows, permanent replacements, machine-specific
paths, bypass flags, broad mutation exclusions, or aggregate quality metrics
that hide a failing package.

## Verification

`scripts/check.sh` runs the same checks as CI: `go vet`, `go test -race`, the
glippy lint configured in `.glippy.toml`, govulncheck and gosec. Tool versions
are pinned in `tools/go.mod`, so the Go toolchain is the only prerequisite.
Run one step with `scripts/check.sh test` (or `vet`, `lint`, `vuln`, `gosec`).
`API_BASE=<commit> scripts/check.sh api` fails on incompatible API changes
since that commit; CI runs it against the pull request's base.

Use Go 1.27.4; public module minima remain Go 1.27.0. The race-enabled root
tests include the observer-reentry, rebalance-shutdown and cancelled-runner
assertions; these owned backend assertions are not real broker, ACL or
credential-rotation proof. `adapters/otel`, `adapters/service` and
`benchmarks/clients` run without the race detector, and `benchmarks/clients` is
not API-compared, as before.

CI also runs each module's package-contract documentation checks, the
`adapters/mskiam` conformance tests (including the `msk` tag) and a
10,000-iteration fuzz smoke for all 18 native fuzz targets. For a changed
hostile fetch boundary, select one target:

```bash
GOWORK=off go test . -run '^$' -fuzz '^FuzzFetchDecompression$' -fuzztime=2s -timeout=2m
```

CI also runs the `benchmarks/clients` tests with the `integration` tag, which
start pinned Kafka brokers through Docker. The root and adapter real-broker
suites need Docker and do not run in CI. Select affected real-broker
integration with `GOWORK=off go test -tags=integration -count=1 -timeout=20m ./...`
and interoperability with `GOWORK=off go test -tags=interoperability -count=1 -timeout=20m ./...`
inside the owning module when broker/protocol behavior changes. Report
unavailable or failing commands; a local pass alone does not establish release
qualification.

glippy accepts the existing findings recorded in each module's `.glippy-baseline.json`; new
findings fail. Fix a finding, or suppress it inline with
`//glippy:ignore <rule> <reason>`. Regenerate the baseline after fixing
findings with:

```bash
GOWORK=off go tool -modfile=tools/go.mod glippy lint --config=.glippy.toml --generate-baseline=.glippy-baseline.json ./...
```

Secret scanning runs gitleaks with `.gitleaks.toml`. Reviewed false positives
go in `.gitleaksignore` as exact finding fingerprints.

## Adding A Module

Follow [repository structure policy](AGENTS.md#repository-structure). New modules
require an explicit purpose, ownership boundary, dependency review, full
quality gates, documentation, changelog, license, security policy and
compatibility plan.
