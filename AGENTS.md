# AGENTS.md

This guide helps coding agents and contributors find the relevant code,
validate changes, and prepare pull requests in this repository.

## Core commands

Run commands from the workspace root. Choose the smallest check that covers
your change.

| Task | Command |
| --- | --- |
| Check formatting | `cargo fmt --all -- --check` |
| Run a specific test | `cargo test --locked --jobs 1 -p <package> <test_name> -- --test-threads=1` |
| Test API schemas | `cargo test --locked --jobs 1 -p kaptain-api --test api_schema -- --test-threads=1` |
| Regenerate CRDs | `cargo run --locked --jobs 1 --bin crdgen` |
| Check generated CRDs | `cargo run --locked --jobs 1 --bin crdgen -- --check` |

## Repository map

- [kaptain/src/app.rs](kaptain/src/app.rs) handles application startup.
- [kaptain/src/controllers](kaptain/src/controllers) reconciles Kubernetes resources.
- [kaptain/src/providers](kaptain/src/providers) contains cloud provider integrations.
- [crates/kaptain-api/src](crates/kaptain-api/src) defines the custom resources
  and includes the CRD generator.

## Editing and validation

- Follow the [Rust project standards](docs/rust-project-standards.md) when
  writing or reviewing Rust code.
- For API changes, regenerate [config/crd](config/crd) from the Rust types and
  commit both together. Update affected [examples](config/samples).
- When filtering tests, confirm that the intended test ran.
- For documentation changes, verify affected links, commands, and examples.

## Pull requests

- Aim for at most 500 new lines of implementation code per PR to keep reviews
  focused. Exclude tests and documentation from this target. For larger changes,
  consider splitting the work or explain why the changes belong together.
- Follow [CONTRIBUTING.md](CONTRIBUTING.md). Use `git commit -s` and keep one
  signed-off commit per PR unless maintainers request otherwise. Amend that
  commit for review fixes.
- Write a concise English title using `feat: summary`, `fix: summary`,
  `doc: summary`, or `chore: summary`. For example, `fix: clear stale subnet IDs`.
- Use the [repository template](.github/PULL_REQUEST_TEMPLATE.md) when opening
  or updating a PR. Answer each section in English, explain skipped checks,
  and mark only completed checklist items.
