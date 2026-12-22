# Contributing to Kaptain

Start with the [project overview](README.md). The [developer guide](docs/development.md)
covers local setup and checks. Follow the [Rust project standards](docs/rust-project-standards.md)
when writing or reviewing Rust code.

## Issues and feature requests

Search [existing issues](https://github.com/kaptain-sh/kaptain/issues) before
opening a new one. For bugs, include the version or commit, steps to reproduce,
expected behavior, and actual behavior. Remove credentials and sensitive data
from logs and examples.

Discuss substantial changes to public APIs or project behavior in an issue
before starting a large implementation.

## Pull requests

1. Branch from the latest `main`. Use a fork if you do not have write access.
2. Keep the change focused. Aim for at most 500 new lines of implementation
   per PR, excluding tests and documentation. Split larger changes when
   practical or explain why they belong together.
3. Add tests for changed behavior and update affected documentation and
   examples. For API changes, [regenerate the CRDs](docs/development.md#crd-manifests)
   and commit them with the Rust definitions.
4. Run the checks relevant to the change. For documentation, verify links,
   commands, and examples. Review the diff for sensitive data, build output,
   and unrelated files.
5. Open a PR against `main` using the [PR template](.github/PULL_REQUEST_TEMPLATE.md).
   Explain the problem and resulting behavior, link related issues, and report
   added lines separately for tests, documentation, and implementation. List
   checks run, explain skips, and mark only completed items.

Use English for documentation, code comments, commits, and PR text. Use a
concise PR title such as `feat: support AMI aliases`, `fix: clear stale subnet IDs`,
`doc: explain local setup`, or `chore: update dependencies`. Presubmit checks
must pass before merging.

## Developer Certificate of Origin

Each commit must include a `Signed-off-by` trailer matching the author's name
and email to certify the [Developer Certificate of Origin](https://developercertificate.org/).
Keep one signed-off commit per PR unless maintainers request otherwise.

```sh
git commit -s -m "fix: clear stale subnet IDs"
```

For review fixes, stage the changes and amend the same commit. This command
also adds a missing sign-off.

```sh
git commit --amend --no-edit -s
```

## License and copyright

Contributions are licensed under the [Apache License, Version 2.0](LICENSE).
Rust source files must begin with the full Apache-2.0 copyright and license
header, before module documentation. Use `The Kaptain Authors` for project-owned
code and preserve third-party notices.
