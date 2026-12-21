# Contributing to Kaptain

Contributions to code, tests, and documentation are welcome. Start with the
[README](README.md) and the [developer guide](docs/development.md).
For Rust changes, follow the [Rust project standards](docs/rust-project-standards.md).

## Issues and feature requests

Use [GitHub issues](https://github.com/kaptain-sh/kaptain/issues) to report bugs,
ask questions, or propose improvements. Search existing issues before opening
a new one.

For bug reports, include the version or commit, steps to reproduce, expected
behavior, and actual behavior. Remove credentials and sensitive data from logs
and examples.

Discuss substantial changes to public APIs or project behavior in an issue
before starting a large implementation.

## Pull requests

1. Create a branch from the latest `main`. Use a fork if you do not have write
   access to the repository.
2. Keep the change focused. Add or update tests for changed behavior, and update
   affected documentation and examples.
3. For API changes, regenerate the CRD manifests and include them with the Rust
   definitions. See the [CRD generation commands](docs/development.md#crd-manifests).
4. Run the checks relevant to your change. Documentation-only changes need a
   check of links, commands, and examples.
5. Open a pull request against `main`. Explain the problem, the resulting
   behavior, and how you validated the change. Link a related issue when one
   exists, and identify any checks you could not run.

Use English for commit messages, pull request titles and descriptions, and
repository documentation and comments. Keep each pull request to one signed-off
commit unless maintainers request otherwise; amend that commit when addressing
review feedback.

Review your diff before requesting review. Presubmit checks must pass before
merging. Do not include credentials, production data, build output, or unrelated
generated files.

## Developer Certificate of Origin

Each commit must include a sign-off certifying the
[Developer Certificate of Origin](https://developercertificate.org/). Add it with:

```sh
git commit -s -m "Describe the change"
```

The `Signed-off-by` name and email must match the commit author. If you missed
the sign-off on your latest commit, add it with:

```sh
git commit --amend --no-edit -s
```

## License and copyright

Contributions are licensed under the [Apache License, Version 2.0](LICENSE).
Rust source files must begin with the full Apache-2.0 copyright and license
header, before module documentation. Use `The Kaptain Authors` for project-owned
code and preserve third-party notices.
