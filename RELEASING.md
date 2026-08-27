# Releasing to crates.io

littlegraph is published as a set of crates because the command-line package
depends on the protocol and storage libraries. Run every command from the
repository root.

## Prerequisites

- Confirm that the root `LICENSE` file and every crate's inherited `MIT` license
  metadata match the approved project license.
- Confirm that the version and release date in `Cargo.toml` and `CHANGELOG.md`
  are correct.
- Confirm ownership of all six crate names on crates.io. A search result is not
  a reservation, so perform this check again immediately before publishing.
- Authenticate with `cargo login` or set `CARGO_REGISTRY_TOKEN` without writing
  the token into the repository or shell history.
- Commit all release changes. Create the release tag only after the checks below
  pass. If a matching local or remote tag already exists, it must point at the
  exact commit being published; otherwise choose a new version or explicitly
  resolve the stale tag before publishing.

## Verification

```bash
cargo fmt --all -- --check
cargo test --workspace
for file in crates/*/LICENSE; do cmp -s LICENSE "$file"; done
cargo package -p littlegraph-core
cargo package -p littlegraph-bolt --list
cargo package -p littlegraph-query-api --list
cargo package -p littlegraph-mcp --list
cargo package -p littlegraph-python --list
cargo package -p littlegraph --list
```

Before the first release, Cargo cannot fully package a crate whose littlegraph
dependency is not yet present in the crates.io index. The `--list` checks still
validate each manifest and show the files selected for its package. After
publishing each dependency layer, rerun `cargo package` without `--list` before
publishing the next layer.

## Release Tag

After committing the verified release changes, create an annotated tag and
confirm that it identifies the commit being packaged:

```bash
git tag -a 0.2.1 -m "littlegraph 0.2.1"
test "$(git rev-parse HEAD)" = "$(git rev-parse 0.2.1^{})"
```

Do not replace an existing local or remote tag without first confirming that no
release artifact depends on it.

## Publish Order

Publish the storage library first:

```bash
cargo publish -p littlegraph-core
```

Wait until crates.io indexes `littlegraph-core` 0.2.1. The next four crates
depend only on it and can then be published in any order:

```bash
cargo package -p littlegraph-bolt
cargo package -p littlegraph-query-api
cargo package -p littlegraph-mcp
cargo package -p littlegraph-python
cargo publish -p littlegraph-bolt
cargo publish -p littlegraph-query-api
cargo publish -p littlegraph-mcp
cargo publish -p littlegraph-python
```

Wait until crates.io indexes the Bolt, Query API, and MCP crates, then publish
the command-line package:

```bash
cargo package -p littlegraph
cargo publish -p littlegraph
```

Publishing `littlegraph-python` to crates.io does not publish Python wheels to
PyPI. The Python distribution has a separate maturin build and wheel audit
process documented in `docs/plans/python-binding.md`.

## Post-release

- Install `littlegraph` from crates.io in a clean temporary environment and
  run `littlegraph --version`.
- Confirm the six crate pages and docs.rs builds link to the correct repository,
  README, license, and version.
- Push the signed or annotated version tag and create the matching GitHub
  release from the `CHANGELOG.md` entry.
