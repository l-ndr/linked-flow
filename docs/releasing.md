# Releasing LinkedFlow

For maintainers. The release unit is the `linkedflow` crate. It contains a library and two local binaries, `linkedflow` and `lf`. The server sets `publish = false`. The npm project is private. Neither project needs a registry release to distribute the database.

## Prepare the source repository

Check the source tree independently of its Git history. Export only tracked files with `git archive HEAD` and inspect the archive before importing it into another repository. Keep transcripts, model files, generated scores, credentials and local configuration out of the export. Run the quickstart and the benchmark commands from the exported directory.

Before opening a repository, check its [owners](../.github/CODEOWNERS), [security report link](../.github/ISSUE_TEMPLATE/config.yml), [security policy](../SECURITY.md), [crate metadata](../crates/linkedflow/Cargo.toml) and [crate documentation](../crates/linkedflow/README.md). Point absolute repository links at the publishing owner and repository. Verify access while signed out. The [static site](website.md) deploys separately.

## Check the release

Use a clean checkout of the release commit, Rust 1.98 or newer, a C toolchain, Git and Node 22.18 or newer.

- Confirm the version in [Cargo.toml](../Cargo.toml), repository URL, license and [crate README](../crates/linkedflow/README.md). Check the [registry listing](https://crates.io/crates/linkedflow) for a name collision or verify that you have publishing rights. A dry run does not reserve the name.
- Check the rules for `main`. Require `CI passed` and verify that eligible reviewers with write access can approve changes under the configured review policy.
- Verify that contributors can file issues and use [private reporting](../SECURITY.md). Confirm that maintainers monitor the fallback inbox. Check Dependabot security updates, secret scanning and push protection where available. Scan the Git history for secrets before making it public.

```sh
git status --short
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-features --all-targets -- -D warnings
cargo test --locked --workspace --all-features
cargo test --release --locked -p linkedflow --test pressure -- --ignored
cargo +1.98 check --locked --workspace --all-features
npm ci && npm run check && npm test
cargo audit && npm audit
RUSTDOCFLAGS="-D warnings" cargo doc --locked --no-deps -p linkedflow
cargo package --locked --list -p linkedflow
cargo publish --locked --dry-run -p linkedflow
```

`cargo +1.98` needs `rustup toolchain install 1.98`, the oldest Rust the package claims to support, and `cargo audit` needs `cargo install --locked cargo-audit`. An advisory that a crate is unmaintained is a warning. Resolve vulnerabilities before publishing.

Review the file list. Expect the Cargo manifests, lockfile, license, README, Cargo's version-control metadata and Rust sources including `src/bin/lf.rs`. The allowlist excludes tools, model assets, databases, web files, examples and integration tests. Cargo may report skipped tests. Investigate any other warnings.

Review every advisory against the locked dependency graph. Use `cargo tree --workspace --all-features -i PACKAGE` to identify direct and transitive users. Record any accepted maintenance risk with its mitigation in the release review.

Test a local installation with both names without replacing any tools on your `PATH`. The following uses a disposable directory.

```sh
trial=$(mktemp -d)
cargo install --locked --path crates/linkedflow --root "$trial"
"$trial/bin/lf" --version
"$trial/bin/linkedflow" "$trial/work.lfdb" init
"$trial/bin/lf" "$trial/work.lfdb" verify
```

Remove the trial directory when finished.

## Exercise the release candidate

1. Build with `cargo build --release --locked --workspace --all-features`. Follow the [smoke test prerequisites](../AGENTS.md#check-a-change) and run `npm run test:local`, `npm run test:mirror`, `npm run test:cloud`, `npm run test:engine` and `npm run test:tour`.
2. Build both [server and encoder images](server.md#start-a-local-server) from a clean checkout. Use a disposable volume and fresh credentials. Check readiness, hybrid search, restart and graceful shutdown.
3. On copies of synthetic stores from supported builds, test the [offline upgrade and backup restore](operations.md) separately. Run `verify` and compare store UUIDs, change cursors, corrected histories, forks, metadata and search results.
4. Build two separate Rust consumers, one with default JSON settings and one with `serde_json/preserve_order`. Write a batch and an insertion with unsorted nested keys. Close the store, retry the same inputs from the other consumer and check for `replay: true` with an unchanged cursor. Repeat in the opposite direction.

## Publish to crates.io

1. Sign in to [crates.io](https://crates.io/), [verify your email](https://crates.io/settings/profile), and create a short-lived [API token](https://crates.io/settings/tokens) with the required publishing scope. For the first release, allow creation of the new crate.
2. Run `cargo login` and paste the token at Cargo's prompt. Keep it out of source files, shell arguments, logs and chat. Review the [Cargo publishing guide](https://doc.rust-lang.org/cargo/reference/publishing.html) before uploading.
3. Confirm the current commit is the one tested above. **Published versions cannot be overwritten.** A registry upload makes the packaged sources public independently of GitHub visibility.

```sh
cargo publish --locked -p linkedflow
```

After the registry indexes the release, test the exact version in a fresh installation root. The example uses `0.1.0`. Substitute the released version for subsequent releases.

```sh
trial=$(mktemp -d)
cargo install --locked --version '=0.1.0' --root "$trial" linkedflow
"$trial/bin/linkedflow" --version
"$trial/bin/lf" --help
```

Verify the [crate page](https://crates.io/crates/linkedflow) and [API documentation](https://docs.rs/linkedflow/). Remove the temporary installation. Revoke the release token and run `cargo logout` if you used temporary credentials. Tag the tested commit with the matching version (`v0.1.0`) and push the tag. Correct a published mistake by releasing a new version.

## User installation

From a checkout, use `cargo install --locked --path crates/linkedflow`. To install a tested revision from the checkout’s remote, run the following from its root.

```sh
cargo install --locked --git "$(git remote get-url origin)" --rev "$(git rev-parse HEAD)" linkedflow
```

For a version that is on crates.io, the [Cargo installer](https://doc.rust-lang.org/cargo/commands/cargo-install.html) accepts the package name alone.

```sh
cargo install --locked linkedflow
lf --help
```

The default installation directory is `$HOME/.cargo/bin` on Unix when Cargo's home and install root have their defaults. Put the actual installation directory on `PATH`. Use `--bin linkedflow` to keep another program's `lf` executable.
