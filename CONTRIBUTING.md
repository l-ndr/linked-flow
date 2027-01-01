# Contributing

Use the repository’s Issues tab for bugs, ideas and questions. Discuss larger changes there before writing code so we can keep the
project small. Report security problems privately through [SECURITY.md](SECURITY.md).

## Make a change

You need [Rust](https://rustup.rs) 1.98 or newer and a C toolchain. The Node tools
need Node 22.18 or newer. Run these checks from the root of your checkout.

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-features --all-targets -- -D warnings
cargo test --locked --workspace --all-features
npm ci && npm run check && npm test   # for a change to the Node tools
```

[AGENTS.md](AGENTS.md) covers the layout, conventions and security rules for
contributors and coding agents.

- Never put real transcripts, keys, emails or database files in code, tests, issues or
  pull requests. Fixtures are made up.
- A store written by a released version must still open. A change to what is stored
  needs a test that proves it.
- Documents and comments describe the code as it is now, with no history.
- The smoke tests need release binaries, and some a model or Chrome. Run the ones your
  change touches.

Then open a pull request that does one thing, and says what changed and how you
tested it. "CI passed" has to be green.

## Coding agents

You may use coding agents.
Read, understand and test what you submit, and answer review questions yourself.

## License

Your contribution is under the project's [MIT license](LICENSE). By taking part you
agree to the [code of conduct](CODE_OF_CONDUCT.md).
