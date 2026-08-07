# Bolt fuzzing

The fuzz package exercises Bolt handshake negotiation, chunk framing,
PackStream decoding, and request-message decoding. It is kept outside the main
workspace so normal builds do not compile libFuzzer.

Install a C++ compiler, a Rust nightly toolchain, and `cargo-fuzz`, then run a
target from the repository root:

```text
cargo install cargo-fuzz
cargo +nightly fuzz run --fuzz-dir fuzz handshake
cargo +nightly fuzz run --fuzz-dir fuzz chunk
cargo +nightly fuzz run --fuzz-dir fuzz packstream
cargo +nightly fuzz run --fuzz-dir fuzz message
```

Use libFuzzer arguments after `--`, for example `-- -max_total_time=300` for a
five-minute bounded run.
