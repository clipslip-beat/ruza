#!/usr/bin/env bash
# Runs the same quality gates as CI on the locked toolchain.
# Usage: ./scripts/verify.sh [lint|test|minimal]
# Without an argument every stage runs in order; CI runs each stage on its own machine.
set -euo pipefail

cd "$(dirname "$0")/.."
toolchain="+1.97.1"

lint() {
  # Every in-page anchor and every link to a repository file in both READMEs must resolve.
  python3 -I scripts/check-readme-links.py README.md README.zh-CN.md
  cargo "$toolchain" fmt --all -- --check
  # Verify default-feature compilation so #[cfg(feature = "iroh")] boundaries in
  # ruza-server and ruza-cli stay sound without --all-features.
  cargo "$toolchain" check --workspace --all-targets --locked
  cargo "$toolchain" check --workspace --all-targets --all-features --locked
  cargo "$toolchain" clippy --workspace --all-targets --all-features --locked -- -D warnings
  RUSTDOCFLAGS="-D warnings" cargo "$toolchain" doc --workspace --no-deps --all-features --locked
}

all_features_tests() {
  # Covers real HTTP/WS and cold recovery across all three crash windows; parent tests spawn
  # child-process entry points on demand, so `--ignored` is not enabled globally. `--no-fail-fast`
  # reports every failing test binary in one run; the script still exits non-zero.
  cargo "$toolchain" test --workspace --all-features --locked --no-fail-fast
}

minimal_tests() {
  # Select the SDK on its own so the server's default features cannot leak into the
  # minimal-feature build through workspace feature unification.
  cargo "$toolchain" test -p ruza --no-default-features --locked --no-fail-fast
}

case "${1:-all}" in
  lint) lint ;;
  test) all_features_tests ;;
  minimal) minimal_tests ;;
  all)
    lint
    all_features_tests
    minimal_tests
    ;;
  *)
    echo "usage: $0 [lint|test|minimal]" >&2
    exit 2
    ;;
esac
