#!/usr/bin/env bash
# Writes the license texts of every dependency linked into the prebuilt `ruza` binaries.
# Fails when a dependency has no accepted license. Usage: third-party-licenses.sh <output-file>
# Requires cargo-about 0.9.3: cargo install --locked cargo-about --version 0.9.3 --features cli
set -euo pipefail

output=${1:?usage: third-party-licenses.sh <output-file>}
root=$(cd "$(dirname "$0")/.." && pwd)

log=$(mktemp)
trap 'rm -f "$log"' EXIT

# Keep the feature list in step with the release build in .github/workflows/release.yml.
cargo about generate --locked --fail \
  --manifest-path "$root/crates/ruza-cli/Cargo.toml" \
  --features iroh,wasm \
  --config "$root/scripts/licenses/about.toml" \
  --output-file "$output" \
  "$root/scripts/licenses/about.hbs" 2> >(tee "$log" >&2)

# cargo-about only warns about an outdated `clarify` entry and then falls back to a blank text.
if grep -q "failed to validate" "$log"; then
  echo "update the outdated checksum in scripts/licenses/about.toml" >&2
  exit 1
fi
