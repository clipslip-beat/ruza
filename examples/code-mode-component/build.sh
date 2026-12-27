#!/usr/bin/env bash
set -euo pipefail

root=$(cd "$(dirname "$0")" && pwd)
output=${1:-$root/artifacts/js.component.wasm}
if [[ "$output" != /* ]]; then output="$PWD/$output"; fi
scratch=$(mktemp -d "${TMPDIR:-/tmp}/ruza-js-component.XXXXXX")
trap 'rm -rf "$scratch"' EXIT
cp "$root/package.json" "$root/package-lock.json" "$root/build.mjs" "$root/guest.js" "$scratch/"
cp "$root/../../crates/ruza/src/code_mode/wit/world.wit" "$scratch/backend.wit"
cd "$scratch"
npm ci --registry=https://registry.npmjs.org --no-audit --no-fund
node "$scratch/build.mjs" ./guest.js ./backend.wit "$output"
