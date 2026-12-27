#!/usr/bin/env bash
# Publishes every workspace crate to crates.io, in dependency order. Safe to run again after a
# partial release: versions that are already published are skipped, and rate limits are waited out.
# crates.io accepts five new crates in a row and then one every ten minutes, so the first release
# of this workspace always meets that limit.
#
# Extra arguments go to `cargo publish`, for example `--dry-run` or `--registry NAME`.
set -euo pipefail

cd "$(dirname "$0")/.."
crates=(ruza ruza-tools ruza-client ruza-server ruza-tui ruza-cli)
wait_seconds="${PUBLISH_RETRY_SECONDS:-120}"
attempts="${PUBLISH_ATTEMPTS:-10}"

# A crate added to the workspace but not to the list above must not be left out of a release.
listed=$(printf '%s\n' "${crates[@]}" | sort)
actual=$(cargo +1.97.1 metadata --no-deps --format-version 1 --locked |
  python3 -I -c 'import json,sys; print("\n".join(sorted(p["name"] for p in json.load(sys.stdin)["packages"] if p["publish"] != [])))')
if [ "$listed" != "$actual" ]; then
  echo "scripts/publish-crates.sh does not list the publishable crates; expected:" >&2
  echo "$actual" >&2
  exit 1
fi

log=$(mktemp)
trap 'rm -f "$log"' EXIT
for crate in "${crates[@]}"; do
  attempt=1
  # The release workflow has already built each packaged crate, so publishing skips that build.
  until cargo +1.97.1 publish -p "$crate" --locked --no-verify "$@" 2>&1 | tee "$log"; do
    if grep -qE 'crate .+@.+ already exists on|is already uploaded' "$log"; then
      echo "$crate: this version is already published"
      break
    fi
    if ! grep -qE 'status 429|Too Many Requests' "$log" || [ "$attempt" -ge "$attempts" ]; then
      echo "$crate: publishing failed; run this script again to resume" >&2
      exit 1
    fi
    echo "$crate: rate limited, trying again in ${wait_seconds}s ($attempt/$attempts)"
    attempt=$((attempt + 1))
    sleep "$wait_seconds"
  done
done
