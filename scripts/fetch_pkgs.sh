#!/usr/bin/env bash
# Copyright 2026 Manish R Jain
# SPDX-License-Identifier: Apache-2.0

# Fetches the packages build.zig.zon pins into zig-pkg/, and asks again
# when a fetch fails: a build fetches them once, and a network error
# there fails the build. With every package in zig-pkg/ already, this
# fetches nothing.
#
#   scripts/fetch_pkgs.sh [tries]
set -euo pipefail

# Run from the repo root regardless of the caller's cwd.
cd "$(dirname "${BASH_SOURCE[0]}")/.."

tries=${1:-5}
for try in $(seq 1 "$tries"); do
    if zig build --fetch; then
        exit 0
    fi

    echo "fetch_pkgs: try $try of $tries failed" >&2
    if [ "$try" -lt "$tries" ]; then
        sleep $((try * 10))
    fi
done
exit 1
