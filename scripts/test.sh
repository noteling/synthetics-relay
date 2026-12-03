#!/bin/sh
# Full suite. Stdlib only; run from the repo root.
set -e
cd "$(dirname "$0")/.."
exec python3 -E -s -m unittest discover -s tests -t . -v "$@"
