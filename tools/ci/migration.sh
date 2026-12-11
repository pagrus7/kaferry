#!/usr/bin/env bash
set -euo pipefail

revision=$1
label=$2
KAFERRY_PREVIOUS_STATE=$(python3 -m tools.ci.checkpoint_compatibility "$revision")
export KAFERRY_PREVIOUS_STATE
echo "Checking $label against $revision with $KAFERRY_PREVIOUS_STATE"

source_dir=$(mktemp -d)
trap 'rm -rf -- "$source_dir"' EXIT
git archive "$revision" | tar -x -C "$source_dir"

mkdir -p build-results
export KAFERRY_PREVIOUS_BINARY="$PWD/build-results/kaferry-$label"
export KAFERRY_TEST_BINARY="$PWD/bin/kaferry"
export CGO_ENABLED=1
echo 'Building the previous binary'
time (cd "$source_dir" && CGO_ENABLED=0 go build -trimpath -o "$KAFERRY_PREVIOUS_BINARY" ./src/cmd/kaferry)
echo 'Running the migration suite'
time python3 -m tools.ci.ci "$label" python3 -m tools.ci.suites run migration --output=-json --timeout=10m
echo 'Verifying Go test evidence'
time python3 -m tools.ci.suites verify migration "build-results/$label.log"
