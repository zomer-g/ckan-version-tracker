#!/usr/bin/env bash
# retry-once.sh <out.txt> <command…>
#
# Run a check; if it fails, wait and run it once more. Only the second verdict
# counts. A check against the live site can fail on a short overload (a pool of
# public DB connections busy for a minute answers 503) without anything being
# broken. The output of the run that counts is in <out.txt> and on stdout.
set -uo pipefail
out="$1"; shift
wait="${RETRY_WAIT:-120}"
"$@" | tee "$out" && exit 0
echo "::warning::$* failed; running it again in ${wait}s"
sleep "$wait"
"$@" | tee "$out"
