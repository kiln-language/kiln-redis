#!/bin/bash
# Runs the tests of the package against its own fake server on this computer. Run from anywhere:
#
#   bash packages/redis/tests/run.sh [compiler]
#
# The compiler is bootstrap/kilnc unless another is named.
cd "$(dirname "$0")/../../.." || exit 1
kilnc=$(realpath "${1:-bootstrap/kilnc}")
top=$PWD
out=$(mktemp -d) || exit 1
mkdir -p "$out/t/kiln-packages/redis"
ln -s "$top/stdlib" "$out/stdlib"
cp packages/redis/tests/*.k "$out/t/"
cp packages/redis/*.k "$out/t/kiln-packages/redis/"
(cd "$out" && ulimit -v 8000000 2>/dev/null; timeout 100 "$kilnc" test t)
code=$?
rm -rf "$out"
exit $code
