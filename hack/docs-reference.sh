#!/usr/bin/env bash
# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# hack/docs-reference.sh: writes the flags of each command of cmd/ to
# docs/reference/<command>.txt, which docs/reference/commands.md shows. Long
# lines are wrapped.
#
# --help of these commands prints one line of usage and no flags. So each is
# built with a file more (-overlay), which prints its flags and exits. That
# file is not in the repository.
set -euo pipefail

tmp=$(mktemp -d)
trap 'rm -r "$tmp"' EXIT
cat > "$tmp/print.go" <<'GO'
package main

import "os"

func init() {
	fs, _ := newFlagSet()
	fs.SetOutput(os.Stdout)
	fs.PrintDefaults()
	os.Exit(0)
}
GO

for dir in cmd/*/; do
  name=$(basename "$dir")
  printf '{"Replace": {"%s": "%s"}}' "$PWD/${dir}zz_print.go" "$tmp/print.go" > "$tmp/overlay.json"
  # Not with go run: it also prints what it downloads.
  go build -overlay "$tmp/overlay.json" -o "$tmp/$name" "./$dir"
  flags=$("$tmp/$name")
  expand -t 4 <<<"$flags" | awk '
    { sub(/^  -/, "  --") }
    {
      match($0, /^ */); indent = substr($0, 1, RLENGTH); line = indent
      for (i = 1; i <= NF; i++) {
        if (length(line) > RLENGTH && length(line) + length($i) > 84) { sub(/ $/, "", line); print line; line = indent }
        line = line $i " "
      }
      sub(/ $/, "", line); print line
    }' > "docs/reference/$name.txt"
done
