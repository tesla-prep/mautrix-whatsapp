#!/bin/sh
set -eu

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
go mod download go.mau.fi/whatsmeow
sdk=$(go list -m -f '{{.Dir}}' go.mau.fi/whatsmeow)
cp -R "$sdk" "$work/whatsmeow"
chmod -R u+w "$work/whatsmeow"
patch_file="$PWD/whatsmeow-group-history.patch"
(cd "$work/whatsmeow" && git apply "$patch_file")

cp go.mod "$work/cirqle.mod"
cp go.sum "$work/cirqle.sum"
go mod edit -modfile="$work/cirqle.mod" -replace="go.mau.fi/whatsmeow=$work/whatsmeow"
GOFLAGS="${GOFLAGS:+$GOFLAGS }-modfile=$work/cirqle.mod" "$@"
