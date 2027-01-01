#!/bin/sh
# Only publish the site. The rest of docs/ can contain private working files.
set -eu

fail() {
    printf '%s\n' "$1" >&2
    exit 1
}

[ "$#" -eq 1 ] && [ -n "$1" ] || fail 'Run sh scripts/package-site.sh NEW_DIRECTORY'
out=$1
case "$out" in -*) out=./$out ;; esac
[ -d docs/assets ] && [ ! -L docs ] && [ ! -L docs/assets ] ||
    fail 'Run from the repository root with real directories for docs and docs/assets.'

set -- docs/index.html docs/logo.svg docs/tour.html docs/robots.txt docs/sitemap.xml \
    docs/assets/icon.svg docs/assets/share.png docs/assets/site.css docs/assets/site.js docs/assets/tour.js \
    docs/assets/dm-sans.woff2 docs/assets/dm-sans-OFL.txt \
    docs/assets/newsreader.woff2 docs/assets/newsreader-OFL.txt \
    docs/assets/plex-mono.woff2 docs/assets/plex-mono-OFL.txt
for src in "$@"; do
    [ -f "$src" ] && [ ! -L "$src" ] || fail "Expected a regular file at $src."
done

mkdir "$out"
mkdir "$out/assets"
for src in "$@"; do
    cp "$src" "$out/${src#docs/}"
done
