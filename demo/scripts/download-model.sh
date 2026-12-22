#!/bin/sh
set -eu

dir="$(dirname "$0")/../models"
file="$dir/bge-m3.gguf"
url=https://huggingface.co/gpustack/bge-m3-GGUF/resolve/2d48f1737679ad900d5c26c5aad5410e9c70fdca/bge-m3-FP16.gguf
sha=daec91ffb5dd0c27411bd71f29932917c49cf529a641d0168496c3a501e3062c

verify() {
    if command -v shasum >/dev/null; then
        hash=$(shasum -a 256 < "$1")
    else
        hash=$(sha256sum < "$1")
    fi
    [ "${hash%% *}" = "$sha" ] || {
        echo "BGE-M3 SHA-256 mismatch: $1" >&2
        exit 1
    }
}

if [ -f "$file" ]; then
    verify "$file"
    echo "Already downloaded: $file"
    exit 0
fi

mkdir -p "$dir"
tmp=$(mktemp "$dir/.bge-m3.XXXXXX")
trap 'rm -f "$tmp"' EXIT
curl -fL --retry 3 -o "$tmp" "$url"
verify "$tmp"
mv "$tmp" "$file"
echo "Saved $file"
