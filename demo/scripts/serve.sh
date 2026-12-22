#!/bin/sh
set -eu

server=${LLAMA_SERVER:-llama-server}

fail() { echo "serve.sh: $*" >&2; exit 1; }
command -v "$server" >/dev/null 2>&1 || fail "Install llama-server (macOS: brew install llama.cpp) or set LLAMA_SERVER."
[ "$#" -le 1 ] || fail "Usage: $0 [model.gguf]"

model=${MODEL:-bge-m3}
scripts=$(dirname "$0")
gguf=${1:-${GGUF:-"$scripts/../models/bge-m3.gguf"}}
[ -f "$gguf" ] && [ -r "$gguf" ] || fail "Cannot read $gguf. Run $scripts/download-model.sh or pass a GGUF path to $0."

if command -v shasum >/dev/null; then
    hash=$(shasum -a 256 < "$gguf")
else
    hash=$(sha256sum < "$gguf")
fi
sha=${hash%% *}

slots=${SLOTS:-24}
context=${CONTEXT_TOKENS:-4096}
batch=${BATCH_TOKENS:-4096}
port=${PORT:-8080}
for n in "$slots" "$context" "$batch" "$port"; do
    case "$n" in 0*|*[!0-9]*) fail "Expected a positive integer, got: $n" ;; esac
done
echo "$model on http://127.0.0.1:$port ($slots slots, $context tokens per sequence)"
exec "$server" -m "$gguf" --alias "$model-$sha" --embedding \
    --host 127.0.0.1 --port "$port" \
    --parallel "$slots" --ctx-size "$((slots * context))" \
    --batch-size "$batch" --ubatch-size "$batch"
