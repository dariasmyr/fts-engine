#!/bin/sh
set -eu

root=$(CDPATH= cd -- "$(dirname "$0")/../.." && pwd)
server=${LLAMA_SERVER:-"$root/build/llama-b13638/llama-server"}
if [ -z "${LLAMA_SERVER:-}" ] && [ ! -x "$server" ]; then
    server=llama-server
fi

fail() { echo "serve.sh: $*" >&2; exit 1; }
command -v "$server" >/dev/null 2>&1 || fail "Set LLAMA_SERVER to the llama-server executable."
[ "$#" -le 1 ] || fail "Usage: $0 [model.gguf]"

model=${MODEL:-bge-m3}
gguf=${1:-${GGUF:-}}
digest=
if [ -z "$gguf" ]; then
    models=${OLLAMA_MODELS:-"$HOME/.ollama/models"}
    manifest="$models/manifests/registry.ollama.ai/library/$model/latest"
    [ -r "$manifest" ] || fail "No local $model:latest. Pass a GGUF file: $0 /path/to/model.gguf"
    command -v jq >/dev/null || fail "Install jq or pass a GGUF file directly."
    digest=$(jq -er '.layers[] | select(.mediaType == "application/vnd.ollama.image.model") | .digest' "$manifest")
    gguf="$models/blobs/sha256-${digest#sha256:}"
fi
[ -f "$gguf" ] && [ -r "$gguf" ] || fail "Cannot read $gguf"

if command -v shasum >/dev/null; then
    hash=$(shasum -a 256 < "$gguf")
else
    hash=$(sha256sum < "$gguf")
fi
sha=${hash%% *}
if [ -n "$digest" ] && [ "sha256:$sha" != "$digest" ]; then
    fail "Model file does not match the local manifest."
fi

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
