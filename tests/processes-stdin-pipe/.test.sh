#!/usr/bin/env bash
# The watcher exits 0 when stdin reaches EOF. It must still be running after
# `devenv up` because the native manager holds an open stdin pipe.
set -eu

cleanup() {
  devenv processes down >/dev/null 2>&1 || true
}
trap cleanup EXIT

devenv up -d

for _ in $(seq 1 100); do
  if [ -f watcher-result ]; then
    break
  fi
  sleep 0.05
done

if [ ! -f watcher-result ] || [ "$(cat watcher-result)" != running ]; then
  echo "watcher did not stay blocked on stdin: $(cat watcher-result 2>/dev/null || echo missing)"
  exit 1
fi

# An EOF exit is immediate. This only has to outlast that, not a full second.
sleep 0.3
if [ "$(cat watcher-result)" != running ]; then
  echo "watcher saw stdin EOF or data: $(cat watcher-result)"
  exit 1
fi
kill -0 "$(cat watcher.pid)"
