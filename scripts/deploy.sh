#!/bin/sh
# Copy the project to a machine and create its Python environment there (needs uv on that machine).
# Not needed if the project directory is already shared between the machines.
# The Rust module is not copied: to use --rust, run "make rust" on each machine.
# Usage: scripts/deploy.sh [user@]machine [directory]   (default: the same path as here)
set -eu
[ $# -ge 1 ] || { sed -n '2,5s/^# //p' "$0"; exit 2; }
cd "$(dirname "$0")/.."
host=$1
dir=${2:-$PWD}
quoted=$(printf '%s' "$dir" | sed "s/'/'\\\\''/g")

git ls-files -z | tar --null -T - -czf - | ssh "$host" "mkdir -p '$quoted' && tar xzf - -C '$quoted'"
ssh -n "$host" "cd '$quoted' && PATH=\$HOME/.local/bin:\$PATH uv sync --locked --inexact --no-dev"
echo "Project installed on $host in $dir"
