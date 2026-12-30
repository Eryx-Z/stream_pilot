#!/bin/sh
set -eu

# Keep one Pi instance. Link individual scopes so "npm ci" here cannot clear the SDK's node_modules.
mkdir -p node_modules
cd node_modules
deps=../../../integrations/pi/node_modules
for entry in @earendil-works @types .bin; do
    if [ ! -d "$deps/$entry" ]; then
        echo 'Run npm --prefix integrations/pi ci --ignore-scripts from the repository root first.' >&2
        exit 1
    fi
    [ "$entry" -ef "$deps/$entry" ] || ln -sT "$deps/$entry" "$entry"
done
