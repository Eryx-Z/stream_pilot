#!/bin/bash
set -eu
case "$1" in
 run)
   shift
   exec /usr/bin/docker run --network=none --cpus=1 --pids-limit=128 --memory=512m --security-opt=no-new-privileges --label org.streampilot.qa=public-tests-526773f "$@";;
 build)
   shift
   basedir="$(cd "$(dirname "$0")/.." && pwd)"
   extra="$(cat "$basedir/logs/base-tag")"
   exec /usr/bin/docker build --network=none --build-context "python:3.11-slim=docker-image://$extra" --progress=plain "$@" 2>"$basedir/logs/build-public.log";;
 cp|exec|commit|rm|image) exec /usr/bin/docker "$@";;
 *) exit 1;;
esac
