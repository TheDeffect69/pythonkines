#!/bin/sh
set -eu

mkdir -p /data
chown lab:lab /data
chmod 0700 /data

exec gosu lab python -u /app/production_entrypoint.py "$@"
