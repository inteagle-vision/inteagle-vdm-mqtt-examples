#!/bin/sh
set -eu
cd "$(dirname "$0")"
mkdir -p bin
cc -O2 -Wall -Wextra -Ivendor -DSQLITE_THREADSAFE=0 main.c vendor/sqlite3.c -ldl -lm -o bin/vdm-receiver-linux
