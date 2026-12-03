#!/bin/sh
set -eu
cd "$(dirname "$0")"
mkdir -p bin
docker run --rm --user "$(id -u):$(id -g)" -v "$PWD:/work" -w /work ghcr.io/cross-rs/x86_64-pc-windows-gnu@sha256:faf3c23e786ee681c32737331d76ef1a29d4c1d26f5c219ebd335a3f60d22629 x86_64-w64-mingw32-gcc -O2 -Wall -Wextra -Ivendor -DSQLITE_THREADSAFE=0 main.c vendor/sqlite3.c -static -lws2_32 -o bin/vdm-receiver.exe
