#!/bin/sh
set -eu

mkdir src
mkdir src/frameworks
printf 'fn main() {}\n' > src/main.rs
printf 'fn main() {}\n' > src/frameworks/build.rs
touch src/lib.rs

cargo build --locked --release --bin pepeunit "$@"
cargo clean --release --package pepeunit "$@"
if [ "$#" -gt 0 ]; then
    cargo clean --release --package pepeunit
fi
rm -r src
