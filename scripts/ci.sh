#!/usr/bin/env bash
# Simulates .github/workflows/ci.yml locally for stable, beta, and nightly.
set -euo pipefail

toolchains=(stable beta nightly)

for tc in "${toolchains[@]}"; do
	echo "== ${tc} =="

	rustup update "${tc}"
	rustup component add rustfmt clippy --toolchain "${tc}"

	docker info >/dev/null

	cargo "+${tc}" fmt --all --check
	cargo "+${tc}" clippy --lib --bins --tests --examples --all-features
	cargo "+${tc}" test --lib --bins --tests --examples
done
