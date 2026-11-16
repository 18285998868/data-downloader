#!/usr/bin/env bash
# OS: CachyOS / Ubuntu
# TIME: 2026-11-16
# DOC: Run an opt-in live smoke of the shipped binaries against the real endpoints.
# LOGIC:
#   STEP 1: Parse the source selection and locate the repository root.
#   STEP 2: Build the release binaries.
#   STEP 3: Run each selected smoke config and require a successful result.
# USAGE:
#   ./scripts/smoke.sh [--binance] [--dukascopy] [--all]
#
# Q:
#   Q1: Why is this not part of check.sh? It needs the public internet and the
#       real endpoints; the quality gate must stay hermetic.
#   Q2: Why fixed dates in the smoke configs? They pin a short, already
#       published window, so config -> start dates -> download -> report is
#       exercised without depending on yesterday.
#   Q3: Why inspect the summary JSON instead of the log? The JSON document is
#       the machine-readable contract; the log format is not.

if [[ ${BASH_SOURCE[0]} == "$0" ]]; then
	set -Eeuo pipefail
fi

info() { printf '%s\n' "$*" >&2; }
die() {
	printf '%s: %s\n' "${0##*/}" "$*" >&2
	exit 1
}

usage() {
	printf 'usage: %s [--binance] [--dukascopy] [--all]\n' "${0##*/}" >&2
}

run() {
	info "==> $*"
	"$@"
}

# Run the Binance smoke and require an `ok` summary plus at least one archive.
binance_smoke() {
	local repo_root=$1
	local smoke_root summary
	smoke_root=$(cd -- "$repo_root/.." && pwd -P)
	summary=$smoke_root/data/binance-smoke/binance/.cache/last-run.json

	info "smoke: binance"
	run "$repo_root/target/release/binance-data-downloader" \
		-c "$repo_root/config/binance/00.smoke.toml"

	[[ -f $summary ]] || die "binance smoke wrote no summary at $summary"
	grep -q '"status": "ok"' "$summary" ||
		die "binance smoke summary is not ok: $(grep -o '"status": "[a-z_]*"' "$summary" || true) ($summary)"
	find "$smoke_root/data/binance-smoke/binance" -name '*.zip' -print -quit | grep -q . ||
		die "binance smoke downloaded no archive below $smoke_root/data/binance-smoke/binance"
	info "binance summary: $summary"
}

# Run the Dukascopy smoke and require at least one landed `.bi5` file.
dukascopy_smoke() {
	local repo_root=$1
	local out=/tmp/dukascopy-smoke/dukascopy

	info "smoke: dukascopy"
	run "$repo_root/target/release/dukascopy-data-downloader" \
		-c "$repo_root/config/dukascopy/00.smoke.toml"

	find "$out" -name '*.bi5' -print -quit | grep -q . ||
		die "dukascopy smoke downloaded no .bi5 file below $out"
}

main() {
	local repo_root
	local do_binance=0
	local do_dukascopy=0

	if (($# == 0)); then
		do_binance=1
		do_dukascopy=1
	fi
	while (($#)); do
		case $1 in
		--binance) do_binance=1 ;;
		--dukascopy) do_dukascopy=1 ;;
		--all)
			do_binance=1
			do_dukascopy=1
			;;
		-h | --help)
			usage
			return 0
			;;
		*) die "unknown argument: $1" ;;
		esac
		shift
	done
	((do_binance || do_dukascopy)) || die "nothing selected"

	command -v cargo >/dev/null 2>&1 || die "cargo not found in PATH"
	repo_root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
	cd -- "$repo_root" || die "cannot enter $repo_root"

	run cargo build --release --locked \
		--bin binance-data-downloader --bin dukascopy-data-downloader

	((do_binance)) && binance_smoke "$repo_root"
	((do_dukascopy)) && dukascopy_smoke "$repo_root"
	info "smoke passed"
}

main "$@"
