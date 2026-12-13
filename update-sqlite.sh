#!/bin/bash

repodir="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"

usage() {
	echo "$0 [sqlite-amalgamation-url]"
	echo
	echo "Lookup the URL to a SQLite amalgamation zip on https://sqlite.org"
	echo "Pass that URL to this tool, e.g."
	echo "  $0 https://sqlite.org/2024/sqlite-amalgamation-3460100.zip"
	echo
	echo "With no argument, re-runs against the URL already recorded in"
	echo "version-url.txt, which should leave the tree unchanged. CI does"
	echo "this to prove the vendored files are exactly the script's output."
}

fatal() {
	echo "$@" >&2
	exit 1
}

case "$1" in
	https://sqlite.org/*)
		url="$1"
		;;
	"")
		url=$(tr -d '[:space:]' < "$repodir/version-url.txt") || exit 1
		echo "$url"
		;;
	-h|--help|help)
		usage
		exit
		;;
	*)
		usage >&2
		exit 1
		;;
esac

cd "$repodir/cgosqlite" || fatal "Not in correct directory"

filename=$(basename "$url")
dirname=$(basename -s .zip "$filename")
[[ -n "$filename" ]] || fatal "Could not extract filename from $url"
[[ -n "$dirname" ]] || fatal "Could not extract dirname from $filename"

trap "rm -rf ./${filename} ./${dirname}" EXIT

curl -O "$url" || fatal "Download of $url failed"
[[ -f "$filename" ]] || fatal "File $filename not found after download"
unzip "$filename" || fatal "Unzip of $filename failed"
[[ -d "$dirname" ]] || fatal "Directory $dirname missing after unzip"
mv "$dirname"/*.{c,h} .
printf "#ifdef TAILSCALE_CGO_SHELL\n#define main sqlite3_shell\n#endif\n\n" > "$repodir/cmd/sqlite3/shell.c"
cat shell.c >> "$repodir/cmd/sqlite3/shell.c"
printf "\n\n#ifdef TAILSCALE_CGO_SHELL\n#undef main\n#endif\n" >> "$repodir/cmd/sqlite3/shell.c"
rm shell.c
mv sqlite3.c sqlite3.c_partial
printf "#ifndef SQLITE_TRUNK\n\n" > sqlite3.c
cat sqlite3.c_partial >> sqlite3.c
printf "\n\n#endif\n" >> sqlite3.c
rm sqlite3.c_partial

echo "Next step: update the expected version numbers in release_test.go"
