#!/bin/sh
# Usage: save-go-licenses.sh <dest> <binary>...
#
# Copies the license, notice and patent files of every module compiled
# into the binaries, as `go version -m` lists them, to
# <dest>/<module path>/. The main module is not listed there and is not
# copied. Run from the main module's directory: a local replace
# directive is relative to it. A module without a license file fails
# the run.
set -eu

dest=$1
shift
modcache=$(go env GOMODCACHE)

info=
for bin in "$@"; do
	info="$info$(go version -m "$bin")
"
done

printf '%s' "$info" | awk '
	$1 == "dep" {
		if (mod != "") print mod, src
		mod = $2
		src = $2 "@" $3
	}
	$1 == "=>" {
		src = ($3 == "" || $3 == "(devel)") ? $2 : $2 "@" $3
	}
	END { if (mod != "") print mod, src }
' | sort -u | while read -r mod src; do
	case "$src" in
	.* | /*)
		# A local module may take the license of the repository it
		# sits in.
		dir=$src
		while ! ls "$dir" | grep -qiE '^(licen[cs]e|copying)'; do
			[ "$(cd "$dir" && pwd)" != / ] || {
				echo "$mod: no license file in $src or above" >&2
				exit 1
			}
			dir=$dir/..
		done
		;;
	*)
		# The module cache escapes upper case letters as !<lower>.
		dir=$modcache/$(printf '%s' "$src" | sed 's/[A-Z]/!&/g' |
			tr 'A-Z' 'a-z')
		;;
	esac
	files=$(find "$dir" -maxdepth 1 -type f ! -name '*.go' \( \
		-iname 'licen[cs]e*' -o -iname 'copying*' -o \
		-iname 'notice*' -o -iname 'patents*' \))
	echo "$files" | grep -qiE '/(licen[cs]e|copying)[^/]*$' || {
		echo "$mod: no license file in $dir" >&2
		exit 1
	}
	mkdir -p "$dest/$mod"
	echo "$files" | while read -r f; do
		cp "$f" "$dest/$mod/"
	done
done
