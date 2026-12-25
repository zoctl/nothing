#!/bin/sh
# Installs nothing from a GitHub release: the latest, or the tag in
# NOTHING_VERSION (v0.1.0). The binary is checked against the release's
# checksums.txt and goes in ~/.local/bin, or NOTHING_INSTALL_DIR. With no
# binary for this machine, it builds the same tag from source with Go.
# Set NOTHING_VERIFY_ATTESTATION=1 to require GitHub build provenance
# for the binary and checksums.txt instead of allowing a source build.
#
#   curl -fsSLO https://raw.githubusercontent.com/zoctl/nothing/main/install.sh
#   sh install.sh
set -eu
repo=zoctl/nothing
name=nothing
pkg=./cmd/nothing
built="linux/amd64 linux/arm64 linux/arm darwin/amd64 darwin/arm64"
tag=${NOTHING_VERSION:-}
dir=${NOTHING_INSTALL_DIR:-$HOME/.local/bin}
verify=${NOTHING_VERIFY_ATTESTATION-0}

fail() { echo "$name install: $*" >&2; exit 1; }
case "$verify" in
0) ;;
1) command -v gh >/dev/null 2>&1 || fail "NOTHING_VERIFY_ATTESTATION=1 needs gh" ;;
*) fail "NOTHING_VERIFY_ATTESTATION must be 0 or 1" ;;
esac
command -v curl >/dev/null 2>&1 || fail "needs curl"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' 0
trap 'exit 1' INT TERM

os=$(uname -s | tr '[:upper:]' '[:lower:]')
case "$os" in linux|darwin) ;; *) fail "unsupported OS: $os" ;; esac
case "$(uname -m)" in
x86_64|amd64) arch=amd64 ;;
aarch64|arm64) arch=arm64 ;;
armv7l) arch=arm ;;
*) arch=$(uname -m) ;;
esac

if [ -z "$tag" ]; then
	url=$(curl -fsSL -o /dev/null -w '%{url_effective}' "https://github.com/$repo/releases/latest") ||
		fail "couldn't find the latest release"
	prefix="https://github.com/$repo/releases/tag/"
	case "$url" in "$prefix"*) tag=${url#"$prefix"} ;; *) fail "no release yet" ;; esac
fi
case "$tag" in v[0-9]*) ;; *) fail "not a release tag: $tag" ;; esac
case "$tag" in *[!a-zA-Z0-9.-]*) fail "not a release tag: $tag" ;; esac

sha256() {
	if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1"
	elif command -v shasum >/dev/null 2>&1; then shasum -a 256 "$1"
	else fail "needs sha256sum or shasum"
	fi
}

case " $built " in
*" $os/$arch "*)
	asset="$name-$os-$arch"
	base="https://github.com/$repo/releases/download/$tag"
	curl -fsSL -o "$tmp/$name" "$base/$asset" || fail "couldn't download $asset of $tag"
	curl -fsSL -o "$tmp/checksums.txt" "$base/checksums.txt" || fail "couldn't download checksums.txt of $tag"
	want=""
	while read -r digest file extra; do
		[ "$file" = "$asset" ] || continue
		[ -z "$want" ] && [ -z "$extra" ] || fail "checksums.txt lists $asset twice"
		[ "${#digest}" -eq 64 ] || fail "bad checksum for $asset"
		case "$digest" in *[!0-9a-f]*) fail "bad checksum for $asset" ;; esac
		want=$digest
	done <"$tmp/checksums.txt"
	[ -n "$want" ] || fail "checksums.txt has no $asset"
	got=$(sha256 "$tmp/$name")
	[ "${got%% *}" = "$want" ] || fail "$asset doesn't match checksums.txt; nothing was installed"
	if [ "$verify" = 1 ]; then
		# The manifest binds the attested digest to this platform's asset name.
		ref="refs/tags/$tag"
		for file in checksums.txt "$name"; do
			gh attestation verify "$tmp/$file" --hostname github.com --repo "$repo" \
				--cert-identity "https://github.com/$repo/.github/workflows/release.yml@$ref" \
				--source-ref "$ref" --deny-self-hosted-runners ||
				fail "couldn't verify build provenance for $file of $tag"
		done
	fi
	;;
*)
	[ "$verify" = 0 ] || fail "no attested binary for $os/$arch; refusing to build from source"
	command -v go >/dev/null 2>&1 || fail "no $name binary for $os/$arch: install Go to build it from source"
	curl -fsSL -o "$tmp/source.tar.gz" "https://github.com/$repo/archive/refs/tags/$tag.tar.gz" ||
		fail "couldn't download the source of $tag"
	mkdir "$tmp/source"
	tar -xzf "$tmp/source.tar.gz" -C "$tmp/source" --strip-components=1
	(cd "$tmp/source" && CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=$tag" -o "$tmp/$name" "$pkg")
	;;
esac

mkdir -p "$dir"
install -m 0755 "$tmp/$name" "$dir/$name"
echo "installed $dir/$name ($tag)"
case ":$PATH:" in *:"$dir":*) ;; *) echo "note: $dir isn't on your PATH" >&2 ;; esac
