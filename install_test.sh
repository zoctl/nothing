#!/bin/sh
# Offline installer fixtures. Keep real curl, gh and go off the installer's PATH.
set -eu
installer=$(dirname "$0")/install.sh
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' 0
tools=$tmp/tools
export NOTHING_INSTALL_DIR="$tmp/bin" NOTHING_VERSION=v1.2.3
unset NOTHING_VERIFY_ATTESTATION TEST_DATA TEST_ARCH TEST_REJECT
mkdir "$tools"
for cmd in mktemp rm tr mkdir install; do
	ln -s "$(command -v "$cmd")" "$tools/$cmd"
done
hash=$(command -v sha256sum || command -v shasum)
ln -s "$hash" "$tools/${hash##*/}"
cat >"$tools/uname" <<'EOF'
#!/bin/sh
case "$1" in -s) echo Linux ;; -m) echo "${TEST_ARCH:-x86_64}" ;; esac
EOF
cat >"$tools/curl" <<'EOF'
#!/bin/sh
set -eu
base=https://github.com/zoctl/nothing/releases
case "$4" in
-w) echo "$base/tag/v2.0.0" ;;
"$base/download/${NOTHING_VERSION:-v2.0.0}/nothing-linux-amd64") printf %s "${TEST_DATA:-abc}" >"$3" ;;
"$base/download/${NOTHING_VERSION:-v2.0.0}/checksums.txt")
	echo 'ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad  nothing-linux-amd64' >"$3" ;;
*) exit 1 ;;
esac
EOF
chmod +x "$tools/uname" "$tools/curl"

run() { env PATH="$tools" "$@" /bin/sh "$installer"; }
reject() {
	expected=$1
	shift
	if output=$(run "$@" 2>&1); then
		echo "expected failure: $expected" >&2
		exit 1
	fi
	case "$output" in *"$expected"*) ;; *) echo "$output" >&2; exit 1 ;; esac
	[ "$(cat "$NOTHING_INSTALL_DIR/nothing")" = old ]
}

# Default installs need no gh. Failed upgrades must leave the old binary alone.
run
[ "$(cat "$NOTHING_INSTALL_DIR/nothing")" = abc ]
echo old >"$NOTHING_INSTALL_DIR/nothing"
reject "doesn't match checksums.txt" TEST_DATA=changed
reject 'must be 0 or 1' NOTHING_VERIFY_ATTESTATION=yes
reject 'must be 0 or 1' NOTHING_VERIFY_ATTESTATION=
export NOTHING_VERIFY_ATTESTATION=1
reject 'needs gh'

cat >"$tools/gh" <<'EOF'
#!/bin/sh
set -eu
[ "$1 $2" = 'attestation verify' ] && [ -f "$3" ] || exit 1
file=${3##*/}
shift 3
ref=refs/tags/${NOTHING_VERSION:-v2.0.0}
identity=https://github.com/zoctl/nothing/.github/workflows/release.yml@$ref
[ "$*" = "--hostname github.com --repo zoctl/nothing --cert-identity $identity --source-ref $ref --deny-self-hosted-runners" ]
[ "$file" != "${TEST_REJECT:-}" ]
EOF
chmod +x "$tools/gh"
reject 'refusing to build from source' TEST_ARCH=riscv64
reject "doesn't match checksums.txt" TEST_DATA=changed
reject 'provenance for checksums.txt of v1.2.3' TEST_REJECT=checksums.txt
reject 'provenance for nothing of v1.2.3' TEST_REJECT=nothing
run
[ "$(cat "$NOTHING_INSTALL_DIR/nothing")" = abc ]
echo old >"$NOTHING_INSTALL_DIR/nothing"
unset NOTHING_VERSION
run
[ "$(cat "$NOTHING_INSTALL_DIR/nothing")" = abc ]
