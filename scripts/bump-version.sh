#!/bin/sh
# Writes a version into every file of this repository that carries it. Run from the repository root:
#
#   scripts/bump-version.sh 0.7.0
#
# Every published crate has the same version: the core and each add-on under crates/. The
# examples keep their own version and are never published.
#
# README.md and crates/*/README.md: every `snodra-messaging… = "X.Y"` install line names the new
# minor (tests/readme.rs checks them against the workspace version). Each README must have at
# least one, and no `snodra-messaging… =` line may be of another form (a git dependency, an exact
# version, a table).
#
# Fails, changing nothing, when a file no longer has the line it expects, so a moved version is
# caught by the tests (scripts/bump-version.test.sh) and not by a release: every file is prepared
# as FILE.next first, and the prepared files are written together at the end.
set -eu

core=snodra-messaging

version=${1:-}
# Strictly N.N.N without leading zeros, as next-version.sh computes it.
if ! printf '%s\n' "$version" | grep -Eqx '(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)' \
  || [ "$(printf '%s\n' "$version" | wc -l)" -ne 1 ]; then
  echo "usage: $0 X.Y.Z" >&2
  exit 2
fi
minor=${version%.*}

readmes="README.md"
for readme in crates/*/README.md; do
  [ -f "$readme" ] && readmes="$readmes $readme"
done

# A failure leaves files prepared, or half-written: they go too, so a failed run writes nothing.
prepared=""
cleanup() {
  for f in Cargo.toml Cargo.lock $readmes; do rm -f "$f.next" "$f.tmp"; done
}
trap cleanup EXIT
cleanup # a killed run's leftovers are never read as input

# rewrite FILE AWK-PROGRAM [NAME]: FILE.next carries the program's changes (several rewrites of
# one file build on each other); the program sets done=1 when it replaced the version.
rewrite() {
  from=$1
  [ -f "$1.next" ] && from=$1.next
  if awk -v v="$version" -v minor="$minor" -v core="${3:-$core}" -v name="${3:-}" \
    "$2"' END { exit !done }' "$from" >"$1.tmp"; then
    mv "$1.tmp" "$1.next"
    case " $prepared " in *" $1 "*) ;; *) prepared="$prepared $1" ;; esac
  else
    echo "bump-version: no version to replace in $1${3:+ for $3}" >&2
    exit 1
  fi
}

# The workspace version, which every published crate inherits (version.workspace = true).
rewrite Cargo.toml '
  /^\[/ { ws = ($0 == "[workspace.package]") }
  ws && !done && /^version = "/ { $0 = "version = \"" v "\""; done = 1 }
  { print }'

# The add-ons depend on the core through the workspace dependency, and the core on the derive crate
# the same way, at the same version.
for dep in "$core" "$core-macros"; do
  rewrite Cargo.toml '
  /^\[/ { deps = ($0 == "[workspace.dependencies]") }
  deps && !done && index($0, core " = {") == 1 && sub(/version = "[^"]*"/, "version = \"" v "\"") { done = 1 }
  { print }' "$dep"
done

# The lock file entry of every published crate (the release publishes with --locked).
crates=$core
for manifest in crates/*/Cargo.toml; do
  name=$(awk '/^\[/ { p = ($0 == "[package]") } p && /^name = "/ { gsub(/^name = "|"$/, ""); print; exit }' "$manifest")
  [ -n "$name" ] || { echo "bump-version: no package name in $manifest" >&2; exit 1; }
  crates="$crates $name"
done
for name in $crates; do
  rewrite Cargo.lock '
    prev == "name = \"" name "\"" && /^version = "/ { $0 = "version = \"" v "\""; done = 1 }
    { print; prev = $0 }' "$name"
done

# The READMEs' install lines name the minor ("0.7"): a patch leaves them as they are. A README
# without one, or with a `snodra-messaging… =` line of another form, fails the bump.
for readme in $readmes; do
  rewrite "$readme" '
    /^snodra-messaging[a-z-]* *= / {
      if (sub(/^snodra-messaging[a-z-]* *= "[0-9]+\.[0-9]+"/, "&") == 0) { bad = 1 }
      else { sub(/"[0-9]+\.[0-9]+"/, "\"" minor "\""); lines = lines + 1 }
    }
    { print }
    END { done = (lines > 0 && !bad) }'
done

for f in $prepared; do mv "$f.next" "$f"; done
