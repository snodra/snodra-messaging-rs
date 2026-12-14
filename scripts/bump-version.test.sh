#!/bin/sh
# Tests for bump-version.sh against copies of this repository's files: sh scripts/bump-version.test.sh
set -u
root=$(cd "$(dirname "$0")/.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
failed=0

fail() {
  echo "FAIL $*"
  failed=1
}

# The published crates: the core and every add-on.
crates=snodra-messaging
for m in "$root"/crates/*/Cargo.toml; do
  crates="$crates $(awk '/^\[/ { p = ($0 == "[package]") } p && /^name = "/ { gsub(/^name = "|"$/, ""); print; exit }' "$m")"
done
ncrates=$(echo $crates | wc -w | tr -d ' ')

mkdir -p "$work/scripts" "$work/crates"
cp "$root/Cargo.toml" "$root/Cargo.lock" "$root/README.md" "$work/"
cp "$root/scripts/bump-version.sh" "$work/scripts/"
for d in "$root"/crates/*/; do
  d=${d%/}
  mkdir "$work/crates/${d##*/}"
  cp "$d/Cargo.toml" "$d/README.md" "$work/crates/${d##*/}/"
done
cd "$work" || exit 1

if sh scripts/bump-version.sh 9.8.7; then echo "ok   it runs"; else fail "it runs"; fi

ws=$(awk '/^\[/ { p = ($0 == "[workspace.package]") } p && /^version = / { print; exit }' Cargo.toml)
[ "$ws" = 'version = "9.8.7"' ] && echo "ok   the workspace version" || fail "the workspace version: $ws"

dep=$(awk '/^\[/ { p = ($0 == "[workspace.dependencies]") } p && /^snodra-messaging = / { print; exit }' Cargo.toml)
[ "$dep" = 'snodra-messaging = { path = ".", version = "9.8.7" }' ] && echo "ok   the core dependency" \
  || fail "the core dependency: $dep"

dep=$(awk '/^\[/ { p = ($0 == "[workspace.dependencies]") } p && /^snodra-messaging-macros = / { print; exit }' Cargo.toml)
[ "$dep" = 'snodra-messaging-macros = { path = "crates/snodra-messaging-macros", version = "9.8.7" }' ] \
  && echo "ok   the derive crate dependency" || fail "the derive crate dependency: $dep"

# Every published crate inherits the workspace version, so no crate manifest carries its own.
for m in Cargo.toml crates/*/Cargo.toml; do
  pkg=$(awk '/^\[/ { p = ($0 == "[package]") } p && /^version/ { print; exit }' "$m")
  [ "$pkg" = 'version.workspace = true' ] && echo "ok   $m inherits the version" || fail "$m: $pkg"
done
# And the add-ons name the core through the workspace, never with a version of their own.
for m in crates/*/Cargo.toml; do
  # The macro crate's tests run against the core by path, without a version, as a dev-dependency:
  # cargo leaves that out of the published manifest, so the cycle never reaches the registry.
  if grep -E '^snodra-messaging = ' "$m" | grep -v 'workspace = true' | grep -v '{ path = "\.\./\.\." }' | grep -q .; then
    fail "$m names the core without the workspace"
  else
    echo "ok   $m names the core through the workspace"
  fi
done
[ "$ncrates" -ge 5 ] && echo "ok   $ncrates published crates" || fail "only $ncrates published crates: $crates"

for c in $crates; do
  lock=$(awk -v n="name = \"$c\"" 'prev == n { print; exit } { prev = $0 }' Cargo.lock)
  [ "$lock" = 'version = "9.8.7"' ] && echo "ok   Cargo.lock $c" || fail "Cargo.lock $c: $lock"
done

# Every README's install lines name the new minor, and none names another version.
for r in README.md crates/*/README.md; do
  n=$(grep -cE '^snodra-messaging[a-z-]* *= "9\.8"' "$r")
  other=$(grep -E '^snodra-messaging[a-z-]* *= ' "$r" | grep -vcE '= "9\.8"')
  [ "$n" -ge 1 ] && [ "$other" -eq 0 ] && echo "ok   $r install lines" || fail "$r install lines ($n new, $other other)"
done

# Only those lines change: three in Cargo.toml, one per published crate in Cargo.lock, the README's
# install lines, none in the crate manifests.
changed() { diff "$root/$1" "$1" | grep -c '^>'; }
[ "$(changed Cargo.toml)" -eq 3 ] && echo "ok   three lines in Cargo.toml" || fail "$(changed Cargo.toml) lines changed in Cargo.toml"
[ "$(changed Cargo.lock)" -eq "$ncrates" ] && echo "ok   $ncrates lines in Cargo.lock" || fail "$(changed Cargo.lock) lines changed in Cargo.lock"
for r in README.md crates/*/README.md; do
  readme=$(grep -cE '^snodra-messaging[a-z-]* *= "[0-9]+\.[0-9]+"' "$root/$r")
  [ "$(changed "$r")" -eq "$readme" ] && echo "ok   $readme lines in $r" || fail "$(changed "$r") lines changed in $r"
done
for m in crates/*/Cargo.toml; do
  diff -q "$root/$m" "$m" >/dev/null && echo "ok   $m unchanged" || fail "$m changed"
done

# A patch leaves the READMEs' minor as it is, and still succeeds.
for r in README.md crates/*/README.md; do cp "$r" "$r.before"; done
if sh scripts/bump-version.sh 9.8.8; then echo "ok   a patch runs"; else fail "a patch runs"; fi
for r in README.md crates/*/README.md; do
  diff -q "$r.before" "$r" >/dev/null && echo "ok   a patch keeps $r" || fail "a patch changed $r"
  rm -f "$r.before"
done

# A failed bump writes nothing: not the files rewritten before the failure, and no temporary file.
snapshot() { cat Cargo.toml Cargo.lock README.md crates/*/README.md | cksum; }
cp crates/snodra-messaging-mongo/README.md mongo.readme.good
grep -vE '^snodra-messaging[a-z-]* *= ' mongo.readme.good >crates/snodra-messaging-mongo/README.md
before=$(snapshot)
if sh scripts/bump-version.sh 9.9.0 2>/dev/null; then
  fail "a crate README without an install line fails"
else
  echo "ok   a crate README without an install line fails"
fi
[ "$(snapshot)" = "$before" ] && echo "ok   a failed bump writes nothing" || fail "a failed bump changed files"
left=$(find . -name '*.tmp' -o -name '*.next' | head -1)
[ -z "$left" ] && echo "ok   a failed bump leaves no temporary file" || fail "a failed bump left $left"
cp mongo.readme.good crates/snodra-messaging-mongo/README.md

# A git dependency (or any other form) in a README's install lines fails the bump.
cp README.md README.good
printf 'snodra-messaging-sqlx = { git = "https://github.com/snodra/snodra-messaging-rs" }\n' >>README.md
if sh scripts/bump-version.sh 9.9.0 2>/dev/null; then fail "an install line without a minor fails"; else echo "ok   an install line without a minor fails"; fi
cp README.good README.md

# A file without the expected line fails the bump.
cp Cargo.lock Cargo.lock.good
grep -v '^name = "snodra-messaging-mongo"$' Cargo.lock.good >Cargo.lock
if sh scripts/bump-version.sh 9.9.0 2>/dev/null; then fail "a crate missing from the lock fails"; else echo "ok   a crate missing from the lock fails"; fi
cp Cargo.lock.good Cargo.lock

sed 's/^snodra-messaging = { path = "\.", version = "[^"]*" }$/snodra-messaging = { path = "." }/' Cargo.toml >Cargo.toml.new
mv Cargo.toml.new Cargo.toml
if sh scripts/bump-version.sh 9.9.0 2>/dev/null; then fail "a core dependency without a version fails"; else echo "ok   a core dependency without a version fails"; fi

printf '[package]\nname = "x"\nversion = "1.0.0"\n' >Cargo.toml
if sh scripts/bump-version.sh 9.9.0 2>/dev/null; then fail "a missing workspace version fails"; else echo "ok   a missing workspace version fails"; fi

# Only N.N.N is a version; nothing is written for anything else.
cp Cargo.lock.good Cargo.lock
printf '[workspace.package]\nversion = "1.0.0"\n' >Cargo.toml
for bad in 1.x 0.7 1..2 . 0.07.0 1.2.3.4 '' '1.2.3
4.5.6'; do
  if sh scripts/bump-version.sh "$bad" 2>/dev/null; then
    fail "the version '$bad' is refused"
  elif grep -q '1\.0\.0' Cargo.toml; then
    echo "ok   the version '$bad' is refused"
  else
    fail "the version '$bad' changed Cargo.toml"
  fi
done

exit $failed
