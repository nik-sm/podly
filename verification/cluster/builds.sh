#!/usr/bin/env bash
# Run in the development sandbox. Use a copy of the game checkout and a local
# compiler image with Rust, C++, Make and an offline Cargo cache in /opt/cargo.
set -euo pipefail
bin=$(realpath "$1")
game=$(realpath "$2")
image=$3
root=$(mktemp -d)
server=
worker=
cleanup() {
    if [[ -n "$worker" ]]; then kill "$worker" 2>/dev/null || true; wait "$worker" || true; fi
    if [[ -n "$server" ]]; then kill "$server" 2>/dev/null || true; wait "$server" || true; fi
    rm -rf -- "$root"
}
trap cleanup EXIT
cd "$root"
unset PODLY_CLUSTER_DIR
export PODLY_STATE_DIR="$root/state" PODLY_CONFIG_DIR="$root/config"
cluster() { "$bin" cluster "$@"; }
"$bin" cluster init --image "$image" --listen 127.0.0.1:0 >server.log 2>&1 &
server=$!
for i in {1..100}; do cluster status &>/dev/null && break; sleep .1; done
cluster invite | "$bin" cluster join --name oak --no-start
start() {
    "$bin" worker start --no-enforce-resource-limits --cpus 20 --ram-gb 40 >worker.log 2>&1 &
    worker=$!
    for i in {1..100}; do cluster workers | grep -q online && return; sleep .1; done
    cat worker.log
    exit 1
}
start
git clone --quiet --local --no-hardlinks "$game" tree
cat >tree/build <<'BUILD'
#!/bin/bash
set -euo pipefail
cd worktree
echo "$PODLY_INCREMENTAL"
export CARGO_HOME="$PWD/.build-home"
if [[ ! -d "$CARGO_HOME" ]]; then cp -r /opt/cargo "$CARGO_HOME"; fi
time cargo --config 'profile.dev.package."*".opt-level=0' build --locked --offline -j"$PODLY_CPUS"
TEST_BUILD=1 target/debug/spell-forest >../output/proof
BUILD
chmod +x tree/build
src=tree/crates/spell-forest/src/main.rs
cp "$src" template
marker=tree/crates/spell-forest/src/marker
submit() {
    printf '%s' "$1" >"$marker"
    sed '/pub fn main() {/a\    if std::env::var_os("TEST_BUILD").is_some() { println!("{}", include_str!("marker")); return; }' template >"$src"
    cluster submit --cpus 18 --ram-gb 38 --worktree tree --incremental game --cmd ./worktree/build
}
proof() {
    if ! cluster collect "$1" "$1"; then cluster logs "$1" --stderr --tail 15; exit 1; fi
    echo "$2   $((SECONDS-began)) s   $(cluster logs "$1" --tail 1)   $(cat "$1/proof")"
    test "$(cat "$1/proof")" = "$2"
    test "$(cluster logs "$1" --tail 1)" = "$3"
}
began=$SECONDS
cold=$(submit cold)
# Run a different language and an unrelated worktree while the game compiles.
git init --quiet cpp
printf 'app: source.cpp\n\tg++ -o $@ $<\n' >cpp/Makefile
for v in 1 2; do
    printf '#include <cstdio>\nint main(){ puts("%s"); }\n' "$v" >cpp/source.cpp
    j=$(cluster submit --worktree cpp --incremental game --ram-gb 2 --cmd 'cd worktree; make; ./app >../output/proof; echo "$PODLY_INCREMENTAL"')
    expected=fresh
    if [[ $v == 2 ]]; then expected=reused; fi
    proof "$j" "$v" "$expected"
done
proof "$cold" cold fresh
began=$SECONDS
a=$(submit edit-A)
b=$(submit edit-B)
proof "$a" edit-A reused
proof "$b" edit-B reused
"$bin" worker stop --drain --wait
wait "$worker"
start
began=$SECONDS
mv "$marker" "$marker-moved"
sed -i 's/"marker"/"marker-moved"/' "$src"
printf 'renamed' >"$marker-moved"
renamed=$(cluster submit --force --cpus 18 --ram-gb 38 --worktree tree --incremental game --cmd 'test ! -e worktree/crates/spell-forest/src/marker; ./worktree/build')
proof "$renamed" renamed reused
rm "$marker-moved"
sed -i 's/include_str!("marker-moved")/"deleted"/' "$src"
deleted=$(cluster submit --force --cpus 18 --ram-gb 38 --worktree tree --incremental game --cmd 'test ! -e worktree/crates/spell-forest/src/marker-moved; ./worktree/build')
proof "$deleted" deleted reused
cluster workers --json
