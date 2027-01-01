#!/bin/sh
# Run from a disposable directory, including all TLC metadata and traces.
set -eu
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
root=$(dirname "$0")
cp "$root"/cluster/*.tla "$root"/cluster/cluster.sh "$root"/cluster/supply.sh "$root"/cluster/others.sh "$root"/cluster/graph.py "$root"/cluster/states.txt "$work"
cd "$work"

curl -fsSL -o jre.tar.gz \
    https://github.com/adoptium/temurin21-binaries/releases/download/jdk-21.0.13.1%2B2/OpenJDK21U-jre_x64_linux_hotspot_21.0.13.1_2.tar.gz
curl -fsSL -o tla2tools.jar \
    https://github.com/tlaplus/tlaplus/releases/download/v1.7.4/tla2tools.jar
sha256sum -c <<'SHA256'
18f44fab9065217f3ba61d0eef8a7b5f3c3713aa7293001b0d4ac10ede3850f0  jre.tar.gz
936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88  tla2tools.jar
SHA256
mkdir jre
tar -xf jre.tar.gz -C jre --strip-components=1
jre/bin/java -version

run_tlc() {
    module=$1 spec=$2 property=$3 expected=$4 constants=${5:-}
    printf '\n%s %s %s %s (expect exit %s)\n' "$module" "$constants" "$spec" "$property" "$expected"
    cat > "$module.cfg" <<CFG
$constants
SPECIFICATION $spec
CHECK_DEADLOCK FALSE
$property
CFG
    # TLC's default directory names can collide between runs in the same second.
    states=$(mktemp -d ./states.XXXXXX)
    status=0
    ../jre/bin/java -Djava.io.tmpdir="$PWD" -XX:+UseParallelGC -Xmx128m -jar ../tla2tools.jar \
        -workers "${workers:-1}" -metadir "$states" -difftrace ${dump:-} "$module.tla" > log 2>&1 || status=$?

    case "$expected" in
        0)  message="Model checking completed. No error has been found." ;;
        12) message="Error: Invariant ${property#INVARIANT } is violated." ;;
        13) if [ "$spec" = Fair ]; then
                message="Error: Temporal properties were violated."
            else
                message="Error: Action property ${property#PROPERTY } is violated."
            fi ;;
    esac
    if [ "$status" != "$expected" ] || ! grep -Fxq "$message" log; then
        cat log >&2
        echo "Expected TLC exit $expected and '$message', got exit $status" >&2
        exit 1
    fi
    if [ "$status" = 0 ]; then
        grep '^[0-9].*states generated, .* distinct states found, 0 states left on queue\.' log
    else
        # Retain continuation lines of record-valued states and cycle edges.
        sed -n '/^Error:/,/^\(Finished checking\|[0-9].* states generated,\)/p' log
    fi
}

# The Rust tests read the same lines and must find as much, or exactly the same.
says() {
    grep -Fxq "$1" states.txt || { echo "states.txt does not say $1" >&2; exit 1; }
}
found() {
    sed -n 's/^[0-9]* states generated, \([0-9]*\) distinct states found, 0 states left on queue\.$/\1 states/p' log
}

# Each part has its own folder, so they can run side by side.
for part in cluster supply others; do
    mkdir "$part"
    cp ./*.tla ./*.sh graph.py states.txt "$part"
    (cd "$part" && . "./$part.sh") > "$part.log" 2>&1 &
    eval "$part=$!"
done
result=0
for part in cluster supply others; do
    eval "wait \$$part" || { result=1; echo "$part failed" >&2; }
    cat "$part.log"
done
exit "$result"
