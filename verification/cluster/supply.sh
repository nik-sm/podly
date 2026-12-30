# Sourced by ../check.sh in its disposable work directory.

# Jobs that feed each other. The real server must make exactly these transitions.
supply() {
    run_tlc Supply Spec "$6" "$7" "CONSTANTS Count = $1 Workers = $2 Moves = $3 Files = $4 Fault = \"$5\""
}
same() {
    supply "$2" "$3" "$4" "$5" none 'INVARIANT Safe
PROPERTY Fresh' 0
    python3 graph.py graph.dot state needs heir place on fed members void files old unseen | LC_ALL=C sort -u > lines
    rm graph.dot
    says "$1: $(found), $(($(wc -l < lines))) transitions, $(sha256sum < lines | cut -c 1-32)"
}
dump='-dump dot graph'
same small 2 '{1}' '{"remove","lose"}' TRUE
same plain 4 '{1}' '{}' FALSE
same workers 3 '{1,2}' '{"remove"}' FALSE
same files 3 '{1}' '{"remove","clean"}' TRUE
same lost 3 '{1}' '{"remove","lose"}' FALSE
dump=
supply 3 '{1}' '{}' FALSE early 'INVARIANT Safe' 12
supply 3 '{1}' '{}' FALSE loop 'INVARIANT Safe' 12
supply 3 '{1}' '{"remove"}' FALSE stuck 'INVARIANT Safe' 12
supply 3 '{1}' '{"clean"}' TRUE undelivered 'INVARIANT Safe' 12
supply 3 '{1}' '{"clean"}' TRUE unprotected 'INVARIANT Safe' 12
supply 3 '{1,2}' '{"remove"}' FALSE void 'PROPERTY Fresh' 13
supply 3 '{1}' '{"lose"}' FALSE adopt 'PROPERTY Fresh' 13
