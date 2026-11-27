#!/usr/bin/env bash
# Self-test with sleep jobs on a scratch ledger; never touches the real ledger. About a minute.
#   selftest.sh        exit code = number of failed checks
set -u
H=$(dirname "$(readlink -f "$0")"); R=$H/run.sh
T=$(mktemp -d "${TMPDIR:-/tmp}/runner-selftest.XXXXXX")
export RUN_DIR=$T/ledger RUN_POOL=12 RUN_GROUP=team RUN_REPO=example/example
export RUN_SCRIPT_DIRS=/watched/ RUN_USER_DIR=$T/mine RUN_WRAPPED=$T/bin2/toolbin
unset RUN_WHO RUN_GRANT RUN_THREADS JOBS LP_NUM_THREADS RUN_WAIT_MAX
KIDS=()
cleanup() { for p in "${KIDS[@]}"; do kill "$p" 2>/dev/null; done; wait 2>/dev/null; rm -rf "$T"; }
trap cleanup EXIT
fails=0
ok() { if eval "$2"; then echo "PASS $1"; else echo "FAIL $1   [$2]"; fails=$((fails + 1)); fi; }
q() { "$R" status --json | python3 -I -c "import json,sys; d=json.load(sys.stdin); print($1)"; }
until_q() { for _ in $(seq 100); do [ "$(q "$1")" = "$2" ] && return 0; sleep 0.1; done; echo "  timed out: $1 != $2"; return 1; }
bg() { "$R" "$@" & KIDS+=($!); }
drain() { wait "${KIDS[@]}" 2>/dev/null; KIDS=(); }
P=$(q 'd["total"]')

echo "== FIFO: $P x 1t running, then 6t, then 1t"
for i in $(seq $P); do bg --threads 1 --who one$i -- sleep $((2 + i / 2)); done
ok "pool full" 'until_q "d[\"free\"]" 0'
bg --threads 6 --who big -- sh -c "date +%s.%N > $T/big; sleep 1" 2>/dev/null
until_q 'len(d["queue"])' 1
bg --threads 1 --who small -- sh -c "date +%s.%N > $T/small" 2>"$T/small.err"
ok "both wait, in order" 'until_q "[w[\"who\"] for w in d[\"queue\"]]" "['"'"'big'"'"', '"'"'small'"'"']"'
"$R" status > "$T/status"; cat "$T/status"
ok "status shows running and waiting" 'grep -q "^run .*one1 " "$T/status" && grep -q "^wait#1 .*big .*6t" "$T/status" && grep -q "^wait#2 .*small" "$T/status"'
sleep 2.5   # some one-thread jobs have ended, fewer than 6
ok "no timeout, no backfill: 1t waits while threads are free" '[ "$(q "d[\"free\"] > 0")" = True ] && [ ! -e "$T/small" ]'
drain
ok "6t started before 1t" 'awk -v a="$(cat $T/big)" -v b="$(cat $T/small)" "BEGIN{exit !(a<b)}"'
ok "waiter printed a progress line" 'grep -q "waiting, place 2" "$T/small.err"'

echo "== granted line"
bg --threads 12 --who hold -- sleep 1.5 2>/dev/null; until_q 'd["free"]' 0
"$R" --threads 2 --who queued -- sh -c 'echo CMD >&2; exit 3' 2>"$T/granted"; rc=$?; drain
ok "waiting, then granted once, before the command's output, then done" '[ $rc = 3 ] && [ "$(sed "s/, place.*//" "$T/granted" | tr "\n" "|")" = "run.sh: waiting|run.sh: granted 2 threads, starting queued|CMD|run.sh: done queued, exit 3|" ]'

echo "== --prio merge"
bg --threads 12 --who hold -- sleep 2
until_q 'd["free"]' 0
bg --threads 12 --who normal -- sh -c "echo normal >> $T/order" 2>/dev/null; until_q 'len(d["queue"])' 1
bg --threads 12 --who m1 --prio merge -- sh -c "echo m1 >> $T/order" 2>/dev/null; until_q 'len(d["queue"])' 2
bg --threads 12 --who m2 --prio merge -- sh -c "echo m2 >> $T/order" 2>/dev/null; until_q 'len(d["queue"])' 3
drain
ok "merge runs jump the queue, FIFO among themselves" '[ "$(tr "\n" " " < $T/order)" = "m1 m2 normal " ]'

echo "== --prio high"
: > "$T/order"
mkdir -p "$RUN_DIR"; rm -f "$RUN_DIR"/prio-*
orc() { RUN_WHO=orchestrator "$R" prio "$@" > "$T/prio.out" 2>&1; }
refused() { "$R" --threads 1 --who "$1" --prio high -- touch "$T/ran" 2>"$T/refused"; [ $? = 2 ] && [ ! -e "$T/ran" ] && grep -q "not allowed for --who '$1'" "$T/refused"; }
ok "high refused with no prio-high file" 'refused H1'
ok "prio list starts empty" '[ "$("$R" prio list)" = nobody ]'
ok "add two" 'orc add H1 --for 1h --why "first one" && orc add H2 --for 90m --why second'
ok "high refused for a who not listed, a part of a listed one included" 'refused N && refused H && refused H12'
ok "high allowed for a listed who" '"$R" --threads 1 --who H2 --prio high -- true 2>/dev/null'
bg --threads $P --who hold -- sleep 5; until_q 'd["free"]' 0
i=0
for j in N: H1:high M1:merge H2:high M2:merge; do
  w=${j%:*}; pr=${j#*:}; i=$((i+1))
  bg --threads $P ${pr:+--prio $pr} --who $w -- sh -c "echo $w >> $T/order" 2>/dev/null; until_q 'len(d["queue"])' $i
done
"$R" status > "$T/status"; "$R" top --once > "$T/top" 2>/dev/null
ok "high marked in status, top and json" '[ "$(grep -cE "^wait#. +H. \[high\]" "$T/status")" = 2 ] && [ "$(grep -cE "^ . H. .*\[high\] " "$T/top")" = 2 ] && [ "$(q "[w[\"who\"] for w in d[\"queue\"] if w[\"high\"]]")" = "['"'"'H1'"'"', '"'"'H2'"'"']" ]'
drain
ok "merge, then high, then normal, FIFO in each" '[ "$(tr "\n" " " < $T/order)" = "M1 M2 H1 H2 N " ]'
"$R" --threads 1 --who x --prio urgent -- true 2>/dev/null; ok "unknown --prio refused" '[ $? = 2 ]'

echo "== prio list commands"
sum_ok() { [ "$(sha256sum < "$RUN_DIR/prio-high" | cut -d' ' -f1)" = "$(cat "$RUN_DIR/prio-high.sum")" ]; }
high() { "$R" --threads 1 --who "$1" --prio high -- true 2>"$T/refused"; }
"$R" prio list > "$T/list"; "$R" status > "$T/status"; "$R" top --once > "$T/top" 2>/dev/null
ok "list, status and top show entries, expiry and the last log line" 'for f in list status top; do grep -qE "^high: H1  until [0-9-]{10} [0-9:]{5} \((59|60)m" "$T/$f" && grep -qE "^high: H2  " "$T/$f" && grep -qE "^last: .*  add  H2  until .*  by orchestrator  second$" "$T/$f" || exit 1; done'
ok "one log line per change, sum matches" '[ "$(wc -l < "$RUN_DIR/prio-log")" = 2 ] && sum_ok'
ok "add again replaces" 'orc add H1 --for 2h --why longer && [ "$("$R" prio list | grep -c "^high: H1 ")" = 1 ]'
ok "drop" 'orc drop H1 --why done && ! high H1 && high H2 && grep -q "  drop  H1  .*  done$" "$RUN_DIR/prio-log" && sum_ok'
cp "$RUN_DIR/prio-high" "$T/before"; n=$(wc -l < "$RUN_DIR/prio-log")
deny() { "$@" </dev/null >/dev/null 2>&1; [ $? = 2 ]; }
ok "add and drop refused without RUN_WHO=orchestrator and a tty" 'deny env -u RUN_WHO "$R" prio add me --for 1h --why x && deny env RUN_WHO=dev "$R" prio add me --for 1h --why x && deny env -u RUN_WHO "$R" prio drop H2 --why x'
ok "bad requests refused" 'for a in "add me --why x" "add me --for 1h" "add me --for 0 --why x" "add me --for 1d --why x" "add me --until-merged x --why x" "add me --for 1h --until-merged 3 --why x" "drop nobody --why x" "drop H2" "frob"; do deny env RUN_WHO=orchestrator "$R" prio $a || { echo "  accepted: $a"; exit 1; }; done'
ok "refused changes leave list and log alone" 'cmp -s "$T/before" "$RUN_DIR/prio-high" && [ "$(wc -l < "$RUN_DIR/prio-log")" = "$n" ]'
ok "allowed from a terminal without RUN_WHO, logged as tty" 'env -u RUN_WHO script -qec "$R prio add term --for 1h --why typed" /dev/null >/dev/null && grep -q "  add  term  .*  by tty  typed$" "$RUN_DIR/prio-log"'
orc add brief --for 0.5s --why short; sleep 0.7
ok "an expired --for entry drops itself" '! high brief && ! "$R" prio list | grep -q "^high: brief"'
ok "the next change prunes it" 'orc drop term --why x && ! grep -q brief "$RUN_DIR/prio-high"'
mkdir -p "$T/ghbin"
ghstub() { rm -f "$RUN_DIR/prio-gh.json"; printf '#!/bin/sh\necho "$*" >> %s/gh.prio\n%s\n' "$T" "$1" > "$T/ghbin/gh"; chmod +x "$T/ghbin/gh"; }
OLDPATH=$PATH; PATH=$T/ghbin:$PATH
export RUN_REPO=
ok "--until-merged refused without RUN_REPO" 'orc add merger --until-merged 41 --why x; [ $? = 2 ] && grep -q "needs RUN_REPO" "$T/prio.out"'
export RUN_REPO=example/example
state() { ghstub "echo '{\"state\":\"$1\"}'"; }
add41() { orc add merger --until-merged 41 --why "until its PR is in"; }
refused41() { cp "$RUN_DIR/prio-high" "$T/before"; add41; [ $? = 2 ] && grep -q "$1" "$T/prio.out" && cmp -s "$T/before" "$RUN_DIR/prio-high"; }
state MERGED; ok "add refused for a merged PR" 'refused41 "PR #41 is MERGED, not OPEN"'
state CLOSED; ok "add refused for a closed PR" 'refused41 "PR #41 is CLOSED"'
ghstub "exit 1"; ok "add refused when gh fails" 'refused41 "gh unreachable; use --for <dur>"'
state OPEN; : > "$T/gh.prio"
ok "open PR: added and high, gh asked once a minute" 'add41 && high merger && high merger && "$R" prio list | grep -qx "high: merger  until #41 merges" && [ "$(wc -l < "$T/gh.prio")" = 1 ] && grep -q "^pr view 41 -R .* --json state$" "$T/gh.prio"'
ghstub "exit 1"
ok "failing gh: entry kept, marked gh?" 'high merger && "$R" prio list | grep -qx "high: merger  until #41 merges  gh?"'
for s in MERGED CLOSED; do
  state OPEN; add41; n=$(grep -c "  expired  " "$RUN_DIR/prio-log"); state $s
  ok "$s PR: entry ends, off the list file, logged expired once" '! high merger && ! high merger && ! "$R" prio list | grep -q "^high: merger" && ! grep -q merger "$RUN_DIR/prio-high" && sum_ok && [ "$(grep -c "  expired  " "$RUN_DIR/prio-log")" = $((n + 1)) ] && grep -q "  expired  merger  until #41 merges  by gh  PR is $s$" "$RUN_DIR/prio-log"'
  state OPEN; ok "after $s it stays gone" '! high merger'
done
state CLOSED; "$R" prio list >/dev/null; state OPEN
ok "a stale answer does not end a fresh add" 'printf "{\"41\": [%s, \"CLOSED\"]}" "$(date +%s)" > "$RUN_DIR/prio-gh.json" && add41 && high merger'
orc drop merger --why x
PATH=$OLDPATH
echo ' ' >> "$RUN_DIR/prio-high"
"$R" status > "$T/status"; "$R" top --once > "$T/top" 2>/dev/null
ok "hand edit: nobody high, status names it, top red" '! high H2 && grep -q TAMPERED "$T/refused" && grep -q "^PRIO LIST TAMPERED" "$T/status" && grep -q "31mPRIO LIST TAMPERED" "$T/top" && [ "$(q "d[\"prio\"]")" = "{'"'"'tampered'"'"': True, '"'"'entries'"'"': []}" ]'
ok "prio add heals it, old entries gone" 'orc add H3 --for 1h --why heal && sum_ok && high H3 && ! high H2 && ! "$R" status | grep -q TAMPERED'
rm "$RUN_DIR/prio-high.sum"
ok "a removed sum is tampering, not a second migration" '! high H3 && "$R" prio list | grep -q TAMPERED'
ok "drop heals too" 'orc drop H3 --why x && sum_ok && [ "$("$R" prio list | head -1 | cut -c1-5)" = "last:" ]'
rm "$RUN_DIR/prio-high"
ok "a removed list is tampering" '"$R" prio list | grep -q TAMPERED'
rm -f "$RUN_DIR"/prio-*; printf 'H1\n' > "$RUN_DIR/prio-high"
ok "a hand-written list with no sum is tampered, never adopted" '! high H1 && "$R" prio list | grep -q TAMPERED'
rm -f "$RUN_DIR"/prio-*

echo "== dead pids"
bg --threads 12 --who doomed -- sleep 30; sup=$!
until_q 'len(d["grants"][0]["pids"]) if d["grants"] else 0' 2
child=$(q 'd["grants"][0]["pids"][1][0]')
kill -9 $sup; wait $sup 2>/dev/null
ok "run.sh killed, command alive: threads stay held" '[ "$(q "d[\"free\"]")" = 0 ]'
kill -9 $child
ok "both dead: next read frees them" 'until_q "d[\"free\"]" 12'
bg --threads 12 --who hold -- sleep 2; until_q 'd["free"]' 0
bg --threads 1 --who ghost -- true 2>/dev/null; g=$!; until_q 'len(d["queue"])' 1
kill -9 $g; wait $g 2>/dev/null
ok "dead waiter dropped" '[ "$(q "len(d[\"queue\"])")" = 0 ]'
drain
printf '{"grants":[{"token":"x","who":"reused","threads":12,"pids":[[%s,1]],"since":0,"cmd":["x"],"log":null,"merge":false}],"queue":[]}' $$ > "$RUN_DIR/ledger.json"
ok "reused pid (other start time) is not the old job" '[ "$(q "d[\"free\"]")" = 12 ]'
bg --threads 3 --who termed -- sleep 30; p=$!; until_q 'len(d["grants"][0]["pids"]) if d["grants"] else 0' 2
kill -TERM $p; wait $p; rc=$?; KIDS=()
ok "TERM is passed on, exit 143, grant freed" '[ $rc = 143 ] && [ "$(q "d[\"free\"]")" = 12 ]'

ok "pool defaults to the core count" '[ "$(RUN_POOL= "$R" status --json | python3 -I -c "import json,sys; print(json.load(sys.stdin)[\"total\"])")" = "$(python3 -I -c "import os; print(os.cpu_count())")" ]'
ok "no repo set: footer says so" 'RUN_REPO= "$R" top --once | grep -q "set RUN_REPO"'

echo "== cap: 20 mixed jobs"
n=0; for t in 1 4 6 2 12 3 1 5 8 1 2 7 1 4 3 12 1 2 6 1; do n=$((n+1)); bg --threads $t --who mix$n -- sleep 0.7 2>/dev/null; done
max=0; samples=0
while :; do
  read -r u left < <(q 'str(sum(g["threads"] for g in d["grants"])) + " " + str(len(d["grants"]) + len(d["queue"]))')
  [ "$u" -gt $max ] && max=$u; samples=$((samples+1))
  alive=0; for p in "${KIDS[@]}"; do kill -0 $p 2>/dev/null && alive=1; done
  [ $alive = 0 ] && break
  [ $samples -gt 600 ] && break
  sleep 0.1
done
bad=0; for p in "${KIDS[@]}"; do wait $p || { echo "  job pid $p exit $?"; bad=$((bad+1)); }; done; KIDS=()
ok "granted sum never over $P (max $max, $samples samples), all 20 ran" '[ $max -le $P ] && [ $max -ge 8 ] && [ $bad = 0 ]'

echo "== backfill"
now() { date +%s.%N; }
bg --threads 4 --who long -- timeout 60 sh -c "sleep 6; date +%s.%N > $T/long.end" 2>/dev/null; until_q 'len(d["grants"])' 1
bg --threads $P --who head --prio merge -- timeout 30 sh -c "date +%s.%N > $T/head.start" 2>/dev/null; until_q 'len(d["queue"])' 1
bg --threads 1 --who slow -- timeout 120 true 2>/dev/null; until_q 'len(d["queue"])' 2
bg --threads 1 --who nolimit -- true 2>/dev/null; until_q 'len(d["queue"])' 3
bg --threads 1 --who quick -- timeout 20 sleep 2 2>/dev/null
ok "a 1t job with timeout 20 starts at once, past the others" 'until_q "[g[\"who\"] for g in d[\"grants\"] if g.get(\"bf\")]" "['"'"'quick'"'"']"'
"$R" status > "$T/status"; "$R" top --once > "$T/top" 2>/dev/null
ok "status and top mark it and show the head start" 'grep -q "^run .*quick \[bf\]" "$T/status" && grep -qE "^head starts within 0m5.s" "$T/status" && grep -qE "^  quick .*\[bf\] " "$T/top" && grep -qE "^QUEUE \(3\) +head starts within" "$T/top"'
sleep 1.5
ok "timeout 120 and no timeout both wait" '[ "$(q "[w[\"who\"] for w in d[\"queue\"]]")" = "['"'"'head'"'"', '"'"'slow'"'"', '"'"'nolimit'"'"']" ]'
drain
ok "head starts when the 60 s job ends (within one poll)" 'awk -v e="$(cat $T/long.end)" -v h="$(cat $T/head.start)" "BEGIN{exit !(h>=e && h-e<2.5)}"'
# the worst case: both run until their timeout kills them
bg --threads 4 --who long -- timeout -k 1 5 sleep 60 2>/dev/null; until_q 'len(d["grants"])' 1; t0=$(now)
bg --threads $P --who head -- sh -c "date +%s.%N > $T/head.start" 2>/dev/null; until_q 'len(d["queue"])' 1
bg --threads 1 --who edge -- timeout 3 sleep 60 2>/dev/null; sleep 5; drain 2>/dev/null
ok "jobs killed at their limits: head within its worst case" 'awk -v a="$t0" -v h="$(cat $T/head.start)" "BEGIN{exit !(h-a<7.5)}"'
# candidates take threads in FIFO order: P-4 free, so P-5 and 1 fit together, 2 in between does not
bg --threads $P --who hold -- sleep 4; until_q 'd["free"]' 0
bg --threads 4 --who long -- timeout 60 sleep 5 2>/dev/null; until_q 'len(d["queue"])' 1
bg --threads $P --who head -- true 2>/dev/null; until_q 'len(d["queue"])' 2
bg --threads $((P - 5)) --who a -- timeout 20 sleep 2 2>/dev/null; until_q 'len(d["queue"])' 3
bg --threads 2 --who b -- timeout 20 sleep 1 2>/dev/null; until_q 'len(d["queue"])' 4
bg --threads 1 --who c -- timeout 20 sleep 2 2>/dev/null
ok "backfill counts earlier candidates: a and c start, b waits" 'until_q "sorted(g[\"who\"] for g in d[\"grants\"])" "['"'"'a'"'"', '"'"'c'"'"', '"'"'long'"'"']"'
drain
bg --threads 4 --who unlimited -- sleep 3; until_q 'len(d["grants"])' 1
bg --threads $P --who head -- true 2>/dev/null; until_q 'len(d["queue"])' 1
bg --threads 1 --who quick -- timeout 1 true 2>/dev/null; sleep 1.5
ok "a running job without a timeout: unknown head start, nothing backfills" '[ "$(q "(len(d[\"queue\"]), d[\"shadow\"])")" = "(2, None)" ] && "$R" status | grep -q "^head start unknown"'
drain
# all but one thread taken, the 4t job ends first, the head wants 4, so 1 thread stays spare
bg --threads 4 --who short4 -- timeout 246 sh -c "sleep 5; date +%s.%N > $T/s.end" 2>/dev/null; until_q 'len(d["grants"])' 1
bg --threads $((P - 5)) --who other -- timeout 600 sleep 9 2>/dev/null; until_q 'len(d["grants"])' 2
rm -f "$T/head.start"
bg --threads 4 --who head -- sh -c "date +%s.%N > $T/head.start; sleep 1" 2>/dev/null; until_q 'len(d["queue"])' 1
bg --threads 1 --who nolimit -- true 2>/dev/null; until_q 'len(d["queue"])' 2
for w in w1 w2 w3; do bg --threads 1 --who $w -- timeout 300 sleep 7 2>/dev/null; sleep 0.3; done; sleep 1
ok "exactly one long 1t job takes the spare thread, the first with a limit" '[ "$(q "[(g[\"who\"], g[\"bf\"]) for g in d[\"grants\"] if g.get(\"bf\")]")" = "[('"'"'w1'"'"', '"'"'+'"'"')]" ] && [ "$(q "[w[\"who\"] for w in d[\"queue\"]]")" = "['"'"'head'"'"', '"'"'nolimit'"'"', '"'"'w2'"'"', '"'"'w3'"'"']" ]'
"$R" status > "$T/status"; "$R" top --once > "$T/top" 2>/dev/null
ok "status and top mark it [bf+]" 'grep -q "^run .*w1 \[bf+\]" "$T/status" && grep -qE "^  w1 .*\[bf\+\] " "$T/top"'
until_q '"head" in [g["who"] for g in d["grants"]]' True
ok "the head starts when the 4t job ends, the spare-thread job still running" '[ "$(q "\"w1\" in [g[\"who\"] for g in d[\"grants\"]]")" = True ] && awk -v e="$(cat $T/s.end)" -v h="$(cat $T/head.start)" "BEGIN{exit !(h>=e && h-e<2.5)}"'
drain
ok "timeout parsing" 'python3 -I - "$H/run.py" <<"PY"
import sys
exec(open(sys.argv[1]).read().replace("\nmain(sys.argv[1:])", ""), g := {"__file__": sys.argv[1]})
cases = {"timeout 60 x": 60, "timeout -k 10 6m x": 370, "nice -n 10 timeout 1h x": 3600, "timeout --kill-after=5s -s INT 90s x": 95,
         "timeout -k5 --preserve-status 10 x": 15, "/usr/bin/timeout 2m x": 120, "x": None, "timeout 0 x": None, "timeout 1d x": None,
         "timeout --foreground 60 x": None, "nice -n 10 x": None, "bash -c timeout": None, "timeout": None, "timeout -k x 5 y": None}
bad = {c: g["budget"](c.split()) for c, want in cases.items() if g["budget"](c.split()) != want}
sys.exit(f"{bad}" if bad else 0)
PY'

echo "== exit codes, refusals, env"
"$R" --threads 1 --who x -- sh -c 'exit 7'; ok "exit code passes through" '[ $? = 7 ]'
"$R" --threads 1 --who x -- sh -c 'kill -9 $$'; ok "killed command gives 137" '[ $? = 137 ]'
"$R" --threads 1 --who x -- /no/such/cmd 2>/dev/null; ok "missing command gives 127, grant freed" '[ $? = 127 ] && [ "$(q "d[\"free\"]")" = $P ]'
"$R" --threads $((P + 1)) --who x -- true 2>/dev/null; ok "over the pool refuses at once" '[ $? = 2 ]'
"$R" --threads 0 --who x -- true 2>/dev/null; ok "0 threads refused" '[ $? = 2 ]'
"$R" --threads 1 -- true 2>/dev/null; ok "--who required" '[ $? = 2 ]'
bg --threads $P --who hold -- sleep 3; until_q 'd["free"]' 0
RUN_WAIT_MAX=1 "$R" --threads 1 --who x -- true 2>/dev/null; ok "gives up with 75, leaves the queue" '[ $? = 75 ] && [ "$(q "len(d[\"queue\"])")" = 0 ]'
drain
"$R" --threads 1 --who x -- "$R" --threads 1 --who y -- true 2>/dev/null; ok "nested run.sh refused" '[ $? = 2 ]'
show='echo $RUN_THREADS $OMP_NUM_THREADS $OPENBLAS_NUM_THREADS $MKL_NUM_THREADS $LP_NUM_THREADS ${JOBS:--}'
split() { "$R" --threads $1 --who x -- sh -c "$show" 2>/dev/null; }
ok "env, 4t: 2 jobs x 2" '[ "$(split 4)" = "4 1 1 1 2 2" ]'
ok "env, 12t: 4 jobs x 3" '[ "$(split 12)" = "12 1 1 1 3 4" ]'
ok "env, 1t, 2t, 8t" '[ "$(split 1)|$(split 2)|$(split 8)" = "1 1 1 1 1 1|2 1 1 1 2 1|8 1 1 1 2 4" ]'
ok "env, caller JOBS=3" '[ "$(JOBS=3 split 12)" = "12 1 1 1 4 3" ]'
ok "env, JOBS over N is cut" '[ "$(JOBS=8 split 2)" = "2 1 1 1 1 2" ]'
ok "env, a caller own LP_NUM_THREADS wins" '[ "$(LP_NUM_THREADS=16 split 6)" = "6 1 1 1 16 3" ]'
# a gate script that starts a ci: the ci, two levels down, must see a split that fits the grant
printf '#!/bin/sh\necho $((JOBS * LP_NUM_THREADS))\n' > "$T/run_tests.sh"; printf '#!/bin/sh\n%s/run_tests.sh\n' "$T" > "$T/gate.sh"; chmod +x "$T/run_tests.sh" "$T/gate.sh"
over=0; for n in $(seq $P); do p=$("$R" --threads $n --who x -- "$T/gate.sh" 2>/dev/null); [ "$p" -ge 1 ] && [ "$p" -le $n ] || over=$((over + 1)); done
ok "ci inside a gate script: JOBS x LP <= N for every N" '[ $over = 0 ]'
echo hi > "$T/job.log"
bg --threads 1 --who logger --log "$T/job.log" -- sleep 2; until_q 'len(d["grants"])' 1
ok "status shows log age" '"$R" status | grep -q "logger .*log 0m0.s ago"'
drain

echo "== --threads all"
bg --threads 1 --who hold -- sleep 2; until_q 'len(d["grants"])' 1
"$R" --threads all --who whole -- sh -c 'echo $RUN_THREADS $JOBS $LP_NUM_THREADS' >"$T/all.out" 2>"$T/all.err" & a=$!; KIDS+=($a)
until_q 'len(d["queue"])' 1
ok "all waits while one thread is taken, asks for the pool" '[ ! -s "$T/all.out" ] && [ "$(q "(d[\"queue\"][0][\"threads\"], d[\"free\"])")" = "($P, $((P - 1)))" ]'
wait $a; rc=$?; drain
ok "all is granted the pool, env split to match" '[ $rc = 0 ] && [ "$(cat $T/all.out)" = "$P 4 $((P / 4))" ] && grep -q "^run.sh: granted $P threads, starting whole" "$T/all.err"'

echo "== hang watchdog"
H1=$T/hang.log; : > "$H1"
# a child, a grandchild in a process group of its own (as under `timeout`), and one that ignores TERM
"$R" --threads 3 --who stuck --log "$H1" --hang 2s -- sh -c "echo \$\$ > $T/p1; timeout 60 sh -c 'echo \$\$ > $T/p2; exec sleep 60' & sh -c 'trap \"\" TERM; echo \$\$ > $T/p3; exec sleep 60' & wait" 2>"$T/hung.err" & p=$!; KIDS+=($p)
until_q 'len(d["grants"])' 1; sleep 0.3; "$R" status > "$T/status"; "$R" top --once > "$T/top" 2>/dev/null
ok "status and top show time to hang" 'grep -qE "^run .*stuck .*hang in 0m0[0-2]s" "$T/status" && grep -qE "^  stuck .* 0m0[0-2]s  sh -c" "$T/top"'
wait $p; rc=$?; KIDS=()
gone() { local f; for f in p1 p2 p3; do s=$(awk '{print $3}' /proc/$(cat "$T/$f")/stat 2>/dev/null); [ -z "$s" ] || [ "$s" = Z ] || return 1; done; }
ok "hung job: exit 124, says so" '[ $rc = 124 ] && grep -q "^run.sh: HUNG stuck after 0m0.s silent$" "$T/hung.err"'
ok "child, own-group grandchild and TERM-ignorer all gone" 'gone'
ok "grant freed, event kept and shown" '[ "$(q "(d[\"free\"], d[\"hung\"][-1][\"who\"])")" = "($P, '"'"'stuck'"'"')" ] && "$R" status | grep -q "^  stuck .*ago, silent" && "$R" top --once 2>/dev/null | grep -q "^HUNG (last 1)"'
touch -d '1 hour ago' "$T/q.log"
bg --threads $P --who hold -- sleep 4; until_q 'd["free"]' 0
"$R" --threads 1 --who queued --log "$T/q.log" --hang 2s -- sleep 1 2>/dev/null; rc=$?; drain
ok "queue time and an old log do not count" '[ $rc = 0 ]'
: > "$T/live.log"
"$R" --threads 1 --who chatty --log "$T/live.log" --hang 2s -- sh -c "for i in 1 2 3 4 5 6 7 8; do echo .; sleep 0.5; done >> $T/live.log; exit 6" 2>"$T/live.err"; rc=$?
ok "writing job runs past --hang and exits untouched" '[ $rc = 6 ] && ! grep -q HUNG "$T/live.err"'
mkdir -p "$T/dir/sub"
"$R" --threads 1 --who dirjob --log "$T/dir" --hang 2s -- sh -c "for i in 1 2 3 4 5 6 7 8; do echo . >> $T/dir/sub/x.log; sleep 0.5; done" 2>/dev/null; ok "dir mode: a write deep inside keeps it alive" '[ $? = 0 ]'
"$R" --threads 1 --who dirquiet --log "$T/dir" --hang 1s -- sleep 30 2>/dev/null; ok "dir mode: a silent dir is hung" '[ $? = 124 ]'
"$R" --threads 1 --who nofile --log "$T/never" --hang 1s -- sleep 30 2>/dev/null; ok "a log never written is hung" '[ $? = 124 ]'
"$R" --threads 1 --who off --log "$T/never" --hang 0 -- sleep 2 2>/dev/null; ok "--hang 0 is off" '[ $? = 0 ]'
bg --threads 1 --who dflt --log "$T/never" -- sleep 2; until_q 'len(d["grants"])' 1
ok "default is 6m with --log, off without" '[ "$(q "d[\"grants\"][0][\"hang\"]")" = 360.0 ]'; drain
"$R" --threads 1 --who x --hang 5m -- true 2>/dev/null; ok "--hang without --log refused" '[ $? = 2 ]'
"$R" --threads 1 --who x --log "$T/never" --hang soon -- true 2>/dev/null; ok "bad --hang refused" '[ $? = 2 ]'
for i in $(seq 10); do "$R" --threads 1 --who many$i --log "$T/never" --hang 0.2s -- sleep 5 2>/dev/null; done
ok "only the last 10 hang events are kept" '[ "$(q "(len(d[\"hung\"]), d[\"hung\"][-1][\"who\"])")" = "(10, '"'"'many10'"'"')" ]'

rec() { printf '{"who":"%s","at":%s,"silent":360,"cmd":["x"],"log":null}' $1 $(($(date +%s) - $2)); }
echo "[$(rec ancient 90000),$(rec gone 601),$(rec fresh 598)]" > "$RUN_DIR/hung.json"   # 598: the reads take a moment
ok "a hang older than 10 min is not shown, a younger one is" '[ "$(q "[h[\"who\"] for h in d[\"hung\"]]")" = "['"'"'fresh'"'"']" ] && "$R" status > "$T/status" && "$R" top --once > "$T/top" 2>/dev/null && grep -q "^HUNG (last 1)" "$T/status" "$T/top" && ! grep -qE "^  (gone|ancient) " "$T/status" "$T/top"'
"$R" --threads 1 --who newhang --log "$T/never" --hang 0.2s -- sleep 5 2>/dev/null
ok "a new record prunes day-old ones, keeps the rest as history" '[ "$(python3 -I -c "import json,sys; print([h[\"who\"] for h in json.load(open(sys.argv[1]))])" "$RUN_DIR/hung.json")" = "['"'"'gone'"'"', '"'"'fresh'"'"', '"'"'newhang'"'"']" ]'

echo "== top"
mkdir "$T/bin"; printf '#!/bin/sh\necho x >> %s/gh.calls\necho %s\n' "$T" "'[{\"number\":7,\"headRefOid\":\"abcdef0123456789\",\"title\":\"A title\\u001b[2J\"}]'" > "$T/bin/gh"; chmod +x "$T/bin/gh"
touch -d '20 minutes ago' "$T/old.log"; echo > "$T/new.log"
bg --threads 4 --who team-a --log "$T/new.log" -- sleep 6; until_q 'len(d["grants"])' 1
bg --threads 8 --who old-job --log "$T/old.log" -- sleep 6; until_q 'len(d["grants"])' 2
bg --threads 2 --who waiter -- sleep 0 2>/dev/null; until_q 'len(d["queue"])' 1
before=$(stat -c '%i %y' "$RUN_DIR/ledger.json")
PATH=$T/bin:$PATH COLUMNS=80 "$R" top --once > "$T/top"; rc=$?; cat "$T/top"
ok "top --once exits 0, header" '[ $rc = 0 ] && grep -q "^threads 12/12 in use   load .*team 4$" "$T/top"'
ok "top running rows" 'grep -q "^  team-a  *4 .*sleep 6" "$T/top"'
ok "top stale row is red, fresh is not" 'grep -q "^.\[31m! old-job  *8 .*20m" "$T/top" && ! grep -q "31m.*team-a" "$T/top"'
ok "top queue row" 'grep -q "^ 1 waiter  *2 .*sleep 0" "$T/top"'
ok "top PR footer, control characters stripped" 'grep -q "^  #7 abcdef01 A title \[2J$" "$T/top"'
ok "top fits 80 columns" '[ "$(sed "s/\x1b\[[0-9;]*m//g" "$T/top" | wc -L)" -le 80 ]'
ok "top only reads: ledger untouched, no grant" '[ "$(stat -c "%i %y" "$RUN_DIR/ledger.json")" = "$before" ]'
printf '#!/bin/sh\nexit 1\n' > "$T/bin/gh"
PATH=$T/bin:$PATH "$R" top --once > "$T/top"; rc=$?
ok "top survives a failing gh" '[ $rc = 0 ] && grep -q "PRs: unavailable" "$T/top"'
PATH=$T/bin:$PATH LINES=7 "$R" top --once > "$T/top"
ok "top fits a short terminal, keeps the PRs" '[ "$(wc -l < "$T/top")" -le 7 ] && grep -q "more rows" "$T/top" && grep -q "OPEN PRs" "$T/top"'
printf '#!/bin/sh\necho x >> %s/gh.live\necho "[]"\n' "$T" > "$T/bin/gh"
# live view in a pseudo-terminal: several refreshes, one gh call, q quits and restores the screen
PATH=$T/bin:$PATH timeout 20 python3 -I - "$R" > "$T/live" <<'PY'
import os, pty, select, sys, time
pid, fd = pty.fork()
if pid == 0:
    os.execv(sys.argv[1], [sys.argv[1], "top"])
out, t0, sent = b"", time.time(), False
while True:
    if not sent and time.time() - t0 > 4.5:
        os.write(fd, b"q"); sent = True
    if select.select([fd], [], [], 0.2)[0]:
        try:
            chunk = os.read(fd, 4096)
        except OSError:
            break
        if not chunk:
            break
        out += chunk
rc = os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1])
print("rc", rc, "frames", out.count(b"threads "), "restored", out.rstrip().endswith(b"\x1b[?1049l"))
PY
cat "$T/live"
ok "top refreshes, calls gh once, q quits" 'grep -q "^rc 0 frames [3-9] restored True" "$T/live" && [ "$(wc -l < "$T/gh.live")" = 1 ]'
drain

echo "== outside the queue"
G=toolbin   # a copy of sleep under the guarded program's name
mkdir -p "$T/bin2" "$T/mine/p" "$T/watched" "$T/other"; cp "$(command -v sleep)" "$T/bin2/$G"
echo 'import time; time.sleep(30)' | tee "$T/watched/j.py" > "$T/other/j.py"
O=()
(cd "$T" && exec "$T/bin2/$G" 30) & bare=$!; O+=($bare)
(cd "$T/mine/p" && exec "$T/bin2/$G" 30) & mine=$!; O+=($mine)
(cd "$T/watched" && exec python3 j.py) & py=$!; O+=($py)
python3 "$T/other/j.py" & other=$!; O+=($other)
RUN_GRANT=deadbeef python3 "$T/watched/j.py" & fake=$!; O+=($fake)
KIDS+=("${O[@]}")
bg --threads 1 --who granted -- "$T/bin2/$G" 30
until_q 'len(d["grants"][0]["pids"]) if d["grants"] else 0' 2; in=$(q 'd["grants"][0]["pids"][1][0]'); sleep 0.5
"$R" status > "$T/status"; sed -n '/OUTSIDE/,$p' "$T/status"
row() { grep -qE "^$1 +$2 " "$3"; }
ok "bare program and watched script listed" 'row "!" $bare "$T/status" && row "!" $py "$T/status"'
ok "made-up grant still listed" 'row "!" $fake "$T/status"'
ok "granted job not listed" '! grep -qE "^(!|user) +$in " "$T/status"'
ok "other python script not listed" '! grep -qE "^(!|user) +$other " "$T/status"'
ok "user's own run listed plain, not counted" 'row user $mine "$T/status" && [ "$(grep -oP "OUTSIDE THE QUEUE \(\K\d+" "$T/status")" = "$(grep -c "^! " "$T/status")" ]'
ok "no colour codes when status is piped" '! grep -q "31m" "$T/status"'
COLUMNS=100 PATH=$T/bin:$PATH "$R" top --once > "$T/top"
ok "top: bypass red, user plain" 'grep -qE "31m! +$bare " "$T/top" && grep -qE "^user +$mine " "$T/top" && ! grep -qE "31m.* $mine " "$T/top"'
ok "status --json lists them" '[ "$(q "sorted(o[\"user\"] for o in d[\"outside\"] if o[\"pid\"] in ($bare,$mine))")" = "[False, True]" ]'
kill "${O[@]}" "$in" 2>/dev/null; drain

echo "== guarded wrapper (stub program)"
printf '#!/bin/sh\necho "stub $*"; exit 5\n' > "$T/stub"; chmod +x "$T/stub"
export RUN_WRAPPED=$T/stub
out=$("$H/guarded" --headless 2>"$T/g.err"); rc=$?
ok "refuses without a grant (77), says why" '[ $rc = 77 ] && [ -z "$out" ] && grep -q REFUSED "$T/g.err"'
RUN_GRANT=deadbeef "$H/guarded" >/dev/null 2>&1; ok "refuses a made-up grant" '[ $? = 77 ]'
old=$("$R" --threads 1 --who x -- sh -c 'echo $RUN_GRANT')
RUN_GRANT=$old "$H/guarded" >/dev/null 2>&1; ok "refuses an ended grant" '[ $? = 77 ]'
out=$("$R" --threads 1 --who x -- "$H/guarded" --headless "a b"); rc=$?
ok "runs with a grant, args and exit code pass" '[ $rc = 5 ] && [ "$out" = "stub --headless a b" ]'

echo "RESULT: $([ $fails = 0 ] && echo PASS || echo FAIL), $fails failed"
exit $fails
