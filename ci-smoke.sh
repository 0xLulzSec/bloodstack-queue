#!/usr/bin/env bash
# CI smoke for bloodstack-queue: the package's own test suite run
# for real from a clean copy (verdict cache bypassed, one worker, so
# a green result means the tests executed in this run), example
# output verbatim, and a clean consumer package running the README
# quick-start snippet verbatim through a path dependency. The
# example and the consumer both write a WAL file, so everything
# runs in a unique tmp dir and no state lands in the package.
set -u
export PATH="$HOME/.blood/bin:$PATH"
BLOOD_BIN="${BLOOD_BIN:-blood}"
cd "$(dirname "$0")" || exit 1
TMP="$(mktemp -d /tmp/bloodstack-queue-smoke.XXXXXX)"
trap 'rm -rf "$TMP"' EXIT
fails=0

cp -r "$PWD" "$TMP/pkg"

# Own suite, no verdict cache: executed>=1, failed=0, no cached=.
(cd "$TMP/pkg" && BLOOD_NO_VERDICT_CACHE=1 BLOOD_JOBS=1 timeout 600 "$BLOOD_BIN" test) \
  > "$TMP/suite.txt" 2>&1
rc=$?
[ "$rc" -eq 0 ] || { echo "SMOKE FAIL: blood test exit $rc"; cat "$TMP/suite.txt"; fails=$((fails+1)); }
grep -Eq "executed=[1-9][0-9]* passed=[1-9][0-9]* failed=0 skipped=0 refused=0" "$TMP/suite.txt" \
  || { echo "SMOKE FAIL: blood test did not execute cleanly"; cat "$TMP/suite.txt"; fails=$((fails+1)); }
grep -q "cached=" "$TMP/suite.txt" \
  && { echo "SMOKE FAIL: verdict cache was used despite BLOOD_NO_VERDICT_CACHE=1"; cat "$TMP/suite.txt"; fails=$((fails+1)); }

# Example, verbatim output. It writes bloodstack-queue.wal in its
# working directory, hence the tmp copy above.
(cd "$TMP/pkg/examples" && timeout 300 "$BLOOD_BIN" run) > "$TMP/example.txt" 2>&1
rc=$?
[ "$rc" -eq 0 ] || { echo "SMOKE FAIL: example exit $rc"; cat "$TMP/example.txt"; fails=$((fails+1)); }
cat > "$TMP/expected-example.txt" <<'EOF'
processed=2 succeeded=1 failed=1 dead=0
retry processed=1 succeeded=1
after reopen: pending=1 due=0 leased=0 dead=0
after compact: pending=1
EOF
diff -u "$TMP/expected-example.txt" "$TMP/example.txt" \
  || { echo "SMOKE FAIL: example output drifted"; fails=$((fails+1)); }
[ -s "$TMP/pkg/examples/bloodstack-queue.wal" ] \
  || { echo "SMOKE FAIL: example left no WAL in the tmp copy"; fails=$((fails+1)); }

# Clean consumer: fresh package, path dependency on this library,
# README quick-start snippet verbatim as its main, plus a reopen
# probe so a no-op queue cannot pass.
mkdir -p "$TMP/ws/consumer"
cp -r "$PWD" "$TMP/ws/bloodstack-queue"
cat > "$TMP/ws/workspace.blood" <<'EOF'
Workspace {
    members: ["consumer", "bloodstack-queue"]
    toolchain: "0.0.28"
}
EOF
cat > "$TMP/ws/consumer/package.blood" <<'EOF'
Package {
    name: "queue_consumer"
    version: "0.1.0"
    entry: "app.main"
    caps: [.Fs, .Stdio]
    deps: [
        Dep { name: "bloodstack_queue", source: .Path { path: "../bloodstack-queue" }, caps: [] }
    ]
}
EOF
cat > "$TMP/ws/consumer/main.blood" <<'EOF'
namespace app

pub fn main() needs { std.sys.Fs, std.sys.Stdio } fails { std.sys.IoError, std.Malformed } {
    // Backoff: 100ms base, doubling per attempt, capped at 1000ms.
    let q = bloodstack_queue.Queue.open_with("jobs.wal", 100, 1000)?
    let now: u64 = 10000

    let _ = q.enqueue("email", "welcome@example.com", 3, now)?
    let _ = q.enqueue_at("report", "weekly", 3, now + 60000)?   // delayed

    // The handler returns "" on success, or an error message to retry.
    let stats = q.work(now, 10, { job =>
        if job.kind == "email" { "" } else { "not ready" }
    })?
    std.sys.Stdio.write_out("succeeded=${stats.succeeded} failed=${stats.failed}\n")?

    // Anti-vacuum: the delayed job survives a reopen from the WAL
    // and is not due until its scheduled time.
    let reopened = bloodstack_queue.Queue.open("jobs.wal")?
    std.sys.Stdio.write_out("pending=${reopened.pending_count()} due_now=${reopened.due_count(now)} due_later=${reopened.due_count(now + 60000)}\n")?
}
EOF
(cd "$TMP/ws/consumer" && timeout 300 "$BLOOD_BIN" run) > "$TMP/consumer.txt" 2>&1
rc=$?
[ "$rc" -eq 0 ] || { echo "SMOKE FAIL: consumer exit $rc"; cat "$TMP/consumer.txt"; fails=$((fails+1)); }
cat > "$TMP/expected-consumer.txt" <<'EOF'
succeeded=1 failed=0
pending=1 due_now=0 due_later=1
EOF
diff -u "$TMP/expected-consumer.txt" "$TMP/consumer.txt" \
  || { echo "SMOKE FAIL: consumer quick-start output"; fails=$((fails+1)); }

echo "queue smoke: $fails failure(s)"
[ "$fails" -eq 0 ]
