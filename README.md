# ThreadAllocator

One queue for the CPU-heavy jobs that several people or agents start on one machine. Each job asks for a number of
threads, waits its turn (first in, first out, with safe backfill), runs, and frees them. No server: a command-line
tool and a JSON ledger behind `flock`. Linux only (it reads `/proc`), Python 3.9+, standard library only.

    ./run.sh --threads 4 --who build-1 --log build.log -- make test > build.log 2>&1
    ./run.sh --threads all --who release --prio merge -- ./release.sh   # the whole pool, front of the queue
    ./run.sh --threads 2 --who urgent --prio high -- timeout 600 ./check.sh   # behind merges, ahead of the rest
    ./run.sh prio add|drop|list                                         # who may use --prio high (below)
    ./run.sh status [--json]
    ./run.sh top                                                        # live view, q quits

- Inside a grant: `RUN_THREADS`, `OMP/OPENBLAS/MKL_NUM_THREADS=1`, `JOBS` (default min(4, grant / 2), at least 1,
  never over the grant) and `LP_NUM_THREADS` (Mesa llvmpipe) = grant / `JOBS`. A `LP_NUM_THREADS` you set yourself wins.
- stderr gets `run.sh: granted N threads, starting <who>` when the job starts (watch for that prefix instead of
  polling a queued job) and `run.sh: done <who>, exit <code>` when it ends.
- **Hang watchdog:** with `--log <file|dir>`, a job whose log (or newest file under the folder) is silent for `--hang`
  (default `6m`; `90s`, `15m`, `1h`; `0` = off) is killed with all its processes, TERM then KILL after 10 s, and
  exits 124. Time in the queue doesn't count. `status` and `top` show the time left and the last hang events.
  run.sh only reads the log; redirect the output yourself.
- The command runs in a session of its own (so it can be killed as a whole): it has no controlling terminal.
- Exit code: the command's own (128+signal if killed); 75 gave up waiting; 124 killed as hung; 2 bad request.
- Dead jobs and waiters are dropped on the next read, so a crash or reboot leaves nothing stale.
- `run.sh` inside a grant is refused (it could deadlock the queue).
- `guarded` is an example wrapper: it runs `RUN_WRAPPED` only inside a grant, else exit 77.

## Who starts next

First come, first served within three groups: `--prio merge`, then `--prio high` (shown `[high]`), then the rest.
`--prio high` is refused (exit 2) unless the `--who` is on the prio list (below).
While the first waiter doesn't fit, a later one may start early ("backfill") if it has a time limit, fits the free
threads, **and** either

- `[bf]`: that limit ends it before the first waiter's latest start, or
- `[bf+]`: it needs only threads that stay spare after the first waiter starts then (any limit, however long).

The limit is read from a command that starts with `timeout [-k K] N` (or `nice -n X timeout …`):

- Start every job with `timeout`. Without one a job is never backfilled, and while it runs it can stop others from
  being backfilled (the first waiter's start time is then unknown).
- Only the first waiter is protected; the others get no reservation.
- The promise is the time shown, not earlier: if some other job ends early, a backfilled one may still hold threads
  the first waiter could have used.
- A limit hidden inside `bash -c` or a script is not seen, nor one with `--foreground` or a `d` suffix.
- Without `-k`, a command that ignores TERM can overrun its limit and delay the first waiter.
- `status` and `top` show how long the first waiter can still wait.

A job killed as hung is listed in `status` and `top` for 10 minutes; `hung.json` in the ledger folder keeps the
last 10 for a day.

## The prio list

    ./run.sh prio add <who> --until-merged <PR> --why "<text>"      # or --for 90m, 12h
    ./run.sh prio drop <who> --why "<text>"
    ./run.sh prio list

- Only a caller with `RUN_WHO=orchestrator` (whoever coordinates the queue) or someone at a terminal may `add` or
  `drop`. This is a speed bump, **not security**: processes of one Unix user can set that variable or write the files.
- Every entry ends: after `--for`, or once the PR is no longer open (merged or closed; logged `expired`). `gh` is
  asked at most once a minute; while it fails the entry stays, shown `gh?`. `--until-merged` needs `RUN_REPO`, and
  `add` is refused unless `gh` says the PR is open right then.
- Each change is a line of `prio-log` in the ledger folder. `prio-high.sum` holds the list's sha256: a list edited by
  hand counts as empty ("PRIO LIST TAMPERED" in `status` and `top`) until the next `add` or `drop`, which starts it
  afresh.
- Known limit: the list is checked when a job joins the queue. A queued job keeps its high place after its name is
  dropped or its entry ends.

## Settings

Environment variables, or `config.env` beside the scripts (see `config.env.example`). Every user of one ledger
must use the same `RUN_POOL` and `RUN_DIR`.

| Variable | Default | Meaning |
|---|---|---|
| `RUN_POOL` | core count | threads in the pool |
| `RUN_DIR` | `./state` | where the ledger lives |
| `RUN_WAIT_MAX` | 3600 | seconds to wait in the queue |
| `RUN_WRAPPED` | none | full path of the program `guarded` runs; `top`/`status` list copies running without a grant |
| `RUN_USER_DIR` | none | copies running under this folder are shown as your own, not as bypasses |
| `RUN_SCRIPT_DIRS` | none | regex; Python scripts with a matching path are listed too when they run without a grant |
| `RUN_GROUP` | none | `top` also sums the threads of jobs whose `--who` starts with this |
| `RUN_REPO` | none | `owner/name`; `top` lists its open pull requests through `gh`, and `prio add --until-merged` asks about them |

## Limits

- Nothing stops a program started by its real path, or a hand-set `RUN_DIR`; such runs are only listed.
- Threads are counted, not enforced: a job can use more than it asked for.
- A grant is freed when its command ends, even if an orphan child is still running.

## Test

    ./selftest.sh      # sleep jobs on a scratch ledger; exit code = failed checks

## Licence

MIT, see [LICENSE](LICENSE).
