# ThreadAllocator

One queue for the CPU-heavy jobs that several people or agents start on one machine. Each job asks for a number of
threads, waits its turn (strict first in, first out, no backfill), runs, and frees them. No server: a command-line
tool and a JSON ledger behind `flock`. Linux only (it reads `/proc`), Python 3.9+, standard library only.

    ./run.sh --threads 4 --who build-1 --log build.log -- make test > build.log 2>&1
    ./run.sh --threads 8 --who release --prio merge -- ./release.sh     # goes to the front of the queue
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
| `RUN_REPO` | none | `owner/name`; `top` lists its open pull requests through `gh` |

## Limits

- Nothing stops a program started by its real path, or a hand-set `RUN_DIR`; such runs are only listed.
- Threads are counted, not enforced: a job can use more than it asked for.
- A grant is freed when its command ends, even if an orphan child is still running.

## Test

    ./selftest.sh      # sleep jobs on a scratch ledger; exit code = failed checks

## Licence

MIT, see [LICENSE](LICENSE).
