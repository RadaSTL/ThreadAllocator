"""Thread allocator behind run.sh: one FIFO queue over a pool of threads, kept in a flock'd JSON ledger. No server.

  run.sh --threads N --who <session id or row> [--log <file>] [--prio merge] -- <cmd...>
  run.sh status [--json]
  run.sh top [--once]     live read-only view, q quits
  run.sh check            exit 0 if $RUN_GRANT names a live grant (the `guarded` wrapper asks this)

Settings are environment variables (or config.env beside this file), see README.md.

Exit: the command's own code (128+signal if it was killed); 75 gave up waiting; 2 bad request; 77 `check` found no grant.
"""
import contextlib, fcntl, json, os, re, secrets, select, shutil, signal, subprocess, sys, termios, time, tty
from pathlib import Path

def setting(name, default=""):
    return os.environ.get(name) or default


try:
    POOL = int(setting("RUN_POOL", str(os.cpu_count() or 1)))
    assert POOL >= 1
except (ValueError, AssertionError):
    sys.exit("run.sh: RUN_POOL must be a positive number")
DIR = Path(setting("RUN_DIR", str(Path(__file__).resolve().parent / "state")))
REPO = setting("RUN_REPO")            # owner/name for the PR footer of `top`
WRAPPED = os.path.basename(setting("RUN_WRAPPED"))  # file name of the guarded program
USER_DIR = setting("RUN_USER_DIR")    # that program running under here is the user's own
SCRIPT_DIRS = setting("RUN_SCRIPT_DIRS")  # regex: Python scripts whose path matches need a grant
GROUP = setting("RUN_GROUP")          # `top` sums the threads of grants whose --who starts with this
CI_MATCH = setting("RUN_CI_MATCH", "run_tests.sh")
STALE = 600  # s without a log write before `top` turns a row red


def proc_start(pid):
    """Start time of a live process, None if gone or a zombie. Tells a reused pid from the old one."""
    try:
        f = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    except OSError:
        return None
    return None if f[0] in "ZX" else int(f[19])


def alive(e):
    # a grant lives while run.sh OR its command lives: a kill -9 on run.sh alone leaves the command using the CPU
    return any(proc_start(p) == s for p, s in e["pids"])


def read_ledger():
    """The ledger without dead entries. Writes are atomic, so reading needs no lock."""
    path = DIR / "ledger.json"
    try:
        d = json.loads(path.read_text())
    except FileNotFoundError:
        d = {"grants": [], "queue": []}
    except ValueError:  # only a crash mid-write to disk can do this
        print(f"run.sh: unreadable ledger {path}, starting empty", file=sys.stderr)
        d = {"grants": [], "queue": []}
    return {k: [e for e in v if alive(e)] for k, v in d.items()}


@contextlib.contextmanager
def ledger():
    """The pruned ledger, locked; changes are saved on exit."""
    DIR.mkdir(parents=True, exist_ok=True)
    with open(DIR / "ledger.lock", "a") as lock:  # Python opens close-on-exec: children never hold it
        fcntl.flock(lock, fcntl.LOCK_EX)
        path = DIR / "ledger.json"
        d = read_ledger()
        yield d
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(d, indent=1))
        os.replace(tmp, path)


def used(d):
    return sum(g["threads"] for g in d["grants"])


def live_grant(d):
    token = os.environ.get("RUN_GRANT")
    return next((g for g in d["grants"] if g["token"] == token), None)


def die(msg, code=2):
    print(f"run.sh: {msg}", file=sys.stderr)
    sys.exit(code)


def age(seconds):
    s = int(max(seconds, 0))
    return f"{s // 3600}h{s // 60 % 60:02}m" if s >= 3600 else f"{s // 60}m{s % 60:02}s"


def status(as_json):
    with ledger() as d:
        pass
    now = time.time()
    free = POOL - used(d)
    if as_json:
        print(json.dumps({"free": free, "total": POOL, **d, "outside": outside(d)}))
        return
    print(f"threads free {free}/{POOL}; {len(d['grants'])} running, {len(d['queue'])} waiting")
    rows = [("run", g) for g in d["grants"]] + [(f"wait#{i}", w) for i, w in enumerate(d["queue"], 1)]
    for state, e in rows:
        log = "no log"
        if e["log"]:
            try:
                log = f"log {age(now - os.stat(e['log']).st_mtime)} ago"
            except OSError:
                log = "log not written"
        cmd = " ".join(e["cmd"]).replace("\n", " ")
        cmd = cmd if len(cmd) <= 70 else cmd[:67] + "..."
        prio = " [merge]" if e["merge"] else ""
        print(clean(f"{state:7} {e['who']}{prio}  {e['threads']}t  pid {e['pids'][-1][0]}  {age(now - e['since'])}  {log}  {cmd}"))
    for text, red in outside_rows(outside(d)):
        text = clean(text)[:150]
        print(red_text(text) if red and sys.stdout.isatty() else text)


def log_age(e, now):
    """(text, seconds since the log was last written; None if there is no log file)"""
    if not e["log"]:
        return "no log", None
    try:
        s = now - os.stat(e["log"]).st_mtime
    except OSError:
        return "unwritten", None
    return age(s), s


def clean(text):
    """Commands and PR titles go to a terminal: no control characters."""
    return "".join(c if c.isprintable() else " " for c in text)


def outside(d):
    """The guarded program and watched scripts running without a live grant. Shown, never touched.
    "user" marks the program running under RUN_USER_DIR."""
    tokens = {f"RUN_GRANT={g['token']}".encode() for g in d["grants"]}
    home, hz, found = str(Path.home()), os.sysconf("SC_CLK_TCK"), []
    uptime = float(Path("/proc/uptime").read_text().split()[0])
    for p in Path("/proc").glob("[0-9]*"):
        try:
            exe = os.path.basename(os.readlink(p / "exe")).removesuffix(" (deleted)")
            guarded = bool(WRAPPED) and exe == WRAPPED
            if not guarded and not (SCRIPT_DIRS and exe.startswith("python")):
                continue
            cwd = os.readlink(p / "cwd")
            cmd = (p / "cmdline").read_bytes().decode(errors="replace").split("\0")[:-1]
            if not guarded:
                script = ""
                for a in cmd[1:]:
                    if a in ("-c", "-m"):
                        break
                    if not a.startswith("-"):
                        script = os.path.normpath(os.path.join(cwd, a))
                        break
                if not (script.endswith(".py") and re.search(SCRIPT_DIRS, script)):
                    continue
            if tokens & set((p / "environ").read_bytes().split(b"\0")):
                continue
            f = (p / "stat").read_text().rsplit(")", 1)[1].split()
        except OSError:  # gone meanwhile, or another user's process
            continue
        elapsed = max(uptime - int(f[19]) / hz, 0.01)
        found.append({"pid": int(p.name), "cwd": "~" + cwd[len(home):] if (cwd + "/").startswith(home + "/") else cwd,
                      "elapsed": elapsed, "cpu": round(100 * (int(f[11]) + int(f[12])) / hz / elapsed),  # lifetime average
                      "cmd": cmd, "user": guarded and bool(USER_DIR) and (cwd + "/").startswith(os.path.realpath(USER_DIR) + "/")})
    return sorted(found, key=lambda o: (o["user"], o["pid"]))


def outside_rows(found):
    """(text, red) rows for `top` and `status`; the user's own runs are listed plain and not counted."""
    rows = [(f"OUTSIDE THE QUEUE ({sum(not o['user'] for o in found)})", False)]
    for o in found:
        cwd = o["cwd"] if len(o["cwd"]) <= 22 else "..." + o["cwd"][-19:]
        cmd = " ".join([os.path.basename(o["cmd"][0]), *o["cmd"][1:]]) if o["cmd"] else "?"
        rows.append((f"{'user' if o['user'] else '!':4} {o['pid']:>7} {cwd:22} {age(o['elapsed']):>6} {o['cpu']:>4}%  {cmd}",
                     not o["user"]))
    return rows


def red_text(text):
    return f"\033[31m{text}\033[0m"


def pr_lines():
    if not REPO:
        return ["  set RUN_REPO=owner/name to list them"]
    try:
        out = subprocess.run(["gh", "pr", "list", "-R", REPO, "--json", "number,headRefOid,title"],
                             capture_output=True, text=True, timeout=10, check=True, stdin=subprocess.DEVNULL).stdout
        return [f"  #{p['number']} {p['headRefOid'][:8]} {p['title']}" for p in json.loads(out)] or ["  none open"]
    except (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError):
        return ["  PRs: unavailable"]


def frame(prs, width, height):
    d = read_ledger()
    now = time.time()
    group = sum(g["threads"] for g in d["grants"] if GROUP and g["who"].lower().startswith(GROUP.lower()))
    load = " ".join(f"{x:.1f}" for x in os.getloadavg())
    rows = [(f"threads {used(d)}/{POOL} in use   load {load}" + (f"   {GROUP} {group}" if GROUP else ""), False),
            (f"RUNNING ({len(d['grants'])})", False),
            (f"  {'who':16} {'t':>2} {'elapsed':>7} {'log':>9}  command", False)]
    for g in d["grants"]:
        text, s = log_age(g, now)
        # a log that was never written counts from the start of the job
        stale = bool(g["log"]) and (now - g["since"] if s is None else s) > STALE
        rows.append((f"{'!' if stale else ' '} {g['who'][:16]:16} {g['threads']:>2} {age(now - g['since']):>7} "
                     f"{text:>9}  {' '.join(g['cmd'])}", stale))
    rows.append((f"QUEUE ({len(d['queue'])})", False))
    for i, w in enumerate(d["queue"], 1):
        who = w["who"][:16] + ("*" if w["merge"] else "")
        rows.append((f"{i:>2} {who:17}{w['threads']:>2} {age(now - w['since']):>7}  {' '.join(w['cmd'])}", False))
    rows += outside_rows(outside(d))
    foot = [("OPEN PRs", False)] + [(p, False) for p in prs]
    room = height - len(foot)
    if len(rows) > room > 1:
        rows = rows[:room - 1] + [(f"  ... {len(rows) - room + 1} more rows (run.sh status)", False)]
    out = []
    for text, red in (rows + foot)[:height]:
        text = clean(text)[:width]
        out.append(red_text(text) if red else text)
    return "\n".join(out)


def top(once):
    if once:
        size = shutil.get_terminal_size((80, 1000))
        print(frame(pr_lines(), size.columns, size.lines))
        return
    if not (sys.stdin.isatty() and sys.stdout.isatty()):
        die("top needs a terminal; use top --once")
    old = termios.tcgetattr(sys.stdin)
    for s in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(s, lambda *_: sys.exit(0))  # so the terminal is restored
    prs, asked = [], None
    try:
        tty.setcbreak(sys.stdin)
        print("\033[?1049h\033[?25l", end="")
        while True:
            if asked is None or time.monotonic() - asked >= 60:  # gh at most once a minute
                prs, asked = pr_lines(), time.monotonic()
            size = shutil.get_terminal_size()
            print("\033[H\033[2J" + frame(prs, size.columns, size.lines), end="", flush=True)
            if select.select([sys.stdin], [], [], 2)[0] and os.read(sys.stdin.fileno(), 32).lower().find(b"q") >= 0:
                break
    except KeyboardInterrupt:
        pass
    finally:
        termios.tcsetattr(sys.stdin, termios.TCSADRAIN, old)
        print("\033[?25h\033[?1049l", end="", flush=True)


def parse(argv):
    o = {"threads": None, "who": None, "log": None, "prio": None}
    while argv and argv[0] != "--":
        k = argv.pop(0)
        if not k.startswith("--") or k[2:] not in o or not argv:
            die(f"bad argument {k!r}\n{__doc__}")
        o[k[2:]] = argv.pop(0)
    cmd = argv[1:]
    if not cmd or not o["who"] or not o["threads"]:
        die(f"need --threads, --who and -- <cmd>\n{__doc__}")
    if not o["threads"].isdigit() or not 1 <= int(o["threads"]) <= POOL:
        die(f"--threads must be 1..{POOL}, got {o['threads']}")
    if o["prio"] not in (None, "merge"):
        die("--prio takes only 'merge'")
    return int(o["threads"]), o, cmd


def child_env(n, token, cmd):
    env = dict(os.environ, RUN_GRANT=token, RUN_THREADS=str(n), LP_NUM_THREADS=str(n),
               OMP_NUM_THREADS="1", OPENBLAS_NUM_THREADS="1", MKL_NUM_THREADS="1")
    # a ci runs JOBS programs at once, so the grant is split: JOBS x LP_NUM_THREADS <= n
    if "JOBS" in env or any(CI_MATCH in a for a in cmd):
        jobs = env.get("JOBS", str(min(4, n)))
        if not jobs.isdigit() or int(jobs) < 1:
            die(f"JOBS must be a positive number, got {jobs!r}")
        jobs = min(int(jobs), n)
        env.update(JOBS=str(jobs), LP_NUM_THREADS=str(n // jobs))
    return env


def run(argv):
    n, o, cmd = parse(argv)
    try:
        wait_max = float(os.environ.get("RUN_WAIT_MAX", 3600))
    except ValueError:
        die("RUN_WAIT_MAX must be a number of seconds")
    token = secrets.token_hex(8)
    env = child_env(n, token, cmd)
    me = [os.getpid(), proc_start(os.getpid())]
    entry = {"token": token, "who": o["who"], "threads": n, "pids": [me], "since": time.time(), "cmd": cmd,
             "log": o["log"] and os.path.abspath(o["log"]), "merge": o["prio"] == "merge"}
    with ledger() as d:
        if live_grant(d):  # waiting here while holding threads can deadlock the queue
            die("already inside a grant; run the command directly, or ask for all its threads in the outer run.sh")
        q = d["queue"]
        # merge goes to the front, behind merges already waiting
        q.insert(sum(w["merge"] for w in q) if entry["merge"] else len(q), entry)

    t0 = said = time.monotonic()
    first = True
    while True:
        with ledger() as d:
            place = next((i for i, w in enumerate(d["queue"]) if w["token"] == token), None)
            if place is None:
                die("my queue entry vanished (ledger removed?)", 75)
            # strict FIFO, never backfill: only the head may start
            if place == 0 and POOL - used(d) >= n:
                d["grants"].append(dict(d["queue"].pop(0), since=time.time()))
                break
            free = POOL - used(d)
            gave_up = time.monotonic() - t0 >= wait_max
            if gave_up:
                d["queue"].pop(place)
        if gave_up:
            die(f"gave up after {time.monotonic() - t0:.0f}s waiting for {n} threads", 75)
        if first or time.monotonic() - said >= 120:
            print(f"run.sh: waiting, place {place + 1}, want {n}, free {free}/{POOL} (run.sh status)", file=sys.stderr, flush=True)
            said, first = time.monotonic(), False
        time.sleep(1)

    print(f"run.sh: granted {n} threads, starting {o['who']}", file=sys.stderr, flush=True)  # stable prefix: callers watch for it

    child, pending = None, []

    def forward(sig, _frame):
        if child is None:
            pending.append(sig)
        else:
            with contextlib.suppress(ProcessLookupError):
                child.send_signal(sig)

    code = 127
    try:
        for s in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
            signal.signal(s, forward)
        try:
            child = subprocess.Popen(cmd, env=env, close_fds=False)
        except OSError as e:
            print(f"run.sh: cannot run {cmd[0]}: {e.strerror}", file=sys.stderr)
            code = 126 if isinstance(e, PermissionError) else 127
        else:
            with ledger() as d:
                for g in d["grants"]:
                    start = proc_start(child.pid)
                    if g["token"] == token and start is not None:
                        g["pids"].append([child.pid, start])
            for s in pending:
                forward(s, None)
            code = child.wait()
    finally:
        with ledger() as d:
            d["grants"] = [g for g in d["grants"] if g["token"] != token]
    code = 128 - code if code < 0 else code
    print(f"run.sh: done {o['who']}, exit {code}", file=sys.stderr, flush=True)
    sys.exit(code)


def main(argv):
    if argv[:1] == ["status"] and argv[1:] in ([], ["--json"]):
        status(bool(argv[1:]))
    elif argv[:1] == ["top"] and argv[1:] in ([], ["--once"]):
        top(bool(argv[1:]))
    elif argv == ["check"]:
        with ledger() as d:
            ok = live_grant(d) is not None
        sys.exit(0 if ok else 77)
    else:
        run(argv)


main(sys.argv[1:])
