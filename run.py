"""Thread allocator behind run.sh: one FIFO queue over a pool of threads, kept in a flock'd JSON ledger. No server.

  run.sh --threads N|all --who <session id or row> [--log <file|dir>] [--hang <dur>] [--prio merge|high] -- <cmd...>
      all = the whole pool. Queue order: merge, then high, then the rest. high only for a --who on the prio list.
      FIFO; a later job with a `timeout` may start early if it can't delay the first waiter's latest start (README).
      With --log, a job whose log (dir: newest file in it) is silent for --hang (default 6m; 90s, 15m, 1h; 0 = off)
      is killed with all its processes, exit 124. Time in the queue doesn't count.
  run.sh prio add <who> (--until-merged <PR> | --for <dur>) --why <text>
  run.sh prio drop <who> --why <text>
  run.sh prio list
      The --prio high allow list. add/drop need RUN_WHO=orchestrator or a terminal (a speed bump, not security).
  run.sh status [--json]
  run.sh top [--once]     live read-only view, q quits
  run.sh check            exit 0 if $RUN_GRANT names a live grant (the `guarded` wrapper asks this)

Settings are environment variables (or config.env beside this file), see README.md.

Exit: the command's own code (128+signal if it was killed); 75 gave up waiting; 124 killed as hung; 2 bad request; 77 `check` found no grant.
"""
import contextlib, fcntl, hashlib, json, os, re, secrets, select, shutil, signal, subprocess, sys, termios, time, tty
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
STALE = 600  # s without a log write before `top` turns a row red
HANG = "6m"  # default --hang when --log is given
SHOWN = 600  # s a hang event stays in `status` and `top`; hung.json keeps a day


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
def locked():
    """The ledger folder's one lock. Never nest it: a second flock in one process waits for itself."""
    DIR.mkdir(parents=True, exist_ok=True)
    with open(DIR / "ledger.lock", "a") as lock:  # Python opens close-on-exec: children never hold it
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


@contextlib.contextmanager
def ledger():
    """The pruned ledger, locked; changes are saved on exit."""
    with locked():
        path = DIR / "ledger.json"
        d = read_ledger()
        yield d
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(d, indent=1))
        os.replace(tmp, path)


def used(d):
    return sum(g["threads"] for g in d["grants"])


def budget(cmd):
    """Seconds the command can run at worst, from a leading `timeout` (also after `nice -n X`); None if there is none."""
    if cmd[:2] == ["nice", "-n"]:
        cmd = cmd[3:]
    if not cmd or os.path.basename(cmd[0]) != "timeout":
        return None
    args, grace = iter(cmd[1:]), 0
    for a in args:
        if a in ("-k", "--kill-after"):
            grace = duration(next(args, ""))
        elif a.startswith("--kill-after="):
            grace = duration(a.split("=", 1)[1])
        elif a.startswith("-k"):
            grace = duration(a[2:])
        elif a in ("-s", "--signal"):
            next(args, "")
        elif not (a.startswith(("-s", "--signal=")) or a in ("--preserve-status", "-v", "--verbose")):
            limit = duration(a)  # None for --foreground (children survive it) and anything else unknown
            return limit + grace if limit and grace is not None else None  # timeout 0 = no limit
    return None


def shadow(d, need, size, now):
    """(when the running grants will, at worst, have freed `need` threads, threads spare then); None if unknown."""
    free = size - used(d)
    ends = []
    for g in d["grants"]:
        b = budget(g["cmd"])
        ends.append((g["since"] + b if b else float("inf"), g["threads"]))
    for end, n in sorted(ends):
        free += n
        if free >= need:
            if end == float("inf"):
                return None
            spare = size - used(d) + sum(m for e, m in ends if e <= end) - need  # ties free together
            return max(end, now), spare  # overdue: now, so nothing backfills by its time limit
    return None


def startable(d, size, now):
    """(waiter, mark) of those that may start now: the head if it fits; else, in FIFO order, those with a `timeout`
    that fit beside each other and (mark True) are sure to end before the head's shadow time, or (mark "+") need only
    threads that stay spare once the head starts. EASY backfill: only the head is protected."""
    q = d["queue"]
    free = size - used(d)
    if not q or q[0]["threads"] <= free:
        return [(w, False) for w in q[:1]]
    ahead, picked = shadow(d, q[0]["threads"], size, now), []
    if ahead is None:
        return picked
    at, spare = ahead
    for w in q[1:]:
        b, n = budget(w["cmd"]), w["threads"]
        if not b or n > free:
            continue
        if now + b <= at:
            picked.append((w, True))
        elif n <= spare:
            picked.append((w, "+"))
            spare -= n
        else:
            continue
        free -= n
    return picked


def head_note(d, size, now):
    """For `status` and `top`: how long a blocked head can still wait; None if it isn't blocked."""
    q = d["queue"]
    if not q or q[0]["threads"] <= size - used(d):
        return None
    ahead = shadow(d, q[0]["threads"], size, now)
    if ahead is None:
        return "head start unknown, no backfill"
    return f"head starts within {age(ahead[0] - now)}"


def bf_mark(g):
    return "" if not g.get("bf") else "[bf+]" if g["bf"] == "+" else "[bf]"


def live_grant(d):
    token = os.environ.get("RUN_GRANT")
    return next((g for g in d["grants"] if g["token"] == token), None)


def die(msg, code=2):
    print(f"run.sh: {msg}", file=sys.stderr)
    sys.exit(code)


def age(seconds):
    s = int(max(seconds, 0))
    return f"{s // 3600}h{s // 60 % 60:02}m" if s >= 3600 else f"{s // 60}m{s % 60:02}s"


def duration(text):
    """Seconds from "90", "90s", "6m" or "1h"; None if it is none of these."""
    m = re.fullmatch(r"(\d+(?:\.\d+)?)([smh]?)", text)
    return float(m[1]) * {"": 1, "s": 1, "m": 60, "h": 3600}[m[2]] if m else None


def newest(path):
    """Last write to a log file, or to anything under a log dir; None if there is nothing there."""
    try:
        latest = os.stat(path).st_mtime
    except OSError:
        return None
    for root, dirs, files in os.walk(path):  # yields nothing for a file
        for name in dirs + files:
            with contextlib.suppress(OSError):
                latest = max(latest, os.lstat(os.path.join(root, name)).st_mtime)
    return latest


def silence(e, now):
    """Seconds the job has been silent, counted from its grant at the earliest."""
    return now - max(e["since"], newest(e["log"]) or 0)


def time_to_hang(g, now):
    if not g.get("hang"):  # off, no log, or a job started before hang checks existed
        return "-"
    return age(g["hang"] - silence(g, now))


def hung_events():
    # a file of its own: run.sh processes started by older code expect only grants and waiters in the ledger
    try:
        return json.loads((DIR / "hung.json").read_text())
    except (OSError, ValueError):
        return []


def recent_hangs(now):
    return [h for h in hung_events() if now - h["at"] <= SHOWN]


def hung_rows(now):
    events = recent_hangs(now)
    rows = [(f"HUNG (last {len(events[-5:])})", False)] if events else []
    for h in reversed(events[-5:]):
        rows.append((f"  {h['who'][:16]:16} {age(now - h['at'])} ago, silent {age(h['silent'])}  {' '.join(h['cmd'])}", True))
    return rows


def members(leader, token):
    """The job's processes: everything in its session (any process group, so inner `timeout`s too) or carrying its grant."""
    mark, found = f"RUN_GRANT={token}".encode(), []
    for p in Path("/proc").glob("[0-9]*"):
        pid = int(p.name)
        try:
            f = (p / "stat").read_text().rsplit(")", 1)[1].split()
            if f[0] in "ZX" or pid == os.getpid():
                continue
            if int(f[3]) == leader or mark in (p / "environ").read_bytes().split(b"\0"):
                found.append(pid)
        except OSError:  # gone, or not ours to read
            continue
    return found


def kill_job(child, token):
    """TERM the whole job, KILL what is left after 10 s."""
    for sig, grace in ((signal.SIGTERM, 10), (signal.SIGKILL, 5)):
        end = time.monotonic() + grace
        for pid in members(child.pid, token):
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.kill(pid, sig)
        while time.monotonic() < end:
            child.poll()
            if not members(child.pid, token):
                return
            time.sleep(0.2)


def wait_watched(child, entry, start):
    """Wait for the command. Returns (its code, None), or (124, silent seconds) after killing it as hung."""
    if not entry["hang"]:
        return child.wait(), None
    g = dict(entry, since=start)
    while True:
        silent = silence(g, time.time())
        if silent >= g["hang"]:
            if child.poll() is not None:
                return child.returncode, None
            kill_job(child, g["token"])
            child.wait()
            return 124, silent
        try:
            return child.wait(timeout=max(0.2, min(60, g["hang"] - silent))), None
        except subprocess.TimeoutExpired:
            pass


def record_hang(entry, silent):
    with ledger():  # the lock
        now = time.time()
        events = [h for h in hung_events() if now - h["at"] <= 86400]
        events.append({"who": entry["who"], "at": now, "silent": silent, "cmd": entry["cmd"], "log": entry["log"]})
        tmp = DIR / "hung.tmp"
        tmp.write_text(json.dumps(events[-10:], indent=1))
        os.replace(tmp, DIR / "hung.json")


def status(as_json):
    with ledger() as d:
        pass
    entries, tampered = prio_list()
    now = time.time()
    size = POOL
    free = size - used(d)
    if as_json:
        q = d["queue"]
        ahead = shadow(d, q[0]["threads"], size, now) if head_note(d, size, now) else None
        at = ahead and ahead[0]
        print(json.dumps({"free": free, "total": size, **d, "shadow": at, "outside": outside(d), "hung": recent_hangs(now),
                          "prio": {"tampered": tampered, "entries": entries}}))
        return
    print(f"threads free {free}/{size}; {len(d['grants'])} running, {len(d['queue'])} waiting")
    note = head_note(d, size, now)
    if note:
        print(note)
    rows = [("run", g) for g in d["grants"]] + [(f"wait#{i}", w) for i, w in enumerate(d["queue"], 1)]
    for state, e in rows:
        text, s = log_age(e, now)
        log = "no log" if not e["log"] else "log not written" if s is None else f"log {text} ago"
        if state == "run" and e.get("hang"):
            log += f"  hang in {time_to_hang(e, now)}"
        cmd = " ".join(e["cmd"]).replace("\n", " ")
        cmd = cmd if len(cmd) <= 70 else cmd[:67] + "..."
        prio = (" [merge]" if e["merge"] else "") + (" [high]" if e.get("high") else "") + (f" {bf_mark(e)}" if e.get("bf") else "")
        print(clean(f"{state:7} {e['who']}{prio}  {e['threads']}t  pid {e['pids'][-1][0]}  {age(now - e['since'])}  {log}  {cmd}"))
    for text, red in prio_rows(entries, tampered, now) + hung_rows(now) + outside_rows(outside(d)):
        text = clean(text)[:150]
        print(red_text(text) if red and sys.stdout.isatty() else text)


def log_age(e, now):
    """(text, seconds since the log was last written; None if there is no log file)"""
    if not e["log"]:
        return "no log", None
    latest = newest(e["log"])
    if latest is None:
        return "unwritten", None
    return age(now - latest), now - latest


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
            *prio_rows(*prio_list(), now),
            (f"RUNNING ({len(d['grants'])})", False),
            (f"  {'who':16} {'t':>2} {'elapsed':>7} {'log':>9} {'hang':>6}  command", False)]
    for g in d["grants"]:
        text, s = log_age(g, now)
        # a log that was never written counts from the start of the job
        stale = bool(g["log"]) and (now - g["since"] if s is None else s) > STALE
        rows.append((f"{'!' if stale else ' '} {g['who'][:16]:16} {g['threads']:>2} {age(now - g['since']):>7} "
                     f"{text:>9} {time_to_hang(g, now):>6}  {'[high] ' if g.get('high') else ''}{bf_mark(g) + ' ' if g.get('bf') else ''}{' '.join(g['cmd'])}", stale))
    note = head_note(d, POOL, now)
    rows.append((f"QUEUE ({len(d['queue'])})" + (f"   {note}" if note else ""), False))
    for i, w in enumerate(d["queue"], 1):
        who = w["who"][:16] + ("*" if w["merge"] else "")
        rows.append((f"{i:>2} {who:17}{w['threads']:>2} {age(now - w['since']):>7}  "
                     f"{'[high] ' if w.get('high') else ''}{' '.join(w['cmd'])}", False))
    rows += hung_rows(now) + outside_rows(outside(d))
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


# The --prio high allow list: state/prio-high (JSON), its sha256 in prio-high.sum, every change a line of prio-log.
def put(path, text):
    tmp = path.with_name(f"{path.name}.{os.getpid()}.tmp")
    tmp.write_text(text)
    os.replace(tmp, path)


def stamp(t):
    return time.strftime("%Y-%m-%d %H:%M", time.localtime(t))


def prio_save(entries):
    text = json.dumps(entries, indent=1)
    put(DIR / "prio-high", text)
    put(DIR / "prio-high.sum", hashlib.sha256(text.encode()).hexdigest())


def prio_log(action, e, why, by=None):
    until = f"until #{e['pr']} merges" if e.get("pr") else f"until {stamp(e['until'])}" if e.get("until") else "-"
    by = by or os.environ.get("RUN_WHO") or "tty"
    with open(DIR / "prio-log", "a") as f:
        f.write(clean(f"{stamp(time.time())}  {action}  {e['who']}  {until}  by {by}  {why}") + "\n")


def prio_stored():
    """(entries as saved, tampered). Call under the lock."""
    path, digest = DIR / "prio-high", DIR / "prio-high.sum"
    try:
        raw = path.read_bytes() if path.exists() else None
        if raw is None and not digest.exists():
            return [], False
        if not digest.exists():
            return [], True
        if raw is None or hashlib.sha256(raw).hexdigest() != digest.read_text().strip():
            return [], True
        return json.loads(raw), False
    except (OSError, ValueError):
        return [], True


def ask_gh(pr):
    """The PR's state from gh ('OPEN', 'MERGED', 'CLOSED'), or 'gh?'; remembered in prio-gh.json."""
    try:
        if not REPO:
            raise ValueError("RUN_REPO is not set")
        out = subprocess.run(["gh", "pr", "view", str(pr), "-R", REPO, "--json", "state"],
                             capture_output=True, text=True, timeout=10, check=True, stdin=subprocess.DEVNULL).stdout
        state = json.loads(out)["state"]
    except (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError):
        state = "gh?"  # the entry stays: gh never takes high away by failing
    cache = DIR / "prio-gh.json"
    try:
        seen = json.loads(cache.read_text())
    except (OSError, ValueError):
        seen = {}
    seen[str(pr)] = (time.time(), state)
    DIR.mkdir(parents=True, exist_ok=True)
    put(cache, json.dumps(seen))
    return state


def pr_state(pr):
    """gh is asked at most once a minute per PR, whoever asks."""
    try:
        at, state = json.loads((DIR / "prio-gh.json").read_text())[str(pr)]
    except (OSError, ValueError, KeyError):
        at = 0
    return state if time.time() - at < 60 else ask_gh(pr)


def prio_expire(e, state):
    """Take an entry whose PR is no longer open off the list, logged once."""
    with locked():
        entries, tampered = prio_stored()
        if not tampered and e in entries:
            prio_log("expired", e, f"PR is {state}", by="gh")
            prio_save([x for x in entries if x != e])


def prio_list():
    """(entries in force now, tampered). Ended ones are left out, tampered means nobody."""
    with locked():
        entries, tampered = prio_stored()
    live = []
    for e in entries:  # outside the lock: gh may take seconds
        if e["pr"]:
            state = pr_state(e["pr"])
            if state in ("OPEN", "gh?"):
                live.append(dict(e, gh=state == "OPEN"))
            else:
                prio_expire(e, state)
        elif e["until"] > time.time():
            live.append(e)
    return live, tampered


def prio_rows(entries, tampered, now):
    rows = [("PRIO LIST TAMPERED: nobody is high until the next prio add/drop", True)] if tampered else []
    for e in entries:
        until = (f"until #{e['pr']} merges" + ("" if e["gh"] else "  gh?") if e["pr"]
                 else f"until {stamp(e['until'])} ({age(e['until'] - now)} left)")
        rows.append((f"high: {e['who']}  {until}", False))
    try:
        rows.append(("last: " + (DIR / "prio-log").read_text().splitlines()[-1], False))
    except (OSError, IndexError):
        pass
    return rows


def prio(argv):
    usage = "use: prio list | prio add <who> (--until-merged <PR> | --for <dur>) --why <text> | prio drop <who> --why <text>"
    if argv == ["list"]:
        entries, tampered = prio_list()
        for text, red in prio_rows(entries, tampered, time.time()) or [("nobody", False)]:
            print(red_text(clean(text)) if red and sys.stdout.isatty() else clean(text))
        return
    if len(argv) < 2 or argv[0] not in ("add", "drop") or len(argv) % 2:
        die(usage)
    action, who, rest = argv[0], argv[1], argv[2:]
    o = dict(zip(rest[::2], rest[1::2]))
    allowed = {"--why", "--until-merged", "--for"} if action == "add" else {"--why"}
    why = o.get("--why", "").strip()
    if len(o) != len(rest) // 2 or not set(o) <= allowed or not why or who.startswith("-") or who != clean(who).strip():
        die(usage)
    # a speed bump, not security: every chat is the same Unix user and could set this or edit the files
    if os.environ.get("RUN_WHO") != "orchestrator" and not sys.stdin.isatty():
        die("only the orchestrator (RUN_WHO=orchestrator) or the user in a terminal may change the prio list")
    e = {"who": who, "until": None, "pr": None}
    if action == "add":
        if ("--until-merged" in o) == ("--for" in o):
            die("prio add needs exactly one of --until-merged <PR> and --for <dur>")
        if "--for" in o:
            span = duration(o["--for"])
            if not span:
                die(f"--for takes a time like 90s, 15m or 12h, not {o['--for']!r}")
            e["until"] = time.time() + span
        else:
            if not (o["--until-merged"].isdecimal() and int(o["--until-merged"])):
                die(f"--until-merged takes a PR number, not {o['--until-merged']!r}")
            e["pr"] = int(o["--until-merged"])
            if not REPO:
                die("--until-merged needs RUN_REPO=owner/name; or use --for <dur>")
            state = ask_gh(e["pr"])  # asked now, so a mistyped number never lingers
            if state == "gh?":
                die(f"gh unreachable; use --for <dur> (or there is no PR #{e['pr']})")
            if state != "OPEN":
                die(f"PR #{e['pr']} is {state}, not OPEN")
    with locked():
        entries, tampered = prio_stored()  # tampered: starts from empty, and the save below heals it
        kept = [x for x in entries if x["who"] != who and (x["pr"] or x["until"] > time.time())]
        if action == "add":
            kept.append(e)
        elif not tampered and all(x["who"] != who for x in entries):
            die(f"{who!r} is not on the prio list")
        prio_log(action, e, why)  # first: a change is never saved without its line
        prio_save(kept)
    print(f"prio {action} {who}: done" + (" (the tampered list was replaced)" if tampered else ""))


def parse(argv):
    o = {"threads": None, "who": None, "log": None, "hang": None, "prio": None}
    while argv and argv[0] != "--":
        k = argv.pop(0)
        if not k.startswith("--") or k[2:] not in o or not argv:
            die(f"bad argument {k!r}\n{__doc__}")
        o[k[2:]] = argv.pop(0)
    cmd = argv[1:]
    if not cmd or not o["who"] or not o["threads"]:
        die(f"need --threads, --who and -- <cmd>\n{__doc__}")
    size, everything = POOL, o["threads"] == "all"
    if not everything and not (o["threads"].isdigit() and 1 <= int(o["threads"]) <= size):
        die(f"--threads must be 1..{size} or all, got {o['threads']}")
    if o["prio"] not in (None, "merge", "high"):
        die("--prio takes only 'merge' or 'high'")
    if o["prio"] == "high":
        entries, tampered = prio_list()
        if all(e["who"] != o["who"] for e in entries):
            why = "the list is TAMPERED, so nobody is" if tampered else "see run.sh prio list"
            die(f"--prio high is not allowed for --who {o['who']!r}: not on the prio list ({why})")
    hang = duration(o["hang"] or (HANG if o["log"] else "0"))
    if hang is None:
        die(f"--hang takes 0, or a time like 90s, 15m or 1h, not {o['hang']!r}")
    if hang and not o["log"]:
        die("--hang needs --log: it watches that file or folder")
    o["hang"] = hang
    return None if everything else int(o["threads"]), o, cmd  # None: the whole pool


def child_env(n, token):
    env = dict(os.environ, RUN_GRANT=token, RUN_THREADS=str(n),
               OMP_NUM_THREADS="1", OPENBLAS_NUM_THREADS="1", MKL_NUM_THREADS="1")
    # always split, whatever the command: any script may start a parallel ci, which runs JOBS programs at once
    jobs = env.get("JOBS") or str(min(4, max(1, n // 2)))
    if not jobs.isdigit() or int(jobs) < 1:
        die(f"JOBS must be a positive number, got {jobs!r}")
    jobs = min(int(jobs), n)
    env["JOBS"] = str(jobs)
    env.setdefault("LP_NUM_THREADS", str(n // jobs))  # the caller's own value wins
    return env


def run(argv):
    asked, o, cmd = parse(argv)
    n = asked or POOL
    try:
        wait_max = float(os.environ.get("RUN_WAIT_MAX", 3600))
    except ValueError:
        die("RUN_WAIT_MAX must be a number of seconds")
    token = secrets.token_hex(8)
    env = child_env(n, token)
    me = [os.getpid(), proc_start(os.getpid())]
    entry = {"token": token, "who": o["who"], "threads": n, "pids": [me], "since": time.time(), "cmd": cmd,
             "log": o["log"] and os.path.abspath(o["log"]), "hang": o["hang"], "merge": o["prio"] == "merge",
             "high": o["prio"] == "high"}
    with ledger() as d:
        if live_grant(d):  # waiting here while holding threads can deadlock the queue
            die("already inside a grant; run the command directly, or ask for all its threads in the outer run.sh")
        q = d["queue"]
        # merges first, then highs, then the rest; FIFO within each (entries from older code have no "high")
        ahead = sum(w["merge"] or (entry["high"] and w.get("high", False)) for w in q)
        q.insert(ahead if entry["merge"] or entry["high"] else len(q), entry)

    t0 = said = time.monotonic()
    first = True
    while True:
        with ledger() as d:
            place = next((i for i, w in enumerate(d["queue"]) if w["token"] == token), None)
            if place is None:
                die("my queue entry vanished (ledger removed?)", 75)
            now = time.time()
            mark = next((m for w, m in startable(d, POOL, now) if w["token"] == token), None)
            if mark is not None:
                granted = now  # the hang and timeout clocks start here
                d["grants"].append(dict(d["queue"].pop(place), since=granted, **({"bf": mark} if mark else {})))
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
                os.killpg(child.pid, sig)  # the command leads its own group

    code, silent = 127, None
    try:
        for s in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
            signal.signal(s, forward)
        try:
            child = subprocess.Popen(cmd, env=env, close_fds=False, start_new_session=True)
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
            code, silent = wait_watched(child, entry, granted)
    finally:
        with ledger() as d:
            d["grants"] = [g for g in d["grants"] if g["token"] != token]
    code = 128 - code if code < 0 else code
    if silent is not None:
        record_hang(entry, silent)
        print(f"run.sh: HUNG {o['who']} after {age(silent)} silent", file=sys.stderr, flush=True)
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
    elif argv[:1] == ["prio"]:
        prio(argv[1:])
    else:
        run(argv)


main(sys.argv[1:])
