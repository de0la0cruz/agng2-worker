#!/usr/bin/env python3
"""Ollama play test: start this app locally and let a local Qwen model drive it.

The model only chooses among the real actions listed in play/scenario.json; each
action is a real request to the locally running app. The session passes only
when every required action succeeded. Results go to play/results/ (and, when
present, ~/.edgar-ai-apps/agng2-play/ so a heartbeat emitter can read them).

Standard library only. No keys, no network beyond localhost.

Usage:
  python3 play/ollama_play.py [--model qwen2.5:7b-instruct] [--workspace DIR]

Environment:
  OLLAMA_HOST            default http://127.0.0.1:11434
  OLLAMA_PLAY_MODEL      default qwen2.5:7b-instruct
  AGNG2_PLAY_WORKSPACE   parent workspace that provides shared packages
                         (only for scenarios with "workspace_app_dir")
  AGNG2_PLAY_HOST        host label recorded in the result (studio/mini/air/box)
"""
from __future__ import annotations

import argparse
import datetime as dt
import http.cookiejar
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

PLAY = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(PLAY)
RESULTS = os.path.join(PLAY, "results")
SHARED_RESULTS = os.path.expanduser("~/.edgar-ai-apps/agng2-play")
DEFAULT_WORKSPACE = os.path.expanduser("~/.edgar-ai-apps/play-stage/mono")


def now():
    return dt.datetime.now().astimezone()


def iso(t=None):
    return (t or now()).isoformat(timespec="seconds")


def host_label():
    v = os.environ.get("AGNG2_PLAY_HOST") or os.environ.get("EDGAR_HOST")
    if v:
        return v
    try:
        if sys.platform == "darwin":
            n = subprocess.check_output(["scutil", "--get", "ComputerName"], text=True,
                                        stderr=subprocess.DEVNULL).lower()
        else:
            n = "box"
    except Exception:
        n = "unknown"
    for k in ("studio", "mini", "air"):
        if k in n:
            return k
    return "macbook" if "macbook" in n else ("box" if n == "box" else "unknown")


def git_head():
    try:
        return subprocess.check_output(["git", "rev-parse", "--short", "HEAD"], cwd=REPO, text=True,
                                       stderr=subprocess.DEVNULL).strip()
    except Exception:
        return None


def port_open(port):
    with socket.socket() as s:
        s.settimeout(0.5)
        return s.connect_ex(("127.0.0.1", port)) == 0


def expand(v, ctx):
    if isinstance(v, str):
        return v.format(**ctx)
    if isinstance(v, list):
        return [expand(x, ctx) for x in v]
    if isinstance(v, dict):
        return {k: expand(x, ctx) for k, x in v.items()}
    return v


class App:
    """Local HTTP client with a cookie jar, Origin and CSRF echo for mutations."""

    def __init__(self, base, csrf_cookie=None):
        self.base = base.rstrip("/")
        self.jar = http.cookiejar.CookieJar()
        self.opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(self.jar),
                                                  NoRedirect())
        self.csrf_cookie = csrf_cookie

    def call(self, method, path, body=None, timeout=120):
        url = self.base + path
        data = None
        headers = {"User-Agent": "agng2-ollama-play/1.0", "Accept": "*/*"}
        if body is not None:
            data = json.dumps(body).encode()
            headers["content-type"] = "application/json"
        if method != "GET":
            headers["Origin"] = self.base
            if self.csrf_cookie:
                for c in self.jar:
                    if c.name == self.csrf_cookie:
                        headers["x-csrf-token"] = c.value
        req = urllib.request.Request(url, data=data, method=method, headers=headers)
        t0 = time.time()
        try:
            with self.opener.open(req, timeout=timeout) as r:
                status, text, loc = r.status, r.read(16000000).decode("utf-8", "replace"), r.headers.get("location")
        except urllib.error.HTTPError as e:
            status, text, loc = e.code, e.read(20000).decode("utf-8", "replace"), e.headers.get("location")
        except Exception as e:
            return {"status": None, "text": "", "error": e.__class__.__name__, "ms": int((time.time() - t0) * 1000)}
        return {"status": status, "text": text, "location": loc, "error": None,
                "ms": int((time.time() - t0) * 1000)}


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *a, **k):
        return None


def check(action, res):
    """Return (ok, note). Notes never include response bodies beyond short facts."""
    exp = action.get("expect", {})
    st = res["status"]
    if st is None:
        return False, "unreachable (%s)" % res.get("error")
    want = exp.get("status", [200])
    if st not in want:
        return False, "HTTP %s (wanted %s)%s" % (st, want, (" -> " + res["location"]) if res.get("location") else "")
    text = res["text"]
    for needle in exp.get("contains", []):
        if needle not in text:
            return False, "HTTP %s but missing %r" % (st, needle)
    if exp.get("title_not"):
        m = re.search(r"<title>(.*?)</title>", text, re.I | re.S)
        title = (m.group(1).strip() if m else "")
        if re.search(exp["title_not"], title, re.I):
            return False, "HTTP %s but title %r looks like an error page" % (st, title)
    js = None
    seen = []
    if exp.get("json"):
        try:
            js = json.loads(text)
        except Exception:
            return False, "HTTP %s but body is not JSON" % st
        for key, val in exp["json"].items():
            cur = js
            for part in key.split("."):
                if isinstance(cur, dict) and part in cur:
                    cur = cur[part]
                elif isinstance(cur, list) and part.isdigit() and int(part) < len(cur):
                    cur = cur[int(part)]
                else:
                    return False, "HTTP %s but JSON has no %s" % (st, key)
            if not isinstance(cur, (dict, list)):
                seen.append("%s=%s" % (key, json.dumps(cur)[:40]))
            if val == "*":
                continue
            if isinstance(val, dict) and "len_gte" in val:
                if not hasattr(cur, "__len__") or len(cur) < val["len_gte"]:
                    return False, "%s has %s items (wanted >= %s)" % (key, len(cur) if hasattr(cur, "__len__") else "?", val["len_gte"])
            elif cur != val:
                return False, "%s=%r (wanted %r)" % (key, cur, val)
    m = re.search(r"<title>(.*?)</title>", text, re.I | re.S)
    note = "HTTP %s" % st
    if m:
        note += " title=%r" % re.sub(r"\s+", " ", m.group(1)).strip()[:80]
    elif js is not None:
        note += " json keys=%s" % ",".join(sorted(js.keys())[:8]) if isinstance(js, dict) else " json"
    if seen:
        # Tell the player what was confirmed, so it can move on.
        note += " confirmed " + " ".join(seen)
    return True, note


def ollama_chat(base, model, messages, timeout=int(os.environ.get("OLLAMA_PLAY_TIMEOUT", "180"))):
    body = {"model": model, "messages": messages, "stream": False, "format": "json",
            "options": {"temperature": 0, "seed": 7, "num_ctx": 8192}}
    req = urllib.request.Request(base.rstrip("/") + "/api/chat", data=json.dumps(body).encode(),
                                 headers={"content-type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as r:
        out = json.loads(r.read().decode())
    return (out.get("message") or {}).get("content", "")


def start_processes(sc, ctx, log_dir, procs):
    for st in sc.get("start", []):
        cmd = expand(st["cmd"], ctx)
        cwd = expand(st.get("cwd", "{repo}"), ctx)
        env = dict(os.environ)
        env.update(expand(st.get("env", {}), ctx))
        logf = open(os.path.join(log_dir, "%s.log" % st["name"]), "w")
        if st.get("port") and port_open(st["port"]):
            raise RuntimeError("port %s already in use; stop whatever holds it and re-run" % st["port"])
        p = subprocess.Popen(cmd, cwd=cwd, env=env, stdout=logf, stderr=subprocess.STDOUT,
                             start_new_session=True)
        rec = {"name": st["name"], "proc": p, "log": logf.name, "kind": st.get("kind", "server")}
        deadline = time.time() + st.get("timeout", 120)
        if rec["kind"] == "boot":
            # A real entry point that must start, print its ready line and exit 0.
            try:
                p.wait(timeout=st.get("timeout", 120))
            except subprocess.TimeoutExpired:
                stop([rec])
                raise RuntimeError("%s did not finish booting in time" % st["name"])
            logf.flush()
            text = open(logf.name, encoding="utf-8", errors="replace").read()
            if p.returncode != 0 or not re.search(st["ready_log"], text):
                raise RuntimeError("%s exited %s without its ready line" % (st["name"], p.returncode))
            rec["note"] = "booted and exited 0 with its ready line"
            procs.append(rec)
            continue
        procs.append(rec)
        url = expand(st["ready_url"], ctx)
        while time.time() < deadline:
            if p.poll() is not None:
                raise RuntimeError("%s exited early with %s" % (st["name"], p.returncode))
            try:
                req = urllib.request.Request(url, headers={"User-Agent": "agng2-ollama-play/1.0"})
                with urllib.request.build_opener(NoRedirect()).open(req, timeout=60) as r:
                    if r.status < 500:
                        break
            except urllib.error.HTTPError as e:
                if e.code < 500:
                    break
            except Exception:
                pass
            time.sleep(1)
        else:
            raise RuntimeError("%s did not become ready at %s" % (st["name"], url))
        rec["note"] = "serving on localhost"



def stop(procs):
    for rec in procs:
        p = rec["proc"]
        # Stop the whole process group (dev servers fork children).
        try:
            os.killpg(p.pid, signal.SIGTERM)
        except Exception:
            pass
        try:
            p.wait(timeout=15)
        except subprocess.TimeoutExpired:
            pass
        time.sleep(1)
        try:
            os.killpg(p.pid, signal.SIGKILL)
        except Exception:
            pass


def overlay(sc, ws):
    """Copy this repo's tracked files into the workspace app folder so the code played is this repo's."""
    dest = os.path.join(ws, sc["workspace_app_dir"])
    files = subprocess.check_output(["git", "ls-files"], cwd=REPO, text=True).splitlines()
    for root, _dirs, names in os.walk(PLAY):
        for nm in names:
            rel = os.path.relpath(os.path.join(root, nm), REPO)
            if rel not in files:
                files.append(rel)
    n = 0
    for f in files:
        if f.startswith("play/results/"):
            continue
        src = os.path.join(REPO, f)
        if not os.path.isfile(src):
            continue
        tgt = os.path.join(dest, f)
        os.makedirs(os.path.dirname(tgt), exist_ok=True)
        shutil.copy2(src, tgt)
        n += 1
    return dest, n


def write_result(sc, result):
    os.makedirs(RESULTS, exist_ok=True)
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    name = "%s-%s-%s.json" % (sc["slug"], result["host"], stamp)
    text = json.dumps(result, indent=2, sort_keys=True) + "\n"
    for d in (RESULTS,):
        with open(os.path.join(d, name), "w") as fh:
            fh.write(text)
        with open(os.path.join(d, "latest-%s.json" % result["host"]), "w") as fh:
            fh.write(text)
    if os.path.isdir(os.path.dirname(SHARED_RESULTS)):
        os.makedirs(SHARED_RESULTS, exist_ok=True)
        with open(os.path.join(SHARED_RESULTS, "%s.latest.json" % sc["slug"]), "w") as fh:
            fh.write(text)
        with open(os.path.join(SHARED_RESULTS, "history.jsonl"), "a") as fh:
            fh.write(json.dumps(result, sort_keys=True) + "\n")
    return name


SYSTEM = (
    "You are testing a locally running app as its user. Each turn you pick exactly ONE action "
    "from the menu to move toward the goal, based on what happened so far. Reply with JSON only: "
    '{"action": "<menu name>", "reason": "<short reason>"}. Reply {"action": "done", "reason": "..."} '
    "only when the goal is complete. Never invent action names."
)


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--model", default=os.environ.get("OLLAMA_PLAY_MODEL", "qwen2.5:7b-instruct"))
    ap.add_argument("--workspace", default=os.environ.get("AGNG2_PLAY_WORKSPACE", DEFAULT_WORKSPACE))
    ap.add_argument("--ollama", default=os.environ.get("OLLAMA_HOST", "http://127.0.0.1:11434"))
    args = ap.parse_args(argv)
    if not args.ollama.startswith("http"):
        args.ollama = "http://" + args.ollama
    sc = json.load(open(os.path.join(PLAY, "scenario.json")))
    started = now()
    result = {
        "schema": "agng2.play.v1", "slug": sc["slug"], "pass": False, "model": args.model,
        "host": host_label(), "repo_head": git_head(), "started_at": iso(started),
        "started_at_utc": started.astimezone(dt.timezone.utc).isoformat(timespec="seconds"),
        "goal": sc["goal"], "required": sc["required"], "boot": [], "steps": [], "notes": [],
    }
    log_dir = os.path.join(os.path.expanduser("~/.edgar-ai-apps/play-stage/logs"), sc["slug"])
    os.makedirs(log_dir, exist_ok=True)
    ctx = {"repo": REPO, "play": PLAY, "tmp": os.path.join(log_dir, "tmp"), "host": result["host"]}
    os.makedirs(ctx["tmp"], exist_ok=True)
    procs = []
    done_ok = set()
    try:
        if sc.get("workspace_app_dir"):
            if not os.path.isfile(os.path.join(args.workspace, "pnpm-workspace.yaml")) or \
                    not os.path.isdir(os.path.join(args.workspace, "node_modules")):
                raise RuntimeError("parent workspace with installed packages not found on this host")
            app_dir, n = overlay(sc, args.workspace)
            ctx["app"] = app_dir
            result["notes"].append("overlaid %d tracked files of this repo into the workspace app folder" % n)
        if sc.get("clone_self"):
            # Play a fresh clone, never the live working copy (its runtime state stays untouched).
            dest = os.path.join(ctx["tmp"], "clone")
            if os.path.isdir(dest):
                shutil.move(dest, dest + ".old-%d" % int(time.time()))
            subprocess.check_call(["git", "clone", "-q", REPO, dest])
            ctx["app"] = dest
            result["notes"].append("played a fresh git clone of HEAD, not the live working copy")
        try:
            tags = json.loads(urllib.request.urlopen(args.ollama.rstrip("/") + "/api/tags", timeout=10).read())
            names = [m["name"] for m in tags.get("models", [])]
        except Exception as e:
            raise RuntimeError("Ollama not reachable (%s)" % e.__class__.__name__)
        if args.model not in names:
            raise RuntimeError("model %s not installed in Ollama" % args.model)
        start_processes(sc, ctx, log_dir, procs)
        result["boot"] = [{"name": r["name"], "kind": r["kind"], "note": r.get("note")} for r in procs]
        app = App(expand(sc["base_url"], ctx), sc.get("csrf_cookie"))
        actions = sc["actions"]
        menu = "\n".join("- %s: %s" % (k, v["describe"]) for k, v in actions.items())
        history = []
        invalid = 0
        for step in range(1, sc.get("max_steps", 14) + 1):
            hist = "\n".join(history[-12:]) or "(nothing yet)"
            msgs = [{"role": "system", "content": SYSTEM},
                    {"role": "user", "content": "GOAL: %s\n\nMENU:\n%s\n\nSO FAR:\n%s\n\nPick the next action." % (sc["goal"], menu, hist)}]
            t0 = time.time()
            raw = ollama_chat(args.ollama, args.model, msgs)
            think_ms = int((time.time() - t0) * 1000)
            try:
                choice = json.loads(raw)
                name = str(choice.get("action", "")).strip()
                reason = str(choice.get("reason", ""))[:200]
            except Exception:
                name, reason = "", "unparseable reply"
            if name == "done":
                result["steps"].append({"n": step, "action": "done", "reason": reason, "think_ms": think_ms})
                break
            if name not in actions:
                invalid += 1
                result["steps"].append({"n": step, "action": name[:60], "valid": False, "reason": reason, "think_ms": think_ms})
                history.append("%d. %s -> not on the menu" % (step, name[:40]))
                if invalid >= 4:
                    break
                continue
            a = actions[name]
            res = app.call(a["method"], expand(a["path"], ctx), expand(a.get("body"), ctx) if "body" in a else None)
            ok, note = check(a, res)
            if ok:
                done_ok.add(name)
            result["steps"].append({"n": step, "action": name, "valid": True, "reason": reason,
                                    "method": a["method"], "path": a["path"], "status": res["status"],
                                    "ok": ok, "note": note, "ms": res["ms"], "think_ms": think_ms})
            history.append("%d. %s -> %s (%s)" % (step, name, "OK" if ok else "FAILED", note[:120]))
        missing = [r for r in sc["required"] if r not in done_ok]
        result["missing"] = missing
        result["invalid_choices"] = invalid
        result["pass"] = not missing
        if missing:
            result["notes"].append("required actions not completed: %s" % ", ".join(missing))
    except Exception as e:
        result["notes"].append("error: %s" % str(e)[:300])
        result["missing"] = result.get("missing", [r for r in sc["required"] if r not in done_ok])
    finally:
        stop(procs)
    fin = now()
    result["finished_at"] = iso(fin)
    result["duration_s"] = int((fin - started).total_seconds())
    name = write_result(sc, result)
    print(json.dumps({"slug": sc["slug"], "pass": result["pass"], "model": args.model, "host": result["host"],
                      "steps": len(result["steps"]), "missing": result.get("missing"), "result": "play/results/" + name,
                      "notes": result["notes"]}, indent=1))
    return 0 if result["pass"] else 1


if __name__ == "__main__":
    sys.exit(main())
