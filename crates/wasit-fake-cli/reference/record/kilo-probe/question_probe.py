#!/usr/bin/env python3
"""Record Kilo's built-in `question` tool over ACP + HTTP/SSE, against the real `kilo` binary.

Scenarios:
  reply   question.asked -> GET /question -> POST /question/{id}/reply -> question.replied -> tool completes
  reject  question.asked -> GET /question -> POST /question/{id}/reject -> question.rejected -> tool completes

Writes, under the fixture directory (default crates/wasit-fake-cli/reference/kilo/):
  question_<scenario>.acp.jsonl   ACP stdio lines (dir: proc | in | out), same envelope as subagent_*.acp.jsonl
  question_<scenario>.sse.jsonl   every line of GET /global/event (dir: sse), same envelope as subagent_*.sse.jsonl
  question_<scenario>.http.jsonl  one line per HTTP exchange the recorder makes (dir: http)

Isolation: everything runs under $E2E (default /tmp/kilo/qprobe): HOME and XDG_* point at $E2E/home,
the working directory is $E2E/work, and the model is the scripted provider from fake_openai_server.py
on 127.0.0.1:18090 (start it first with `E2E=... ./run.sh fake`). This script does NOT use drive.py and
does NOT disable the question tool: the config written by `run.sh env` leaves `question` enabled.
Paths under $E2E are replaced by $PROBE in the output (the work dir by $PROBE/fixture).

Usage: E2E=/tmp/kilo/qprobe python3 question_probe.py reply|reject [--port 4111] [--answer Blue]
"""

import argparse
import json
import os
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
FIXTURE_DIR = os.path.abspath(os.path.join(HERE, "..", "..", "kilo"))
KILO_BIN = os.environ.get("KILO_BIN", "/home/user/.kilo/bin/kilo")
E2E = os.environ.get("E2E", "/tmp/kilo/qprobe")
WORK = os.path.join(E2E, "work")
PROMPT = "[[QUESTION]] Ask me which color to use, then finish."
PROMPT_TIMEOUT_S = 90.0


class Rec:
    """Collects content lines per stream with a monotonic millisecond clock."""

    def __init__(self, label):
        self.label = label
        self.t0 = time.time()
        self.lock = threading.Lock()
        self.lines = {"acp": [], "sse": [], "http": []}

    def add(self, stream, dir_, msg):
        with self.lock:
            entry = {"dir": dir_, "t": int(round((time.time() - self.t0) * 1000)), "proc": self.label, "msg": msg}
            self.lines[stream].append(entry)

    def add_proc(self, stream, event, **kw):
        self.add(stream, "proc", dict(event=event, **kw))


def sanitize(obj):
    text = json.dumps(obj, ensure_ascii=False, separators=(",", ":"))
    text = text.replace(WORK, "$PROBE/fixture").replace(E2E, "$PROBE")
    return json.loads(text)


def http_call(rec, method, path, body=None, timeout=30):
    url = "http://127.0.0.1:%d%s" % (PORT, path)
    data = None if body is None else json.dumps(body).encode("utf-8")
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("x-opencode-directory", WORK)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    status, resp_text = None, ""
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            status, resp_text = r.status, r.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        status, resp_text = e.code, e.read().decode("utf-8", "replace")
    try:
        resp = json.loads(resp_text) if resp_text else None
    except json.JSONDecodeError:
        resp = resp_text
    rec.add("http", "http", {"method": method, "path": path, "request": body, "status": status, "response": resp})
    return status, resp


def sse_thread(rec, state):
    """Reads GET /global/event line by line. Records every line; signals question events."""
    url = "http://127.0.0.1:%d/global/event?directory=%s" % (PORT, WORK)
    req = urllib.request.Request(url)
    req.add_header("x-opencode-directory", WORK)
    req.add_header("Accept", "text/event-stream")
    try:
        with urllib.request.urlopen(req, timeout=None) as r:
            for raw in r:
                line = raw.decode("utf-8", "replace").rstrip("\r\n")
                if not line.startswith("data:"):
                    continue
                payload = line[len("data:"):].strip()
                try:
                    msg = json.loads(payload)
                except json.JSONDecodeError:
                    msg = {"raw": payload}
                rec.add("sse", "sse", msg)
                ptype = (msg.get("payload") or {}).get("type") if isinstance(msg, dict) else None
                if ptype in ("question.asked", "question.replied", "question.rejected"):
                    state.setdefault(ptype, threading.Event())
                    state[ptype + ".payload"] = msg
                    state.setdefault(ptype + ".ev", threading.Event()).set()
    except Exception as e:  # stream closed when kilo is stopped
        rec.add_proc("sse", "sse_closed", error=str(e))


def acp_reader(rec, proc, responses, server_requests):
    for raw in proc.stdout:
        line = raw.rstrip("\n")
        if not line:
            continue
        try:
            msg = json.loads(line)
        except json.JSONDecodeError:
            rec.add("acp", "out", {"raw": line})
            continue
        rec.add("acp", "out", msg)
        if "id" in msg and ("result" in msg or "error" in msg) and "method" not in msg:
            responses[msg["id"]] = msg
        elif "method" in msg and "id" in msg:
            server_requests.append(msg)


def acp_send(rec, proc, msg):
    rec.add("acp", "in", msg)
    proc.stdin.write(json.dumps(msg) + "\n")
    proc.stdin.flush()


def wait_key(responses, key, timeout):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if key in responses:
            return responses[key]
        time.sleep(0.05)
    raise RuntimeError("timeout waiting for ACP response %r" % (key,))


def wait_event(state, name, timeout):
    ev = state.setdefault(name + ".ev", threading.Event())
    if not ev.wait(timeout):
        raise RuntimeError("timeout waiting for SSE event %s" % name)
    return state[name + ".payload"]


PORT = None


def main():
    global PORT
    ap = argparse.ArgumentParser()
    ap.add_argument("scenario", choices=["reply", "reject"])
    ap.add_argument("--port", type=int, default=4111)
    ap.add_argument("--answer", default="Blue")
    ap.add_argument("--out", default=FIXTURE_DIR)
    args = ap.parse_args()
    PORT = args.port
    rec = Rec(args.scenario)

    env = dict(os.environ)
    env.update({
        "HOME": os.path.join(E2E, "home"),
        "XDG_CONFIG_HOME": os.path.join(E2E, "home/.config"),
        "XDG_DATA_HOME": os.path.join(E2E, "home/.local/share"),
        "XDG_CACHE_HOME": os.path.join(E2E, "home/.cache"),
        "XDG_STATE_HOME": os.path.join(E2E, "home/.local/state"),
        "KILO_DISABLE_AUTOUPDATE": "1",
        # Explicit, not inherited from the shell: the question tool is gated on this in Kilo's
        # registry, and Wasit's Kilo driver sets it too (crates/wasit-opencode `AcpDescriptor::env`).
        "KILO_ENABLE_QUESTION_TOOL": "true",
        "PATH": os.path.dirname(KILO_BIN) + ":/usr/local/bin:/usr/bin:/bin",
    })
    env.pop("KILO_EXPERIMENTAL_BACKGROUND_SUBAGENTS", None)
    err_log = open(os.path.join(E2E, "kilo_%s.stderr.log" % args.scenario), "w")
    proc = subprocess.Popen(
        [KILO_BIN, "acp", "--port", str(PORT), "--hostname", "127.0.0.1", "--cwd", WORK],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=err_log, env=env, text=True, cwd=WORK,
    )
    version = subprocess.run([KILO_BIN, "--version"], capture_output=True, text=True, env=env).stdout.strip()
    rec.add_proc("acp", "start", port=PORT, pid=proc.pid, bin=KILO_BIN, kilo_version=version,
                 env=["KILO_DISABLE_AUTOUPDATE", "KILO_ENABLE_QUESTION_TOOL"], scenario=args.scenario)
    responses, server_requests = {}, []
    state = {}

    # Wait for the HTTP server (same port as ACP's --port).
    up = False
    for _ in range(300):
        try:
            with urllib.request.urlopen("http://127.0.0.1:%d/global/health" % PORT, timeout=2) as r:
                up = r.status == 200
                break
        except Exception:
            time.sleep(0.1)
    if not up:
        proc.kill()
        raise SystemExit("kilo HTTP server did not come up on %d" % PORT)
    health = http_call(rec, "GET", "/global/health")

    threading.Thread(target=sse_thread, args=(rec, state), daemon=True).start()
    threading.Thread(target=acp_reader, args=(rec, proc, responses, server_requests), daemon=True).start()
    time.sleep(0.5)  # let the SSE subscription attach before the session starts

    acp_send(rec, proc, {"jsonrpc": "2.0", "id": 1, "method": "initialize",
                         "params": {"protocolVersion": 1, "clientCapabilities": {
                             "fs": {"readTextFile": False, "writeTextFile": False}, "terminal": False}}})
    wait_key(responses, 1, 30)
    acp_send(rec, proc, {"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": {"cwd": WORK, "mcpServers": []}})
    sess = wait_key(responses, 2, 60)["result"]["sessionId"]

    acp_send(rec, proc, {"jsonrpc": "2.0", "id": 3, "method": "session/prompt", "params": {
        "sessionId": sess, "prompt": [{"type": "text", "text": PROMPT}]}})

    asked = wait_event(state, "question.asked", PROMPT_TIMEOUT_S)
    qid = asked["payload"]["properties"]["id"]
    rec.add_proc("acp", "question_asked_observed", id=qid)
    listed = http_call(rec, "GET", "/question")

    if args.scenario == "reply":
        status, body = http_call(rec, "POST", "/question/%s/reply" % qid,
                                 {"answers": [[args.answer]]})
        replied = wait_event(state, "question.replied", 30)
    else:
        status, body = http_call(rec, "POST", "/question/%s/reject" % qid)
        replied = wait_event(state, "question.rejected", 30)

    prompt_resp = wait_key(responses, 3, PROMPT_TIMEOUT_S)
    time.sleep(0.5)
    after = http_call(rec, "GET", "/question")

    rec.add_proc("acp", "server_requests_seen", count=len(server_requests))
    for sr in server_requests:
        rec.add("acp", "out", sr)
    proc.terminate()  # only the PID started above
    try:
        proc.wait(10)
    except subprocess.TimeoutExpired:
        proc.kill()
    rec.add_proc("acp", "exit", code=proc.returncode)
    err_log.close()

    os.makedirs(args.out, exist_ok=True)
    stem = os.path.join(args.out, "question_%s" % args.scenario)
    for stream, suffix in (("acp", "acp"), ("sse", "sse"), ("http", "http")):
        with open("%s.%s.jsonl" % (stem, suffix), "w", encoding="utf-8") as f:
            for entry in rec.lines[stream]:
                f.write(json.dumps(sanitize(entry), ensure_ascii=False) + "\n")
    summary = {
        "scenario": args.scenario, "session": sess, "question_id": qid,
        "reply_status": status, "reply_body_sent": {"answers": [[args.answer]]} if args.scenario == "reply" else None,
        "reply_response": body, "event_after": replied.get("payload", {}).get("type"),
        "prompt_result": prompt_resp.get("result"), "prompt_error": prompt_resp.get("error"),
        "health": health[1], "list_before": listed[1], "list_after": after[1],
    }
    print(json.dumps(sanitize(summary), indent=1, ensure_ascii=False))


if __name__ == "__main__":
    sys.exit(main())
