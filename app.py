#!/usr/bin/env python3
"""GC Forwarder web panel - MULTI-ACCOUNT. Each Instagram account has its own
connection, message, targets, delay, log and Start/Stop. Accounts run
independently; nothing is shared or synchronised between them.

Env vars: PANEL_PASSWORD (required), SECRET_KEY (recommended),
          IG_SESSIONIDS (optional, comma-separated, auto-connect on boot),
          MAX_ACCOUNTS (default 10), PORT (set by Railway).
"""
import hmac
import json
import os
import random
import re
import secrets
import threading
import time
from collections import deque
from datetime import datetime
from functools import wraps

from flask import Flask, jsonify, redirect, render_template_string, request, session
from instagrapi import Client

try:
    from igrapiweb import make_ig_web_socket
    from igrapiweb.graphql import build_text_send_variables, web_graphql_call
    IGW = True
except Exception:
    IGW = False

PANEL_PASSWORD = os.environ.get("PANEL_PASSWORD", "")
if not PANEL_PASSWORD:
    raise SystemExit("Set the PANEL_PASSWORD environment variable.")

app = Flask(__name__)
app.secret_key = os.environ.get("SECRET_KEY") or secrets.token_hex(32)
app.config.update(SESSION_COOKIE_HTTPONLY=True, SESSION_COOKIE_SAMESITE="Lax",
                  SESSION_COOKIE_SECURE=bool(os.environ.get("RAILWAY_ENVIRONMENT")))

MAX_RETRIES, MIN_INTERVAL, MAX_FAIL_STREAK = 3, 0.1, 5
MAX_ACCOUNTS = int(os.environ.get("MAX_ACCOUNTS", "10"))
CUTOUT_RE = re.compile(r"cutout_photo_(\d+)")


class Account:
    def __init__(self, aid, label):
        self.id, self.label = aid, label
        self.cl, self.sid, self.user_id = None, "", ""
        self.cl_lock = threading.Lock()   # one instagrapi call at a time per account
        self.msgs, self.source = {}, ""
        self.stop = threading.Event()
        self.running, self.sent, self.max_count, self.desc = False, 0, None, ""
        self.log = deque(maxlen=200)

    def say(self, msg):
        self.log.append(f"[{datetime.now():%H:%M:%S}] {msg}")


ACCTS = {}
GLOCK = threading.RLock()


# ---------------------------------------------------------------- IG helpers
def _fmt_time(ts):
    try:
        ts = float(ts)
        return datetime.fromtimestamp(ts / 1_000_000 if ts > 1e14 else ts).strftime("%d %b %H:%M")
    except Exception:
        return ""


def find_cutout_pk(item):
    m = CUTOUT_RE.search(json.dumps(item, default=str))
    return m.group(1) if m else None


def looks_like_sticker(item):
    t = str(item.get("item_type", ""))
    return bool(find_cutout_pk(item)) or t in ("animated_media", "sticker", "placeholder") \
        or "sticker" in t or '"is_sticker": true' in json.dumps(item, default=str).lower()


def fetch_messages(cl, thread_id, limit=25):
    params = {"visual_message_return_type": "unseen", "direction": "older",
              "seq_id": "40065", "limit": str(max(limit, 20))}
    items = cl.private_request(f"direct_v2/threads/{thread_id}/", params=params)["thread"]["items"]
    me, out = str(cl.user_id or ""), []
    for it in items:
        mtype = str(it.get("item_type") or "text")
        base = {"id": str(it.get("item_id")), "is_me": str(it.get("user_id") or "") == me,
                "time": _fmt_time(it.get("timestamp"))}
        text = (it.get("text") or "").strip()
        if mtype == "text" and text:
            out.append({**base, "kind": "text", "text": text})
        elif looks_like_sticker(it):
            out.append({**base, "kind": "sticker", "text": "", "pk": find_cutout_pk(it), "type": mtype})
        if len(out) >= limit:
            break
    return out


def send_native_forward(sock, to_tid, text, from_tid, from_own):
    to_short = sock._short_thread_id(to_tid)
    variables = build_text_send_variables(to_short, text)
    variables["forwarded_from_thread_id"] = str(sock._short_thread_id(from_tid))
    variables["is_forwarded_from_own_message"] = bool(from_own)
    last = None
    for force in (False, True):
        last = web_graphql_call(sock.cookies, "text_send", variables, proxy=sock.proxy,
                                referer=f"https://www.instagram.com/direct/t/{to_tid}/",
                                tokens=sock._gql_token_bundle(force=force))
        if isinstance(last, dict) and last.get("data") and not last.get("errors"):
            return
    errs = last.get("errors") if isinstance(last, dict) else None
    detail = str(errs[0].get("message")) if errs and isinstance(errs[0], dict) else "no data"
    raise RuntimeError(f"Instagram rejected the forward ({detail[:70]})")


def add_account(sid, label=""):
    sid = sid.strip().strip('"\'')
    if sid.startswith("sessionid="):
        sid = sid[len("sessionid="):]
    if not sid:
        raise ValueError("Paste a sessionid.")
    with GLOCK:
        if len(ACCTS) >= MAX_ACCOUNTS:
            raise ValueError(f"Account limit reached ({MAX_ACCOUNTS}).")
    cl = Client()
    cl.login_by_sessionid(sid)
    with GLOCK:
        for a in ACCTS.values():
            if a.user_id == str(cl.user_id):
                raise ValueError(f"That account is already added as '{a.label}'.")
        acc = Account(secrets.token_hex(4), label.strip()[:30] or str(getattr(cl, "username", "") or f"account {len(ACCTS) + 1}"))
        acc.cl, acc.sid, acc.user_id = cl, sid, str(cl.user_id)
        ACCTS[acc.id] = acc
    acc.say(f"Connected (user_id={cl.user_id})")
    return acc


# -------------------------------------------------------------------- worker
def worker(acc, msg, source, targets, mode, interval, max_count, names, rmin=20, rmax=30, rgap=30.0):
    verb = "Sent sticker" if msg["kind"] == "sticker" else ("Forwarded" if mode == "forward" else "Copied")
    sock = None
    if mode == "forward" and msg["kind"] == "text":
        try:
            sock = make_ig_web_socket(sessionid=acc.sid)
        except Exception as exc:
            acc.say(f"Native forward unavailable ({exc}); using copy mode.")
    acc.say(f"Started: {verb} every ~{interval:g}s into {len(targets)} chat(s).")
    ren = {"i": 0, "fails": 0, "on": bool(names)}

    def rename_pass():
        """Rename every target once (next name in the list), slowly: a long
        random pause between chats. Turns itself off after 2 failures."""
        if not ren["on"]:
            return
        ren["i"] += 1
        new = names[(ren["i"] - 1) % len(names)].replace("{n}", str(ren["i"]))[:100]
        for k, rtid in enumerate(targets):
            if k and acc.stop.wait(rgap * random.uniform(0.8, 1.3)):
                return
            if acc.stop.is_set():
                return
            try:
                with acc.cl_lock:
                    acc.cl.direct_thread_update_title(int(rtid), new)
                ren["fails"] = 0
                acc.say(f"Renamed {rtid} -> {new}")
            except Exception as exc:
                ren["fails"] += 1
                acc.say(f"Rename failed for {rtid}: {str(exc)[:80]}")
                if ren["fails"] >= 2:
                    ren["on"] = False
                    acc.say("Renames turned off for this run after 2 failures; sending continues.")
                    return

    sent = streak = rounds = 0
    next_at = random.randint(rmin, rmax)
    try:
        if names:
            acc.say(f"Renaming now, then again every {rmin}-{rmax} rounds.")
            rename_pass()
            acc.stop.wait(rgap)          # gap before the first send
        while not acc.stop.is_set() and (max_count is None or sent < max_count):
            for tid in targets:
                if acc.stop.is_set() or (max_count is not None and sent >= max_count):
                    break
                ok, err = False, ""
                for attempt in range(1, MAX_RETRIES + 1):
                    try:
                        with acc.cl_lock:
                            if msg["kind"] == "sticker":
                                acc.cl.direct_send_cutout_sticker(msg["pk"], thread_ids=[int(tid)])
                            elif sock:
                                send_native_forward(sock, tid, msg["text"], source, msg["is_me"])
                            else:
                                acc.cl.direct_send(msg["text"], thread_ids=[int(tid)])
                        ok = True
                        break
                    except Exception as exc:
                        err = str(exc)[:80]
                        wait = min(30 * attempt, 120)
                        acc.say(f"retry {attempt}/{MAX_RETRIES} for {tid} ({err}); waiting {wait}s")
                        if acc.stop.wait(wait):
                            break
                if ok:
                    sent, streak = sent + 1, 0
                    acc.sent = sent
                    acc.say(f"{verb} to {tid} ({sent}{'/' + str(max_count) if max_count else ''})")
                elif not acc.stop.is_set():
                    streak += 1
                    acc.say(f"Skipped {tid}: {err}")
                    if streak >= MAX_FAIL_STREAK:
                        acc.say(f"Auto-stopped: {streak} failed sends in a row. Check the account.")
                        acc.stop.set()
                        break
                # one chat at a time: pause after EVERY send
                if acc.stop.wait(max(MIN_INTERVAL, interval * random.uniform(0.9, 1.15))):
                    break
            else:  # full pass over every target finished (no break)
                rounds += 1
                if names and ren["on"] and rounds >= next_at:
                    acc.say(f"{rounds} rounds done - renaming.")
                    rename_pass()
                    rounds, next_at = 0, random.randint(rmin, rmax)
                    acc.stop.wait(rgap)
    finally:
        acc.running = False
        acc.say(f"Stopped. {sent} message(s) sent.")


# ---------------------------------------------------------------------- auth
_fails = {}


def client_ip():
    return (request.headers.get("X-Forwarded-For", request.remote_addr or "") or "").split(",")[0].strip()


def need_login(fn):
    @wraps(fn)
    def inner(*a, **k):
        if not session.get("ok"):
            if request.path.startswith("/api/"):
                return jsonify(error="Not logged in"), 401
            return redirect("/login")
        if request.method == "POST" and request.path.startswith("/api/") and not request.is_json:
            return jsonify(error="JSON required"), 400
        return fn(*a, **k)
    return inner


@app.route("/login", methods=["GET", "POST"])
def login():
    err = ""
    if request.method == "POST":
        ip = client_ip()
        count, until = _fails.get(ip, (0, 0))
        if until > time.time():
            err = "Too many attempts. Wait a minute."
        elif hmac.compare_digest(request.form.get("password", "").encode(), PANEL_PASSWORD.encode()):
            _fails.pop(ip, None)
            session["ok"] = True
            return redirect("/")
        else:
            count += 1
            _fails[ip] = (count, time.time() + 60 if count >= 5 else 0)
            time.sleep(1)
            err = "Wrong password."
    return render_template_string(LOGIN, err=err)


@app.route("/logout", methods=["POST"])
def logout():
    session.clear()
    return redirect("/login")


# ----------------------------------------------------------------------- api
def get_acc(aid):
    return ACCTS.get(aid)


@app.route("/")
@need_login
def index():
    return render_template_string(PAGE)


@app.route("/api/status")
@need_login
def status():
    with GLOCK:
        return jsonify(igw=IGW, limit=MAX_ACCOUNTS, accounts=[
            {"id": a.id, "label": a.label, "user_id": a.user_id, "running": a.running,
             "sent": a.sent, "max": a.max_count, "desc": a.desc} for a in ACCTS.values()])


@app.route("/api/accounts", methods=["POST"])
@need_login
def api_add():
    d = request.json or {}
    try:
        acc = add_account(d.get("sessionid", ""), d.get("label", ""))
    except ValueError as exc:
        return jsonify(error=str(exc)), 400
    except Exception as exc:
        return jsonify(error=f"Login failed: {str(exc)[:160]}"), 400
    return jsonify(ok=True, id=acc.id)


@app.route("/api/a/<aid>/log")
@need_login
def api_log(aid):
    acc = get_acc(aid)
    return jsonify(log=list(acc.log)[-120:]) if acc else (jsonify(error="No such account"), 404)


@app.route("/api/a/<aid>/remove", methods=["POST"])
@need_login
def api_remove(aid):
    acc = get_acc(aid)
    if not acc:
        return jsonify(error="No such account"), 404
    acc.stop.set()
    with GLOCK:
        ACCTS.pop(aid, None)
    return jsonify(ok=True)


@app.route("/api/a/<aid>/messages", methods=["POST"])
@need_login
def api_messages(aid):
    acc = get_acc(aid)
    if not acc:
        return jsonify(error="No such account"), 404
    tid = str((request.json or {}).get("thread_id", "")).strip()
    if not tid.isdigit():
        return jsonify(error="Thread ID must be numeric."), 400
    try:
        with acc.cl_lock:
            msgs = fetch_messages(acc.cl, int(tid))
    except Exception as exc:
        return jsonify(error=f"Could not fetch messages: {str(exc)[:160]}"), 400
    acc.msgs, acc.source = {m["id"]: m for m in msgs}, tid
    return jsonify(messages=msgs)


@app.route("/api/a/<aid>/start", methods=["POST"])
@need_login
def api_start(aid):
    acc = get_acc(aid)
    if not acc:
        return jsonify(error="No such account"), 404
    d = request.json or {}
    with GLOCK:
        if acc.running:
            return jsonify(error="This account already has a job running."), 400
        msg = acc.msgs.get(str(d.get("message_id")))
        if not msg:
            return jsonify(error="Load messages and pick one."), 400
        if msg["kind"] == "sticker" and not msg.get("pk"):
            return jsonify(error="That sticker type can't be re-sent yet."), 400
        targets = [t for t in re.split(r"[,\s]+", str(d.get("targets", ""))) if t.isdigit()]
        if not targets:
            return jsonify(error="Add at least one numeric target thread ID."), 400
        try:
            interval = max(MIN_INTERVAL, float(d.get("interval") or 10))
        except ValueError:
            return jsonify(error="Delay must be a number."), 400
        mc = str(d.get("max") or "").strip()
        max_count = int(mc) if mc.isdigit() and int(mc) > 0 else None
        names = [n.strip() for n in str(d.get("names", "")).splitlines() if n.strip()]
        try:
            rmin = max(1, int(d.get("rmin") or 20))
            rmax = max(rmin, int(d.get("rmax") or 30))
            rgap = max(5.0, float(d.get("rgap") or 30))
        except ValueError:
            return jsonify(error="Rename settings must be numbers."), 400
        mode = "forward" if d.get("mode") == "forward" and IGW else "copy"
        acc.stop = threading.Event()
        acc.running, acc.sent, acc.max_count = True, 0, max_count
        acc.desc = "cutout sticker" if msg["kind"] == "sticker" else msg["text"][:60]
        threading.Thread(target=worker, daemon=True,
                         args=(acc, msg, acc.source, targets, mode, interval, max_count, names, rmin, rmax, rgap)).start()
    return jsonify(ok=True)


@app.route("/api/a/<aid>/stop", methods=["POST"])
@need_login
def api_stop(aid):
    acc = get_acc(aid)
    if not acc:
        return jsonify(error="No such account"), 404
    acc.stop.set()
    return jsonify(ok=True)


@app.route("/api/stop-all", methods=["POST"])
@need_login
def api_stop_all():
    for a in list(ACCTS.values()):
        a.stop.set()
    return jsonify(ok=True)


# ------------------------------------------------------------------ templates
LOGIN = """<!doctype html><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1">
<title>Forwarder login</title>
<style>body{margin:0;min-height:100vh;display:grid;place-items:center;background:#e8edf0;font:16px system-ui,sans-serif;color:#14202b}
form{background:#fff;padding:28px;width:min(320px,86vw);border:1px solid #c5d0d8;border-radius:6px;display:grid;gap:12px}
h1{font-size:19px;margin:0}input,button{font:inherit;padding:10px;border-radius:4px;border:1px solid #9fb0bc}
button{background:#0f6b8a;color:#fff;border-color:#0f6b8a;cursor:pointer}input:focus,button:focus-visible{outline:2px solid #0f6b8a;outline-offset:2px}
.e{color:#b3261e;font-size:14px;margin:0}</style>
<form method=post><h1>Forwarder panel</h1>
<input type=password name=password placeholder=Password autofocus required>
{% if err %}<p class=e>{{err}}</p>{% endif %}<button>Log in</button></form>"""

PAGE = """<!doctype html><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1">
<title>GC Forwarder</title>
<style>
:root{--bg:#e8edf0;--card:#fff;--ink:#14202b;--mut:#5c6d7a;--line:#c5d0d8;--acc:#0f6b8a;--bad:#b3261e;--ok:#1b7a43}
@media(prefers-color-scheme:dark){:root{--bg:#10171c;--card:#182229;--ink:#e3ebf0;--mut:#8ea0ad;--line:#2b3a44;--acc:#4fb3d3;--bad:#ff8a80;--ok:#6fd49a}}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--ink);font:15px/1.45 system-ui,sans-serif}
main{max-width:780px;margin:0 auto;padding:18px 14px 60px;display:grid;gap:14px}
header{display:flex;justify-content:space-between;align-items:center;gap:10px;flex-wrap:wrap}h1{font-size:20px;margin:0}
section{background:var(--card);border:1px solid var(--line);border-radius:6px;padding:14px;display:grid;gap:10px}
h2{font-size:15px;margin:0}label{display:grid;gap:4px;color:var(--mut);font-size:13px}
input,select,textarea,button{font:inherit;color:var(--ink);background:var(--card);border:1px solid var(--line);border-radius:4px;padding:9px}
textarea{min-height:64px;resize:vertical}button{cursor:pointer}button.p{background:var(--acc);border-color:var(--acc);color:#fff}
button.d{border-color:var(--bad);color:var(--bad)}button:disabled{opacity:.5;cursor:not-allowed}
:focus-visible{outline:2px solid var(--acc);outline-offset:2px}.row{display:flex;gap:8px;flex-wrap:wrap}.row>*{flex:1 1 140px}
.tabs{display:flex;gap:6px;flex-wrap:wrap}.tabs button{flex:0 0 auto}.tabs button.sel{border-color:var(--acc);box-shadow:inset 0 -3px 0 var(--acc)}
.dot{display:inline-block;width:8px;height:8px;border-radius:50%;background:var(--line);margin-right:6px}.dot.on{background:var(--ok)}
.msgs{display:grid;gap:6px;max-height:240px;overflow:auto}.msg{display:flex;gap:8px;align-items:flex-start;padding:8px;border:1px solid var(--line);border-radius:4px;cursor:pointer}
.msg.dis{opacity:.5;cursor:not-allowed}.msg small{color:var(--mut)}.msg span{overflow-wrap:anywhere}
#work:not([hidden]){display:grid;gap:14px}
#err{color:var(--bad);min-height:1.2em;margin:0;font-size:14px}small{color:var(--mut)}
pre{margin:0;background:#0d1419;color:#cfe1ea;padding:10px;border-radius:4px;height:220px;overflow:auto;font:12.5px/1.5 ui-monospace,Menlo,monospace;white-space:pre-wrap}
</style>
<main>
<header><h1>GC Forwarder</h1><div class=row style="flex:0 0 auto;align-items:center">
<button class=d id=stopAll>Stop all</button><form method=post action=/logout style=margin:0><button>Log out</button></form></div></header>
<p id=err role=alert></p>

<section><h2>Accounts</h2><div class=tabs id=tabs></div>
<div class=row><label>Label (optional)<input id=lab></label><label>Session ID<input id=sid type=password autocomplete=off placeholder="Paste sessionid"></label>
<button class=p id=addBtn style="flex:0 0 120px;align-self:end">Add account</button></div></section>

<div id=work hidden>
<section><div class=row style="align-items:center"><h2 id=title style="flex:2 1 200px"></h2><span id=st style="flex:1 1 140px"></span>
<button class=d id=rmBtn style="flex:0 0 120px">Remove</button></div>
<h2>Message</h2>
<div class=row><label>Source GC thread ID<input id=src inputmode=numeric></label>
<button id=loadBtn style="flex:0 0 140px;align-self:end">Load messages</button></div>
<div class=msgs id=msgs><small>Load a thread to pick a text or cutout sticker.</small></div></section>

<section><h2>Send</h2>
<label>Target GC thread IDs (comma or space separated, sent one at a time in this order)<textarea id=tg></textarea></label>
<div class=row><label>Mode<select id=mode><option value=forward>Forward (Forwarded label)</option><option value=copy>Copy (plain)</option></select></label>
<label>Delay between each send (seconds)<input id=iv value=10 inputmode=decimal></label>
<label>Stop after (blank = until stopped)<input id=mx inputmode=numeric></label></div>
<label>Rename chats (optional): one name per line. Renames once at Start, then every N rounds; each rename uses the next name. {n} = rename number<textarea id=nm></textarea></label>
<div class=row><label>Rename every (rounds) from<input id=rmin value=20 inputmode=numeric></label>
<label>to<input id=rmax value=30 inputmode=numeric></label>
<label>Pause between chats when renaming (seconds)<input id=rgap value=30 inputmode=decimal></label></div>
<div class=row><button class=p id=goBtn>Start</button><button class=d id=stopBtn disabled>Stop</button></div></section>

<section><h2>Log</h2><pre id=log></pre></section></div>
</main>
<script>
const $=id=>document.getElementById(id);let sel=null,picked=null,accts=[];
async function api(p,b){const r=await fetch('/api/'+p,b===undefined?{}:{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(b)});
 if(r.status==401){location='/login';throw 0}const j=await r.json();if(!r.ok)throw new Error(j.error||'Request failed');return j}
const fail=e=>{if(e)$('err').textContent=e.message};const clr=()=>$('err').textContent='';
function esc(s){return s.replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]))}
function pick(id){sel=id;picked=null;$('msgs').innerHTML='<small>Load a thread to pick a text or cutout sticker.</small>';$('log').textContent='';poll()}
async function poll(){try{const s=await api('status');accts=s.accounts;
 if(!accts.find(a=>a.id==sel))sel=accts.length?accts[0].id:null;
 const t=$('tabs');t.innerHTML='';accts.forEach(a=>{const b=document.createElement('button');b.className=a.id==sel?'sel':'';
  b.innerHTML='<span class="dot '+(a.running?'on':'')+'"></span>'+esc(a.label);b.onclick=()=>pick(a.id);t.appendChild(b)});
 if(!accts.length)t.innerHTML='<small>No accounts yet. Add one below.</small>';
 $('work').hidden=!sel;
 if(!s.igw){$('mode').value='copy';$('mode').querySelector('[value=forward]').disabled=true}
 const a=accts.find(x=>x.id==sel);if(a){$('title').textContent=a.label+' (user '+a.user_id+')';
  $('st').textContent=a.running?('running · '+a.sent+(a.max?'/'+a.max:'')+' sent'):'idle';$('goBtn').disabled=a.running;$('stopBtn').disabled=!a.running;
  const j=await api('a/'+a.id+'/log');const L=$('log'),atEnd=L.scrollTop+L.clientHeight>=L.scrollHeight-20;L.textContent=j.log.join('\\n');if(atEnd)L.scrollTop=L.scrollHeight}}catch(e){}}
$('addBtn').onclick=async()=>{clr();try{const j=await api('accounts',{label:$('lab').value,sessionid:$('sid').value});$('sid').value='';$('lab').value='';sel=j.id;poll()}catch(e){fail(e)}};
$('rmBtn').onclick=async()=>{if(!sel||!confirm('Remove this account and stop its job?'))return;clr();await api('a/'+sel+'/remove',{});sel=null;poll()};
$('stopAll').onclick=async()=>{clr();await api('stop-all',{});poll()};
$('loadBtn').onclick=async()=>{clr();try{const j=await api('a/'+sel+'/messages',{thread_id:$('src').value});picked=null;const box=$('msgs');box.innerHTML='';
 if(!j.messages.length){box.innerHTML='<small>No text or sticker messages found.</small>';return}
 j.messages.forEach(m=>{const bad=m.kind=='sticker'&&!m.pk;const d=document.createElement('label');d.className='msg'+(bad?' dis':'');
  const label=m.kind=='sticker'?(m.pk?'[cutout sticker]':'[sticker: '+m.type+' - not re-sendable yet]'):esc(m.text.slice(0,200));
  d.innerHTML='<input type=radio name=m '+(bad?'disabled':'')+'><span>'+label+'<br><small>'+(m.is_me?'You':'Them')+' · '+m.time+'</small></span>';
  d.querySelector('input').onchange=()=>picked=m.id;box.appendChild(d)})}catch(e){fail(e)}};
$('goBtn').onclick=async()=>{clr();try{await api('a/'+sel+'/start',{message_id:picked,targets:$('tg').value,mode:$('mode').value,interval:$('iv').value,max:$('mx').value,names:$('nm').value,rmin:$('rmin').value,rmax:$('rmax').value,rgap:$('rgap').value});poll()}catch(e){fail(e)}};
$('stopBtn').onclick=async()=>{clr();await api('a/'+sel+'/stop',{});poll()};
poll();setInterval(poll,2000);
</script>"""

# Optional auto-connect after restarts: IG_SESSIONIDS="sid1,sid2"
for _i, _sid in enumerate(filter(None, (x.strip() for x in os.environ.get("IG_SESSIONIDS", "").split(",")))):
    try:
        add_account(_sid, f"env {_i + 1}")
    except Exception as _exc:
        print(f"Auto-connect {_i + 1} failed: {str(_exc)[:100]}")

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 5000)))
