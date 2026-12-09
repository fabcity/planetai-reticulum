"""Reticulum bridge for a node. Runs in its own container (compose profile `reticulum`).

What it gives the node:
  · an LXMF address (announced on the network) so Sideband, NomadNet or another node can message it
  · presence: a `planetai.presence` destination announcing the node's name and a COARSE map cell, and
    an announce handler collecting the same from other nodes. Neither end publishes a position: the
    cell is rounded to whatever RETICULUM_PRESENCE_RES says (default 3, about sixty kilometres), and
    the distance between two nodes is the distance between two cell centres. Off until a household
    sets RETICULUM_PRESENCE=1; the node decides, this container only asks and obeys.
  · an inbox: an answer to an alert becomes POST /actions on the node — closing the loop over a medium that works with
    no internet, as the buttons under a Telegram message do. The node ends each alert it sends here with the answers it
    takes: `done 45` or `not now 45` for an alert, `done e7`, `not now e7` or `doesn't fit e7` for an event, in the
    node's language, and `act 45` still works. Words after the number are the note. Only from an address the node
    sends its alerts to: anyone else gets one reply saying so, and nothing is written
  · an outbox: POST /send {"text": ...} delivers the text to every LXMF destination in RETICULUM_ALERT_DESTINATIONS
  · a mailbox: on a hub whose node says so, messages for nodes and phones that are offline wait here until they connect
    again (encrypted to the reader, so the hub cannot open them, up to 512 MB); every node sends its replies to the hub
    when it cannot reach the reader, and collects what waited for it every 15 minutes. Alerts never wait there
  · hello: on the programme's inbox, a message `hello <entry as JSON>` asking to be listed is kept for a person to read
    (GET /inbox); on any node, POST /hello sends this node's entry to the inbox and returns what the inbox answered

Transport is whatever config/reticulum/config enables: the TCP server always (reachable over the LAN or the
tailnet); a Fab City hub when `planetai reticulum` writes its block, so nodes hear each other with nothing open on
their routers; an RNode LoRa radio when its block is uncommented and the device is passed into the container. A hub is
a node whose config says `enable_transport = Yes` and that the internet can reach (README, "Running a hub").

Identity and LXMF storage persist in /data. Deleting that volume gives the node a new address.
rns and lxmf are pinned in the Dockerfile. Their licence adds two conditions to MIT and is not an open licence;
NOTICE says what that means, and planetai-node's docs/decisions/2026-10-23-reticulum-licence.md says why this bridge
lives in its own repository. Validate with a Sideband client on first run.
"""
from __future__ import annotations

import json
import logging
import os
import shutil
import re
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import httpx
import LXMF
import RNS

log = logging.getLogger("planetai.reticulum")
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)       # a line for every ask of the node, once a minute, says nothing

NODE = os.getenv("NODE_NAME", "node")
API = os.getenv("NODE_API_URL", "http://app:8080")
DATA = os.getenv("RETICULUM_DATA", "/data")
DESTS = [d.strip().lower() for d in os.getenv("RETICULUM_ALERT_DESTINATIONS", "").split(",") if d.strip()]
ANNOUNCE_S = int(os.getenv("RETICULUM_ANNOUNCE_S", "1800"))
ACT = re.compile(r"^\s*(act|done|not\s+now|doesn'?t\s+fit|selesai|nanti\s+dulu|tidak\s+cocok|hecho|ahora\s+no|no\s+encaja)\s+(e?)(\d+)\b\s*(.*)$", re.I | re.S)

os.makedirs(DATA, exist_ok=True)
# RNS writes its own storage under configdir, and the config is mounted read-only (the container crash-looped on
# 'Read-only file system: /etc/reticulum/storage'). Run it from a copy of the config inside the writable volume.
_cfg_src = os.path.join(os.getenv("RETICULUM_CONFIGDIR", "/etc/reticulum"), "config")
_cfg_dir = os.path.join(DATA, "rns"); os.makedirs(_cfg_dir, exist_ok=True)
if os.path.exists(_cfg_src):
    shutil.copyfile(_cfg_src, os.path.join(_cfg_dir, "config"))
reticulum = RNS.Reticulum(configdir=_cfg_dir)
id_path = os.path.join(DATA, "identity")
identity = RNS.Identity.from_file(id_path) if os.path.exists(id_path) else RNS.Identity()
if not os.path.exists(id_path):
    identity.to_file(id_path)
# propagation_cost is the stamp a sender pays to leave a message with this node when it keeps mail for others (the hub);
# 13 is LXMF's floor, so a small board can still afford one. It does nothing on a node that keeps none.
# autopeer off: the hub keeps mail for the nodes and phones that use it. It does not pair up with every other mailbox it
# happens to hear and swap stored messages with it.
router = LXMF.LXMRouter(identity=identity, storagepath=DATA, propagation_cost=13, autopeer=False)
me = router.register_delivery_identity(identity, display_name=f"planetai {NODE}")
log.info("LXMF address for %s: %s", NODE, RNS.prettyhexrep(me.hash))
with open(os.path.join(DATA, "address"), "w") as f:
    f.write(RNS.hexrep(me.hash, delimit=False))


# ---------------------------------------------------------------- presence: "I am here", and nothing else
#
# A destination of our own, `planetai.presence`, announced with a small JSON payload: the node's
# name, a COARSE map cell, and the version. No readings, no address, no coordinates. The node API
# decides whether to announce at all and how coarse the cell is — this container has no settings and
# no h3, and asking keeps the policy in one place (GET /presence, app/presence.py in planetai-node).
#
# The receiving half is an announce handler on the same aspect. Every PLANETAI node with this bridge
# has been announcing its LXMF address since the bridge was written; none of them was listening, so
# no node has ever seen another this way.
PRESENCE = RNS.Destination(identity, RNS.Destination.IN, RNS.Destination.SINGLE, "planetai", "presence")
HEARD_MAX = 200
# Peers live in /data, beside the identity, because they are the same kind of fact: something this
# container learned that a new container cannot re-derive. `heard` was memory only, so every restart
# emptied it — and `planetai update` recreates containers, so a node forgot every peer it knew on every
# update and showed "alone" until each one announced again, up to RETICULUM_ANNOUNCE_S (30 min) later.
# On the Network tab, whose whole purpose is showing who else is out there.
PEERS_FILE = os.path.join(DATA, "peers.json")
heard: dict = {}
heard_lock = threading.Lock()


def _load_heard() -> None:
    """Whatever the last container heard. A missing file is an ordinary first run; a corrupt one is not
    worth failing a bridge over, since the next announce rebuilds it."""
    try:
        with open(PEERS_FILE) as f:
            rows = json.load(f)
        if isinstance(rows, dict):
            heard.update({k: v for k, v in rows.items() if isinstance(v, dict) and v.get("node")})
            log.info("presence: %d peer(s) remembered from the last run", len(heard))
    except FileNotFoundError:
        pass
    except Exception as e:                                  # noqa: BLE001 — a bad file is not a dead bridge
        log.warning("presence: could not read %s (%s); starting with none", PEERS_FILE, e)


def _save_heard() -> None:
    """Called with heard_lock held. Written to a temporary file and renamed, so a container dying
    mid-write leaves the previous list rather than half of this one."""
    tmp = PEERS_FILE + ".tmp"
    try:
        with open(tmp, "w") as f:
            json.dump(heard, f)
        os.replace(tmp, PEERS_FILE)
    except Exception as e:                                  # noqa: BLE001 — losing the file is not losing the node
        log.warning("presence: could not write %s (%s)", PEERS_FILE, e)


_load_heard()
announcing = False


class PresenceHandler:
    aspect_filter = "planetai.presence"

    def received_announce(self, destination_hash, announced_identity, app_data):
        h = RNS.hexrep(destination_hash, delimit=False)
        if h == RNS.hexrep(PRESENCE.hash, delimit=False):
            return                                          # our own announce, come back round
        try:
            body = json.loads((app_data or b"").decode("utf-8", "ignore"))
        except Exception:                                   # noqa: BLE001 — a stranger on the network
            return
        if not isinstance(body, dict) or not body.get("node"):
            return
        now = time.time()
        with heard_lock:
            row = heard.get(h) or {"first": now}
            row.update({"hash": h, "last": now,
                        "node": str(body.get("node"))[:64],
                        "cell": str(body.get("cell") or "")[:20] or None,
                        "res": int(body["res"]) if isinstance(body.get("res"), int) else None,
                        "version": str(body.get("version") or "")[:24] or None,
                        "kind": str(body.get("kind") or "")[:24] or None,
                        "id": str(body.get("id") or "")[:40] or None})   # the node ID, to match a listed node
            heard[h] = row
            if len(heard) > HEARD_MAX:                      # a busy network must not fill this container
                for k, _ in sorted(heard.items(), key=lambda kv: kv[1]["last"])[:len(heard) - HEARD_MAX]:
                    heard.pop(k, None)
            _save_heard()
        log.info("presence: heard %s (%s)", row["node"], h[:8])


RNS.Transport.register_announce_handler(PresenceHandler())


# ---------------------------------------------------------------- mailbox: a hub keeps mail for whoever is offline
#
# Reticulum carries what people read, so a message for a node or a phone that is switched off waits at the hub and is
# handed over when it comes back. LXMF encrypts a message to its recipient: the hub stores what it cannot open. The
# bridge has no variable for either fact below, so the node says them in the answer to GET /presence, which it asks
# every minute: `propagation` (this node keeps mail for others, a hub only) and `hub_propagation` (the hub's mailbox
# address, from the registry). Turning the mailbox off takes effect at the next restart, because dropping a store on a
# setting flip would lose people's messages.
MAILBOX_MB = 512
mailbox = {"on": False, "hub": None}
_off_said = False


def apply_mailbox(p: dict) -> None:
    """Act on what /presence said about the mailbox. Runs whether presence is on or not."""
    global _off_said
    want = p.get("propagation")
    if want is True and RNS.Reticulum.transport_enabled() and not mailbox["on"]:
        router.set_message_storage_limit(megabytes=MAILBOX_MB)
        router.enable_propagation()
        mailbox["on"] = True
        log.info("mailbox on: keeping mail for nodes that are offline, up to %d MB", MAILBOX_MB)
    elif want is False and mailbox["on"] and not _off_said:
        _off_said = True
        log.info("mailbox stays on until the bridge restarts")
    h = p.get("hub_propagation")
    if isinstance(h, str):
        h = "".join(h.split()).lower()                      # whitespace out, as for any address this bridge takes
        if re.fullmatch(r"[0-9a-f]{32}", h) and h != router.propagation_destination.hash.hex() and bytes.fromhex(h) != mailbox["hub"]:
            router.set_outbound_propagation_node(bytes.fromhex(h))
            mailbox["hub"] = bytes.fromhex(h)
            log.info("mailbox: the hub's mailbox is %s", h[:8])


COLLECT_S = 900


def collect_mail() -> bool:
    """Ask the hub for whatever waited for this node. The hub itself has nobody to ask. True when it asked."""
    if mailbox["hub"] is None or mailbox["on"]:
        return False
    if not RNS.Transport.has_path(mailbox["hub"]):
        RNS.Transport.request_path(mailbox["hub"])
        for _ in range(30):
            if RNS.Transport.has_path(mailbox["hub"]):
                break
            time.sleep(0.5)
    router.request_messages_from_propagation_node(identity)  # what arrives goes through on_message, like any message
    return True


def mailbox_loop() -> None:
    time.sleep(120)                                         # let the hub's announce and the first /presence answer in
    while True:
        try:
            collect_mail()
        except Exception as e:                              # noqa: BLE001 — a hub that is down is asked again in fifteen minutes
            log.warning("mailbox: could not ask the hub (%s)", e)
        time.sleep(COLLECT_S)


said = None   # the body last announced


def announce_presence(changed_only: bool = False) -> bool:
    """Ask the node what it is willing to say, then say exactly that — or nothing. With changed_only, say it only when
    it differs from what was last said. False when the node did not answer, so the loop asks again soon instead of in
    RETICULUM_ANNOUNCE_S."""
    global announcing, said
    try:
        p = httpx.get(f"{API}/presence", timeout=5).json()
    except Exception as e:                                  # noqa: BLE001
        log.debug("presence: the node did not answer (%s)", e)
        return False
    try:
        apply_mailbox(p)                                    # first: the mailbox does not depend on presence being on
    except Exception as e:                                  # noqa: BLE001 — a mailbox that fails must not silence presence
        log.warning("mailbox: could not apply what the node said (%s)", e)
    if not p.get("enabled"):
        PRESENCE.set_default_app_data(None)                 # turned off: a node asking for our path gets no body either
        announcing, said = False, None
        return True
    body = {k: p.get(k) for k in ("node", "cell", "res", "version", "kind", "id") if p.get(k) is not None}
    data = json.dumps(body, separators=(",", ":")).encode()
    if changed_only and data == said:
        return True
    # A node that joins the hub asks for paths, and the answer is an announce. Without this it carried no body, so the
    # newcomer heard nothing until our next half-hourly announce (seen through node #1's Funnel, 25 Nov 2026).
    PRESENCE.set_default_app_data(data)
    PRESENCE.announce(app_data=data)
    announcing, said = True, data
    log.info("presence: announced %s", body)
    return True


# ---------------------------------------------------------------- who may act
#
# An `act` closes an alert and counts in ρ, which the node publishes. On a LAN or a tailnet only the household could
# send one; on a hub, anyone who heard this address can. So an act counts only from an address this node sends its
# alerts to: RETICULUM_ALERT_DESTINATIONS, or the last `to` list /send was given. The node sends its Set up list with
# every alert, so an address taken out there stops counting with the next alert. The list is kept in /data, so a
# restart between two alerts does not forget it.
ALERT_TO_FILE = os.path.join(DATA, "alert_to.json")

# The answers, as the node words them under an alert: the three buttons of an event (planetai-node app/actions.py
# BUTTONS, in English, Indonesian and Spanish) and the older `act`. An alert takes done or not now, an event all three.
# ponytail: a copy of the node's words; when BUTTONS changes, this changes with it.
STAGE = {"act": "acted", "done": "acted", "selesai": "acted", "hecho": "acted",
         "not now": "acknowledged", "nanti dulu": "acknowledged", "ahora no": "acknowledged",
         "doesnt fit": "dismissed", "tidak cocok": "dismissed", "no encaja": "dismissed"}
SAID = {"acted": "you acted on", "acknowledged": "not now, for", "dismissed": "doesn't fit, for"}


def _load_alert_to() -> list:
    try:
        with open(ALERT_TO_FILE) as f:
            rows = json.load(f)
        return [str(d) for d in rows] if isinstance(rows, list) else []
    except FileNotFoundError:
        return []
    except Exception as e:                                  # noqa: BLE001 — a bad file narrows who may act, nothing worse
        log.warning("could not read %s (%s); only RETICULUM_ALERT_DESTINATIONS may act", ALERT_TO_FILE, e)
        return []


def _save_alert_to(to: list) -> bool:
    tmp = ALERT_TO_FILE + ".tmp"
    try:
        with open(tmp, "w") as f:
            json.dump(to, f)
        os.replace(tmp, ALERT_TO_FILE)
        return True
    except Exception as e:                                  # noqa: BLE001
        log.warning("could not write %s (%s); the next alert tries again", ALERT_TO_FILE, e)
        return False


alert_to = _load_alert_to()
send_lock = threading.Lock()
told: set = set()   # ponytail: strangers told once per container run; a disk-backed list if a hub gets busy


# ---------------------------------------------------------------- hello: the programme's inbox
#
# A node asks to be on the programme's list (registry.json) by sending `hello <its entry as JSON>` to the inbox, an LXMF
# address registry.json names (SPEC_hub §9 in planetai-node). The inbox keeps an entry that holds only the fields
# `planetai hello` writes, from a sender whose signature checks out, and a person reads it before anything is listed:
# `planetai hello --inbox` on the inbox's node opens the pull request, and the merge is the approval. Anyone may ask,
# so there is no allowlist, and nothing here writes to the node.
HELLO = re.compile(r"^\s*hello\s+(\{.*\})\s*$", re.I | re.S)
HELLO_FIELDS = {"name", "scale", "operator", "place", "cell", "lat", "lon", "sources", "parent", "since", "id", "key", "contact"}
HELLO_WAIT_S = 60              # how long POST /hello waits for the inbox's answer
INBOX_FILE = os.path.join(DATA, "inbox.json")
INBOX_MAX = 200                # ponytail: the newest entry per sender, 200 in all; a queue with history if a busy week needs it


def hello_entry(raw: str):
    """The entry, when it is one `planetai hello` could have written: a JSON object of those fields only, with a name."""
    try:
        e = json.loads(raw)
    except ValueError:
        return None
    if not isinstance(e, dict) or not isinstance(e.get("name"), str) or not e["name"].strip() or not set(e) <= HELLO_FIELDS:
        return None
    return e if len(json.dumps(e)) <= 4000 else None


def _load_inbox() -> dict:
    try:
        with open(INBOX_FILE) as f:
            rows = json.load(f)
        return {k: v for k, v in rows.items() if isinstance(v, dict) and hello_entry(json.dumps(v.get("entry")))} \
            if isinstance(rows, dict) else {}
    except FileNotFoundError:
        return {}
    except Exception as e:                                  # noqa: BLE001 — a bad file costs the waiting entries, not the bridge
        log.warning("could not read %s (%s); the inbox starts empty", INBOX_FILE, e)
        return {}


def _save_inbox(rows: dict) -> bool:
    tmp = INBOX_FILE + ".tmp"
    try:
        with open(tmp, "w") as f:
            json.dump(rows, f)
        os.replace(tmp, INBOX_FILE)
        return True
    except Exception as e:                                  # noqa: BLE001
        log.warning("could not write %s (%s)", INBOX_FILE, e)
        return False


inbox = _load_inbox()
inbox_lock = threading.Lock()
hello_lock = threading.Lock()  # one POST /hello at a time, so two cannot clear each other's waiting state
waiting: set = set()          # inbox addresses a POST /hello is waiting on
answers: dict = {}            # and what each said back: address -> (when, text)


def take_hello(message, who: str, raw: str) -> None:
    src = RNS.prettyhexrep(message.source_hash)
    if not message.signature_validated:                     # the sender's slot is keyed by its address, so it must be its own
        log.info("hello from %s refused: signature not validated", src)
        return
    e = hello_entry(raw)
    if e is None:
        log.info("hello from %s not kept: not an entry planetai hello writes", src)
        if ("hello", who) not in told:
            told.add(("hello", who))
            reply(message.source_hash, "not kept: hello takes the entry planetai hello writes, and nothing else", hold=False)
        return
    with inbox_lock:                                        # the file first: "received" only for what a restart keeps
        rows = dict(inbox, **{who: {"from": who, "at": int(time.time()), "entry": e}})
        for k, _ in sorted(rows.items(), key=lambda kv: kv[1]["at"])[:max(0, len(rows) - INBOX_MAX)]:
            rows.pop(k, None)
        saved = _save_inbox(rows)
        if saved:
            inbox.clear()
            inbox.update(rows)
    if not saved:
        reply(message.source_hash, "not kept: the inbox could not save it. Send it again later", hold=False)
        return
    log.info("hello from %s kept: %s", src, e["name"])
    reply(message.source_hash, "received: a person reads it before it is listed", hold=False)


def on_message(message):
    text = (message.content or b"").decode("utf-8", "ignore").strip()
    src = RNS.prettyhexrep(message.source_hash)
    log.info("inbox from %s: %s", src, text[:120])
    m = ACT.match(text.replace("\u2019", "'"))     # a phone keyboard types doesn’t with a curly apostrophe
    if not m:
        who, h = RNS.hexrep(message.source_hash, delimit=False), HELLO.match(text)
        if h:
            take_hello(message, who, h.group(1))
        elif who in waiting and message.signature_validated:   # an inbox answering the hello this node sent, really it
            answers[who] = (time.time(), text)
        return
    # LXMF hands over messages whose signature failed, or whose sender it has never heard, so source_hash is only a
    # claim until the signature checks out. No reply: a forger needs none, and an unknown sender cannot get one.
    if not message.signature_validated:
        log.info("answer from %s refused: signature not validated (%s)", src, message.unverified_reason)
        return
    who = RNS.hexrep(message.source_hash, delimit=False)
    if who not in DESTS and who not in alert_to:
        log.info("answer from %s refused: not an address this node sends alerts to", src)
        if who not in told:
            told.add(who)
            # hold=False: anyone can make a stranger's identity, and a refusal nobody will collect is not worth a stamp
            reply(message.source_hash, "this node takes act only from the addresses it sends alerts to", hold=False)
        return
    word = " ".join(m.group(1).lower().replace("'", "").split())
    stage, event, n = STAGE[word], bool(m.group(2)), int(m.group(3))
    ref = f"e{n}" if event else f"#{n}"
    if stage == "dismissed" and not event:
        reply(message.source_hash, "not recorded: an alert takes done or not now. Doesn't fit is for an event, e<number>")
        return
    body = {"event_id" if event else "alert_id": n, "stage": stage, "actor": f"lxmf:{src}",
            "note": m.group(4).strip() or f"{word} (via reticulum)"}
    try:
        # ACT_TOKEN because this is another container, so the API sees a peer that is not this machine: /actions is
        # open on loopback only. The node's docker-compose.yml passes it in, one of the eight variables this reads.
        r = httpx.post(f"{API}/actions", json=body, headers={"Authorization": f"Bearer {os.getenv('ACT_TOKEN', '')}"},
                       timeout=10)
    except Exception as e:  # noqa: BLE001
        # A timeout can come after the node wrote the row, so this cannot say "not recorded". A second answer is a
        # second row, and ρ takes the first, so sending it again does no harm.
        log.warning("could not record the answer: %s", e)
        reply(message.source_hash, "the node did not answer, so this may not be recorded. Sending it again does no harm")
        return
    if not 200 <= r.status_code < 300:
        # The person who answered is told why, in the node's own words: no such alert, a decision first. A token the
        # node refuses is the bridge's to fix, not theirs.
        try:
            why = r.json().get("detail") or f"the node answered {r.status_code}"
        except Exception:  # noqa: BLE001
            why = f"the node answered {r.status_code}"
        if r.status_code in (401, 403):
            why = "the node refused the bridge's token. Run planetai reticulum on the node"
        log.warning("answer %s %s refused: %s %s", word, ref, r.status_code, why)
        reply(message.source_hash, f"not recorded: {why}")
        return
    reply(message.source_hash, f"recorded: {SAID[stage]} {ref}")

router.register_delivery_callback(on_message)


def deliver(dest_hex: str, text: str, title: str = "", hold: bool = False) -> bool:
    """Send DIRECT. With hold, a message that cannot be delivered goes to the hub's mailbox instead, to wait there until
    its reader comes back. Only the bridge's replies hold: an alert that arrives hours late is wrong, and a hello is
    answered while its sender waits."""
    try:
        dest_hash = bytes.fromhex(dest_hex)
    except ValueError:
        log.warning("bad destination hash %r", dest_hex); return False
    if not RNS.Transport.has_path(dest_hash):
        RNS.Transport.request_path(dest_hash)
        for _ in range(30):
            if RNS.Transport.has_path(dest_hash):
                break
            time.sleep(0.5)
    ident = RNS.Identity.recall(dest_hash)
    if ident is None:
        log.warning("no path to %s yet; is that client announced and reachable?", dest_hex[:8]); return False
    dest = RNS.Destination(ident, RNS.Destination.OUT, RNS.Destination.SINGLE, "lxmf", "delivery")
    title = title or f"planetai {NODE}"
    msg = LXMF.LXMessage(dest, me, text, title=title, desired_method=LXMF.LXMessage.DIRECT)
    if hold:
        def to_hub(failed):
            # the destination only, never the text: this bridge does not log what people read. This runs on LXMF's own
            # thread, so nothing may escape it.
            try:
                if mailbox["hub"] is None:
                    log.info("to %s: not delivered, and no hub mailbox known", dest_hex[:8]); return
                log.info("to %s: not delivered, sending a copy to the hub", dest_hex[:8])
                router.handle_outbound(LXMF.LXMessage(dest, me, text, title=title, desired_method=LXMF.LXMessage.PROPAGATED))
            except Exception as e:                          # noqa: BLE001
                log.warning("to %s: could not leave it on the hub (%s)", dest_hex[:8], e)
        msg.register_failed_callback(to_hub)
    router.handle_outbound(msg)
    return True


def reply(source_hash: bytes, text: str, hold: bool = True) -> None:
    deliver(RNS.hexrep(source_hash, delimit=False), text, hold=hold)


def interfaces() -> list:
    """The interfaces this node opened, from its config, and whether each is up: a node that hears nobody can tell
    whether its hub is down. A pipe is up while its command runs, and `openssl s_client -quiet` exits when the
    connection fails. A client that dialled in has its own interface under the server; on a hub that is one per
    node, so the server gives a count instead."""
    return [{"name": i.name, "type": type(i).__name__, "online": bool(i.online),
             **({"clients": i.clients} if hasattr(i, "clients") else {})}
            for i in RNS.Transport.interfaces if getattr(i, "parent_interface", None) is None]


def mailbox_health() -> dict:
    """What /health says about the mailbox: on a hub its address and what it keeps (counts only, never a message), on any
    node the hub it sends to."""
    on = mailbox["on"]
    return {"on": on, "address": router.propagation_destination.hash.hex() if on else None,
            "hub": mailbox["hub"].hex() if mailbox["hub"] else None,
            "messages": len(router.propagation_entries) if on else 0,
            "bytes": (router.message_storage_size() or 0) if on else 0,
            "peers": len(router.peers) if on else 0}


class H(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def _json(self, code, obj):
        b = json.dumps(obj).encode(); self.send_response(code); self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(b))); self.end_headers(); self.wfile.write(b)
    def do_GET(self):
        if self.path == "/health":
            self._json(200, {"ok": True, "address": RNS.hexrep(me.hash, delimit=False),
                             "destinations": len(DESTS), "announcing": announcing,
                             "presence": RNS.hexrep(PRESENCE.hash, delimit=False),
                             "transport": RNS.Reticulum.transport_enabled(), "interfaces": interfaces(),
                             "mailbox": mailbox_health()})
        elif self.path == "/inbox":
            with inbox_lock:
                rows = sorted(inbox.values(), key=lambda r: -r["at"])
            self._json(200, {"inbox": rows})
        elif self.path == "/peers":
            with heard_lock:
                rows = sorted(heard.values(), key=lambda r: -r["last"])
            self._json(200, {"peers": [dict(r, first=int(r["first"]), last=int(r["last"])) for r in rows]})
        else:
            self._json(404, {})
    def do_POST(self):
        if self.path not in ("/send", "/hello"):
            return self._json(404, {})
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0")) or b"{}"))
        if self.path == "/hello":
            return self._hello(body)
        text = str(body.get("text", ""))[:1000]
        # The node sends the addresses with each alert, read from its settings at that moment, so an address saved in
        # Set up arrives with the next alert. RETICULUM_ALERT_DESTINATIONS here is only for a node too old to send them:
        # it is read when this container is created, and Set up never recreates it.
        to = body.get("to")
        # all whitespace out, since bytes.fromhex skips it inside a hash while RNS.hexrep never writes any
        dests = DESTS if to is None else [h for h in ("".join(str(d).split()).lower() for d in to) if h]
        # who may act follows who gets the alerts, once the file holds it: memory never runs ahead of the file, so a
        # restart cannot bring back an address memory had dropped, and a failed write is tried with the next alert
        with send_lock:                                     # the server is threaded: one /send at a time saves the list
            if to is not None and dests != alert_to and _save_alert_to(dests):
                alert_to[:] = dests
        sent = sum(1 for d in dests if deliver(d, text, body.get("title", "")))
        self._json(200, {"queued": sent, "of": len(dests)})


    def _hello(self, body):
        """Send this node's entry to the inbox and wait for its answer. Its own route, never /send: /send's `to` list
        decides who may act, and an inbox is not one of the household's addresses."""
        to, e = "".join(str(body.get("inbox", "")).split()).lower(), body.get("entry")
        if not to or not isinstance(e, dict) or hello_entry(json.dumps(e)) is None:
            return self._json(400, {"error": "send an inbox address and an entry planetai hello writes"})
        with hello_lock:
            return self._hello_one(to, e)

    def _hello_one(self, to, e):
        t0 = time.time()
        waiting.add(to)
        try:
            # the inbox checks the hello's signature against this node's identity, which it knows only from an announce;
            # a node that just started may have announced before its hub was up. deliver's path request gives it time.
            router.announce(me.hash)
            if not deliver(to, "hello " + json.dumps(e, separators=(",", ":")), "hello"):
                return self._json(200, {"sent": False, "answer": None})
            for _ in range(int(HELLO_WAIT_S * 2)):
                a = answers.get(to)
                if a and a[0] >= t0:
                    return self._json(200, {"sent": True, "answer": a[1]})
                time.sleep(0.5)
            return self._json(200, {"sent": True, "answer": None})
        finally:
            waiting.discard(to)
            answers.pop(to, None)


def announce_loop():
    while True:
        try:
            router.announce(me.hash)                        # the LXMF address, so a person can message it
            # and, if the node allows it, that it exists. `planetai update` starts the app with this container, so the
            # first ask often finds no node yet: ask again every 30 s for a few minutes, not once per half hour.
            for _ in range(10):
                if announce_presence():
                    break
                time.sleep(30)
        except Exception as e:                              # noqa: BLE001 — one bad announce is not the end
            log.warning("announce failed: %s", e)
        # Between announces, ask every minute and say what changed. An update can start this container while the old app
        # still answers, or replace the app and leave this container running, and either way every node on the hub heard
        # the old version for half an hour (node #1, 25 Nov 2026).
        for _ in range(max(1, ANNOUNCE_S // 60)):
            time.sleep(60)
            try:
                announce_presence(changed_only=True)
            except Exception as e:                          # noqa: BLE001
                log.warning("announce failed: %s", e)


threading.Thread(target=announce_loop, daemon=True).start()
threading.Thread(target=mailbox_loop, daemon=True).start()
log.info("bridge up: http :4243, announcing every %ss, %d alert destination(s), presence at %s",
         ANNOUNCE_S, len(DESTS), RNS.prettyhexrep(PRESENCE.hash))
ThreadingHTTPServer(("0.0.0.0", 4243), H).serve_forever()     # threads: POST /hello waits a minute, /health must not
