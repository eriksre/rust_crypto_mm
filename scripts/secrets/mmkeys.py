#!/usr/bin/env python3
"""Trading credentials for rust_crypto_mm agents: create, store, verify and distribute.

Source of truth is the macOS Keychain (service "rust_crypto_mm", account = env var name).
Everything else is a derived copy written by this tool, per entry scope (see `Scope`):
  * <repo>/.env.local                      (0600, gitignored)  via `write-env`   (LOCAL + HOST)
  * AWS Secrets Manager <host>/trading-keys (per host)          via `push-aws`    (HOST only)
  * /etc/mm/trading.env on the host        (0600 root:root)    via infra/aws/sync_trading_secrets.sh
R2 storage keys are LOCAL: a host gets them only in /etc/mm/r2-shipper.env (infra/aws/README.md).

Rules this file keeps:
  * Never print, log or pass a secret value in argv. Secrets reach `security` on stdin and the
    AWS CLI through a 0600 temp file (`file://`). Output shows names, lengths and public addresses.
  * Never overwrite a wallet key: a funded key that gets replaced is money lost.
  * Every network call has an explicit timeout; failures exit non-zero with context.

Run with the venv that has eth-account, hyperliquid-python-sdk and lighter-sdk (see requirements.txt):
  ~/.local/share/rust_crypto_mm/venv/bin/python scripts/secrets/mmkeys.py status
"""

from __future__ import annotations

import argparse
import base64
import enum
import hashlib
import hmac
import http.server
import json
import os
import re
import secrets
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from pathlib import Path

SERVICE = "rust_crypto_mm"
REPO_ROOT = Path(__file__).resolve().parents[2]
HTTP_TIMEOUT_S = 20
USER_AGENT = "rust_crypto_mm-keys/1.0"

HL_API = "https://api.hyperliquid.xyz"
BYBIT_API = "https://api.bybit.com"
BYBIT_OAUTH = {
    "authorize": "https://www.bybit.com/oauth",
    "token": "https://api2.bybit.com/oauth/v1/public/access_token",
    "refresh": "https://api2.bybit.com/oauth/v1/public/refresh_token",
    "ai_accounts": "https://api2.bybit.com/oauth/v1/resource/restrict/ai_accounts",
    "client_id": "ai-agent",
    "scope": "ai-account",
}
LIGHTER_API = "https://mainnet.zklighter.elliot.ai"
LIGHTER_CHAIN_ID = 304
LIGHTER_CANDIDATES_TAG = "@@LIGHTER_CANDIDATES@@"
ARBITRUM_RPC = "https://arb1.arbitrum.io/rpc"
ARBITRUM_USDC = "0xaf88d065e77c8cC2239327C5EDb3A432268e5831"


class Scope(enum.Enum):
    """Where an entry is copied from the Keychain. The value is the `status` label."""

    KEYCHAIN = "keychain only"
    LOCAL = "keychain+.env.local"  # write-env only; never in a host's trading.env
    HOST = "keychain+.env.local+host"  # write-env and push-aws (-> /etc/mm/trading.env)


@dataclass(frozen=True)
class Entry:
    name: str
    secret: bool  # output shows only the value's length
    scope: Scope
    doc: str


ENTRIES: tuple[Entry, ...] = (
    Entry("AGENT_EVM_ADDRESS", False, Scope.HOST, "Agent hot wallet address (EVM). Also its own Hyperliquid account."),
    Entry("AGENT_EVM_PRIVATE_KEY", True, Scope.HOST, "Agent hot wallet key. Can move everything the hot wallet holds, on every chain."),
    Entry("HL_ACCOUNT_ADDRESS", False, Scope.HOST, "Hyperliquid account the API wallet trades for (= AGENT_EVM_ADDRESS)."),
    Entry("HL_API_WALLET_ADDRESS", False, Scope.HOST, "Hyperliquid API wallet address (agent)."),
    Entry("HL_API_WALLET_PRIVATE_KEY", True, Scope.HOST, "Hyperliquid API wallet key: signs orders for HL_ACCOUNT_ADDRESS, cannot withdraw."),
    Entry("BYBIT_SUB_UID", False, Scope.HOST, "Bybit AI sub-account UID the API key belongs to."),
    Entry("BYBIT_API_KEY", True, Scope.HOST, "Bybit AI sub-account API key (HMAC)."),
    Entry("BYBIT_API_SECRET", True, Scope.HOST, "Bybit AI sub-account API secret (HMAC)."),
    Entry("LIGHTER_L1_ADDRESS", False, Scope.HOST, "Owner wallet of the Lighter account. Lighter withdrawals can only go here."),
    Entry("LIGHTER_ACCOUNT_INDEX", False, Scope.HOST, "Lighter sub-account index the API key belongs to."),
    Entry("LIGHTER_API_KEY_INDEX", False, Scope.HOST, "Lighter API key slot (5-254) on LIGHTER_ACCOUNT_INDEX."),
    Entry("LIGHTER_API_PRIVATE_KEY", True, Scope.HOST, "Lighter API key: trades LIGHTER_ACCOUNT_INDEX; can withdraw only to LIGHTER_L1_ADDRESS."),
    Entry("BYBIT_OAUTH_REFRESH_TOKEN", True, Scope.KEYCHAIN, "Local only. Bybit OAuth refresh token (~30d) to re-fetch AI sub-account keys."),
    Entry("BYBIT_OAUTH_ACCESS_TOKEN", True, Scope.KEYCHAIN, "Local only. Short-lived Bybit OAuth access token."),
    # Cloudflare R2 tick archive (scripts/sync_from_r2.sh, mm ship-r2). Optional: unset entries are
    # skipped. LOCAL so mm-engine never holds storage credentials; hosts read them from
    # /etc/mm/r2-shipper.env instead.
    Entry("R2_BUCKET", False, Scope.LOCAL, "R2 bucket holding tick segments (e.g. mm-ticks)."),
    Entry("R2_ACCOUNT_ID", True, Scope.LOCAL, "Cloudflare account id that owns the R2 bucket."),
    Entry("R2_ENDPOINT_URL", True, Scope.LOCAL, "R2 S3 endpoint, https://<account-id>.r2.cloudflarestorage.com."),
    Entry("R2_ACCESS_KEY_ID", True, Scope.LOCAL, "R2 API token access key id."),
    Entry("R2_SECRET_ACCESS_KEY", True, Scope.LOCAL, "R2 API token secret: read/write on the bucket."),
)
BY_NAME = {e.name: e for e in ENTRIES}

# `security -i` parses its stdin like a shell line; keep values inside a set that needs no escaping.
SAFE_VALUE = re.compile(r"^[A-Za-z0-9._~+/=:-]{1,8192}$")
ENV_NAME = re.compile(r"^[A-Z][A-Z0-9_]{0,127}$")


class Fail(Exception):
    """Expected, user-facing failure: printed without a traceback, exit code 1."""


# ----------------------------------------------------------------------------------------------
# Keychain
# ----------------------------------------------------------------------------------------------
def kc_get(name: str) -> str | None:
    r = subprocess.run(
        ["security", "find-generic-password", "-s", SERVICE, "-a", name, "-w"],
        capture_output=True, text=True, timeout=15,
    )
    if r.returncode == 44:  # errSecItemNotFound
        return None
    if r.returncode != 0:
        raise Fail(f"keychain read failed for {name}: exit {r.returncode}: {r.stderr.strip()[:200]}")
    return r.stdout.rstrip("\n")


def kc_require(name: str) -> str:
    v = kc_get(name)
    if v is None or v == "":
        raise Fail(f"{name} is not in the Keychain (service {SERVICE}). Run `mmkeys.py status`.")
    return v


def kc_set(name: str, value: str, *, overwrite: bool) -> None:
    if name not in BY_NAME:
        raise Fail(f"refusing to store unknown name {name}; add it to ENTRIES first")
    if not SAFE_VALUE.match(value):
        raise Fail(f"{name}: value (len={len(value)}) has characters outside the safe set; not stored")
    if not overwrite and kc_get(name) is not None:
        raise Fail(f"{name} already exists in the Keychain; refusing to overwrite")
    label = f"rust_crypto_mm {name}"
    cmd = f'add-generic-password -U -s {SERVICE} -a {name} -l "{label}" -w "{value}"\n'
    r = subprocess.run(["security", "-i"], input=cmd, capture_output=True, text=True, timeout=15)
    if kc_get(name) != value:
        raise Fail(f"keychain write for {name} did not read back (security exit {r.returncode})")


def describe(name: str, value: str | None) -> str:
    if value is None:
        return "missing"
    if BY_NAME[name].secret:
        return f"set ({len(value)} chars)"
    return value


# ----------------------------------------------------------------------------------------------
# HTTP helpers (stdlib only, explicit timeouts)
# ----------------------------------------------------------------------------------------------
def http_json(method: str, url: str, *, body: bytes | None = None, headers: dict | None = None,
              attempts: int = 1) -> dict:
    """JSON request with an explicit timeout. `attempts` > 1 retries connection-level failures
    (DNS, reset, timeout) with capped backoff; HTTP error statuses are never retried."""
    h = {"User-Agent": USER_AGENT, **(headers or {})}
    host = urllib.parse.urlsplit(url).netloc
    for attempt in range(1, attempts + 1):
        req = urllib.request.Request(url, data=body, headers=h, method=method)
        try:
            with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT_S) as resp:
                raw = resp.read()
            break
        except urllib.error.HTTPError as e:
            snippet = e.read()[:300].decode("utf-8", "replace")
            raise Fail(f"{method} {urllib.parse.urlsplit(url).path} -> HTTP {e.code}: {snippet}") from None
        except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
            if attempt == attempts:
                raise Fail(f"{method} {host} failed after {attempts} attempt(s): {e}") from None
            sleep_s = min(2 ** attempt, 10) + secrets.randbelow(1000) / 1000
            print(f"warn: {method} {host} attempt {attempt}/{attempts} failed ({e}); retrying in {sleep_s:.1f}s",
                  file=sys.stderr, flush=True)
            time.sleep(sleep_s)
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        raise Fail(f"{method} {urllib.parse.urlsplit(url).path} returned non-JSON ({len(raw)} bytes)") from None


def hl_info(payload: dict) -> object:
    return http_json("POST", f"{HL_API}/info", body=json.dumps(payload).encode(),
                     headers={"Content-Type": "application/json"})


def bybit_signed_get(path: str, params: dict, key: str, secret: str) -> dict:
    query = urllib.parse.urlencode(params)
    ts = str(int(time.time() * 1000))
    recv = "10000"
    sign = hmac.new(secret.encode(), (ts + key + recv + query).encode(), hashlib.sha256).hexdigest()
    headers = {"X-BAPI-API-KEY": key, "X-BAPI-TIMESTAMP": ts, "X-BAPI-RECV-WINDOW": recv, "X-BAPI-SIGN": sign}
    resp = http_json("GET", f"{BYBIT_API}{path}?{query}" if query else f"{BYBIT_API}{path}", headers=headers)
    if resp.get("retCode") != 0:
        raise Fail(f"Bybit {path} retCode={resp.get('retCode')} retMsg={resp.get('retMsg')}")
    return resp["result"]


def lighter_get(path: str, params: dict) -> dict:
    resp = http_json("GET", f"{LIGHTER_API}{path}?{urllib.parse.urlencode(params)}", attempts=3)
    if not isinstance(resp, dict) or resp.get("code", 200) != 200:
        raise Fail(f"Lighter {path} returned {str(resp)[:300]}")
    return resp


def lighter_key_matches(private_key: str, account_index: int, api_key_index: int) -> str | None:
    """None if `private_key` is the key Lighter has registered at (account, index), else the reason.
    Runs in-process through the SDK's signer; the key never leaves this process."""
    import asyncio

    import lighter  # lighter-sdk; imported lazily so other commands work without it

    async def check() -> str | None:
        # SignerClient builds an aiohttp session, so it needs a running loop.
        try:
            client = lighter.SignerClient(url=LIGHTER_API, account_index=account_index,
                                          api_private_keys={api_key_index: private_key},
                                          chain_id=LIGHTER_CHAIN_ID)
        except Exception as e:  # noqa: BLE001 - malformed candidates are expected while matching
            return f"signer rejected it ({type(e).__name__}: {HEX_RUN.sub('[hex]', str(e))[:120]})"
        try:
            return await asyncio.wait_for(asyncio.to_thread(client.check_client), HTTP_TIMEOUT_S)
        finally:
            await client.close()

    return asyncio.run(check())


HEX_RUN = re.compile(r"(?:0x)?[0-9a-fA-F]{40,}")
ECHO_HEX_RUN = re.compile(r"(?:0x)?[0-9a-fA-F]{24,}")


def rpc_call(url: str, method: str, params: list) -> str:
    resp = http_json("POST", url, body=json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode(),
                     headers={"Content-Type": "application/json"})
    if "error" in resp:
        raise Fail(f"{method} on {urllib.parse.urlsplit(url).netloc}: {resp['error']}")
    return resp["result"]


# ----------------------------------------------------------------------------------------------
# Commands
# ----------------------------------------------------------------------------------------------
def cmd_status(_: argparse.Namespace) -> int:
    width = max(len(e.name) for e in ENTRIES)
    for e in ENTRIES:
        print(f"{e.name:<{width}}  {describe(e.name, kc_get(e.name)):<46}  [{e.scope.value}]")
    return 0


def cmd_new_evm_wallet(_: argparse.Namespace) -> int:
    from eth_account import Account

    if kc_get("AGENT_EVM_PRIVATE_KEY") is not None:
        raise Fail("AGENT_EVM_PRIVATE_KEY already exists. It may hold funds; delete it by hand only after sweeping it.")
    acct = Account.create(secrets.token_hex(32))
    key_hex = "0x" + bytes(acct.key).hex()
    if Account.from_key(key_hex).address != acct.address:
        raise Fail("generated key does not round-trip to its address; nothing stored")
    kc_set("AGENT_EVM_PRIVATE_KEY", key_hex, overwrite=False)
    kc_set("AGENT_EVM_ADDRESS", acct.address, overwrite=True)
    kc_set("HL_ACCOUNT_ADDRESS", acct.address, overwrite=True)
    print(f"New agent hot wallet: {acct.address}")
    print("Stored AGENT_EVM_PRIVATE_KEY, AGENT_EVM_ADDRESS, HL_ACCOUNT_ADDRESS in the Keychain.")
    return 0


def _b64url(b: bytes) -> str:
    return base64.urlsafe_b64encode(b).rstrip(b"=").decode()


def _bybit_result(resp: dict, what: str) -> dict:
    code = resp.get("retCode", resp.get("ret_code"))
    if code not in (None, 0):
        raise Fail(f"Bybit {what} failed: retCode={code} retMsg={resp.get('retMsg', resp.get('ret_msg'))}")
    return resp.get("result", resp)


def _bybit_store_ai_account(token: str, sub_member_id: str | None, create: bool) -> int:
    params = {}
    if sub_member_id:
        params["sub_member_id"] = sub_member_id
    if create:
        params["is_create"] = "true"
    url = BYBIT_OAUTH["ai_accounts"] + ("?" + urllib.parse.urlencode(params) if params else "")
    result = _bybit_result(http_json("GET", url, headers={"Authorization": f"Bearer {token}"}), "ai_accounts")
    accounts = result if isinstance(result, list) else result.get("accounts") if isinstance(result, dict) else None
    if isinstance(accounts, list) and sub_member_id:
        # Bybit returns {"accounts": [{sub_member_id, nickname, api_key, api_secret}, ...]} even when a
        # sub_member_id is requested; take exactly the requested entry, never another one.
        chosen = [a for a in accounts if str(a.get("sub_member_id")) == str(sub_member_id)]
        if len(chosen) != 1:
            raise Fail(f"sub_member_id {sub_member_id} not among the {len(accounts)} AI sub-accounts Bybit returned")
        result, accounts = chosen[0], None
    if isinstance(accounts, list):
        print("Bybit returned a list of AI sub-accounts; choose one and re-run with --sub-member-id:")
        for a in accounts:
            print(f"  sub_member_id={a.get('sub_member_id')} nickname={a.get('nickname', '')!r}")
        if len(accounts) < 5:
            print("  (or --create to make a new AI sub-account)")
        return 2
    if not isinstance(result, dict) or not result.get("api_key") or not result.get("api_secret"):
        raise Fail("Bybit ai_accounts response had no api_key/api_secret")
    kc_set("BYBIT_API_KEY", result["api_key"], overwrite=True)
    kc_set("BYBIT_API_SECRET", result["api_secret"], overwrite=True)
    kc_set("BYBIT_SUB_UID", str(result.get("sub_member_id", "")), overwrite=True)
    print(f"Stored Bybit AI sub-account credentials: sub UID {result.get('sub_member_id')}, "
          f"api key {len(result['api_key'])} chars, secret {len(result['api_secret'])} chars.")
    return 0


OAUTH_STATE_DIR = Path.home() / ".local/share/rust_crypto_mm/oauth"


def _bybit_exchange_code(code: str, verifier: str) -> int:
    form = urllib.parse.urlencode({"client_id": BYBIT_OAUTH["client_id"], "code": code,
                                   "code_verifier": verifier}).encode()
    tok = _bybit_result(http_json("POST", BYBIT_OAUTH["token"], body=form, attempts=4,
                                  headers={"Content-Type": "application/x-www-form-urlencoded"}), "token exchange")
    if not tok.get("access_token"):
        raise Fail("Bybit token exchange returned no access_token")
    kc_set("BYBIT_OAUTH_ACCESS_TOKEN", tok["access_token"], overwrite=True)
    if tok.get("refresh_token"):
        kc_set("BYBIT_OAUTH_REFRESH_TOKEN", tok["refresh_token"], overwrite=True)
    print(f"OAuth token stored (expires_in={tok.get('expires_in')}s, "
          f"refresh_expires_in={tok.get('refresh_token_expires_in')}s).")
    return 0


def cmd_bybit_oauth(args: argparse.Namespace) -> int:
    verifier = _b64url(os.urandom(32))
    challenge = _b64url(hashlib.sha256(verifier.encode()).digest())
    state = secrets.token_hex(16)
    redirect_uri = f"http://127.0.0.1:{args.port}/callback"
    got: dict[str, str] = {}
    done = threading.Event()
    lock = threading.Lock()

    # Keep the PKCE verifier on disk (0600) until the exchange succeeds, so a crash after the user
    # approved can still be redeemed with `bybit-oauth-redeem` instead of another 2FA round.
    OAUTH_STATE_DIR.mkdir(parents=True, exist_ok=True)
    OAUTH_STATE_DIR.chmod(0o700)
    pending = OAUTH_STATE_DIR / "bybit_pending.json"
    fd = os.open(pending, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as fh:
        json.dump({"state": state, "code_verifier": verifier, "created_at": int(time.time())}, fh)

    class Handler(http.server.BaseHTTPRequestHandler):
        timeout = 15  # an idle browser preconnect must not pin a handler forever

        def log_message(self, *_a):  # the request line carries the auth code: never log it
            pass

        def do_GET(self):
            u = urllib.parse.urlsplit(self.path)
            if u.path != "/callback":
                self.send_response(404)
                self.end_headers()
                return
            q = urllib.parse.parse_qs(u.query)
            with lock:
                if "code" not in got:
                    if q.get("state", [""])[0] != state:
                        got["error"] = "state_mismatch"
                    elif q.get("code"):
                        got.pop("error", None)
                        got["code"] = q["code"][0]
                    else:
                        got["error"] = q.get("error", ["authorization_failed"])[0]
                ok = "code" in got
            done.set()
            try:
                self.send_response(200 if ok else 400)
                self.send_header("Content-Type", "text/plain; charset=utf-8")
                self.end_headers()
                self.wfile.write(b"Authorized. You can close this tab." if ok else b"Authorization failed.")
            except OSError:
                pass  # browser navigated away; the code is already captured

    server = http.server.ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    authorize_url = BYBIT_OAUTH["authorize"] + "?" + urllib.parse.urlencode({
        "client_id": BYBIT_OAUTH["client_id"], "response_type": "code", "scope": BYBIT_OAUTH["scope"],
        "state": state, "redirect_uri": redirect_uri, "code_challenge": challenge,
        "code_challenge_method": "S256",
    })
    print(f"AUTHORIZE_URL {authorize_url}", flush=True)
    print(f"Waiting up to {args.timeout}s for the callback on {redirect_uri} ...", flush=True)
    if not done.wait(args.timeout):
        server.shutdown()
        raise Fail("timed out waiting for Bybit authorization")
    server.shutdown()
    if "code" not in got:
        raise Fail(f"Bybit authorization failed: {got.get('error')}")
    with open(pending, "w") as fh:  # keep the captured code with its verifier until redeemed
        json.dump({"state": state, "code_verifier": verifier, "code": got["code"],
                   "created_at": int(time.time())}, fh)
    try:
        _bybit_exchange_code(got["code"], verifier)
    except Fail as e:
        raise Fail(f"{e}. The code is saved; within 10 minutes run: mmkeys.py bybit-oauth-redeem --create") from None
    pending.unlink(missing_ok=True)
    return _bybit_store_ai_account(kc_require("BYBIT_OAUTH_ACCESS_TOKEN"), args.sub_member_id, args.create)


def cmd_bybit_oauth_redeem(args: argparse.Namespace) -> int:
    """Redeem a pending authorization: the code captured by a failed `bybit-oauth`, or one shown on
    Bybit's page when the localhost callback was blocked (read from stdin, never argv)."""
    pending = OAUTH_STATE_DIR / "bybit_pending.json"
    if not pending.exists():
        raise Fail(f"no pending authorization at {pending}; start with `bybit-oauth`")
    st = json.loads(pending.read_text())
    if time.time() - st["created_at"] > 1800:
        raise Fail("pending authorization is older than 30 minutes; start again with `bybit-oauth`")
    code = st.get("code") or sys.stdin.readline().strip()
    if not code or not SAFE_VALUE.match(code):
        raise Fail("expected the authorization code on stdin")
    _bybit_exchange_code(code, st["code_verifier"])
    pending.unlink(missing_ok=True)
    return _bybit_store_ai_account(kc_require("BYBIT_OAUTH_ACCESS_TOKEN"), args.sub_member_id, args.create)


def cmd_bybit_fetch(args: argparse.Namespace) -> int:
    """Re-fetch AI sub-account credentials with the stored OAuth tokens (refreshing if needed)."""
    token = kc_get("BYBIT_OAUTH_ACCESS_TOKEN")
    if args.refresh or token is None:
        refresh = kc_require("BYBIT_OAUTH_REFRESH_TOKEN")
        form = urllib.parse.urlencode({"client_id": BYBIT_OAUTH["client_id"], "refresh_token": refresh}).encode()
        tok = _bybit_result(http_json("POST", BYBIT_OAUTH["refresh"], body=form,
                                      headers={"Content-Type": "application/x-www-form-urlencoded"}), "token refresh")
        token = tok["access_token"]
        kc_set("BYBIT_OAUTH_ACCESS_TOKEN", token, overwrite=True)
        if tok.get("refresh_token"):
            kc_set("BYBIT_OAUTH_REFRESH_TOKEN", tok["refresh_token"], overwrite=True)
        print("Refreshed Bybit OAuth access token.")
    return _bybit_store_ai_account(token, args.sub_member_id, args.create)


def cmd_hl_approve_agent(args: argparse.Namespace) -> int:
    from eth_account import Account
    from hyperliquid.exchange import Exchange
    from hyperliquid.utils import constants

    if kc_get("HL_API_WALLET_PRIVATE_KEY") is not None and not args.replace:
        raise Fail("HL_API_WALLET_PRIVATE_KEY already exists; pass --replace to approve a new one (the old one stays approved until revoked or expired)")
    master = Account.from_key(kc_require("AGENT_EVM_PRIVATE_KEY"))
    hl_account = kc_require("HL_ACCOUNT_ADDRESS")
    if master.address.lower() != hl_account.lower():
        raise Fail("HL_ACCOUNT_ADDRESS does not match AGENT_EVM_PRIVATE_KEY's address; refusing to approve")
    name = args.name
    if args.valid_days:
        until_ms = int((time.time() + args.valid_days * 86400) * 1000)
        name = f"{name} valid_until {until_ms}"
    ex = Exchange(master, constants.MAINNET_API_URL, timeout=HTTP_TIMEOUT_S)
    result, agent_key = ex.approve_agent(name)
    if not isinstance(result, dict) or result.get("status") != "ok":
        raise Fail(f"Hyperliquid approveAgent rejected: {result}")
    agent = Account.from_key(agent_key)
    kc_set("HL_API_WALLET_PRIVATE_KEY", agent_key, overwrite=True)
    kc_set("HL_API_WALLET_ADDRESS", agent.address, overwrite=True)
    print(f"Approved Hyperliquid API wallet {agent.address} ({name!r}) for {master.address}.")
    return 0


def cmd_lighter_capture(args: argparse.Namespace) -> int:
    """Store a Lighter API key that a browser page displayed, without the key reaching a terminal.

    stdin is the output of a browser automation run. Lines starting with LIGHTER_CANDIDATES_TAG
    carry a JSON list of {"label", "value"} strings read from the page; every other line is echoed
    with long hex runs redacted. The candidate whose value the signer accepts for
    (account_index, api_key_index) is stored; nothing secret is printed.
    """
    if kc_get("LIGHTER_API_PRIVATE_KEY") is not None and not args.replace:
        raise Fail("LIGHTER_API_PRIVATE_KEY already exists; pass --replace to store a new one")
    candidates: list[dict] = []
    for line in sys.stdin:
        if line.startswith(LIGHTER_CANDIDATES_TAG):
            try:
                found = json.loads(line[len(LIGHTER_CANDIDATES_TAG):])
            except json.JSONDecodeError:
                raise Fail("candidate line is not valid JSON") from None
            candidates += [c for c in found if isinstance(c, dict) and isinstance(c.get("value"), str)]
            continue
        # Truncated page text can carry key fragments, so redact shorter runs than HEX_RUN does.
        sys.stdout.write(ECHO_HEX_RUN.sub(lambda m: f"[hex redacted, {len(m.group())} chars]", line))
        sys.stdout.flush()
    if not candidates:
        raise Fail("no candidates on stdin; nothing stored")
    keys, reasons = [], []
    for c in candidates:
        value = c["value"].strip().removeprefix("0x")
        label = ECHO_HEX_RUN.sub("[hex]", str(c.get("label", "?")))[:60]
        if re.fullmatch(r"[0-9a-fA-F]{64}|[0-9a-fA-F]{80}", value):
            keys.append((label, value))
        else:
            reasons.append(f"{label!r}: not a 32/40-byte hex key ({len(value)} chars)")
    # The page may show the key before the owner's wallet signature registers it; poll until then.
    match, deadline = None, time.monotonic() + args.wait_seconds
    while match is None and keys:
        last = []
        for label, value in keys:
            why = lighter_key_matches(value, args.account_index, args.api_key_index)
            if why is None:
                match = (label, value)
                break
            last.append(f"{label!r}: {HEX_RUN.sub('[hex]', why)[:160]}")
        if match is None:
            if time.monotonic() >= deadline:
                reasons += last
                break
            print(f"waiting for Lighter to register a key at index {args.api_key_index}…", file=sys.stderr, flush=True)
            time.sleep(10)
    if match is None:
        raise Fail("no candidate matches the key registered at account "
                   f"{args.account_index} index {args.api_key_index}: " + "; ".join(reasons))
    owner = lighter_get("/api/v1/account", {"by": "index", "value": args.account_index})
    accounts = owner.get("accounts") or []
    l1 = accounts[0].get("l1_address") if accounts else None
    if not l1:
        raise Fail(f"account {args.account_index} has no l1_address in Lighter's response")
    kc_set("LIGHTER_API_PRIVATE_KEY", match[1], overwrite=True)
    kc_set("LIGHTER_ACCOUNT_INDEX", str(args.account_index), overwrite=True)
    kc_set("LIGHTER_API_KEY_INDEX", str(args.api_key_index), overwrite=True)
    kc_set("LIGHTER_L1_ADDRESS", l1, overwrite=True)
    print(f"Stored the Lighter API key shown as {match[0]!r} ({len(match[1]) // 2}-byte key) for account "
          f"{args.account_index}, index {args.api_key_index}, owner {l1}.")
    return 0


def _check(label: str, fn) -> bool:
    try:
        msg = fn()
    except Fail as e:
        print(f"FAIL  {label}: {e}")
        return False
    except Exception as e:  # noqa: BLE001 - verification must report, not crash
        print(f"FAIL  {label}: {type(e).__name__}: {e}")
        return False
    if msg is None:
        print(f"SKIP  {label}: credentials not set")
        return True
    print(f"PASS  {label}: {msg}")
    return True


def _source(args: argparse.Namespace):
    if args.env_file:
        vals = {}
        for line in Path(args.env_file).read_text().splitlines():
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                vals[k.strip()] = v.strip()
        return vals.get
    return kc_get


def cmd_verify(args: argparse.Namespace) -> int:
    get = _source(args)
    ok = True

    def evm():
        pk, addr = get("AGENT_EVM_PRIVATE_KEY"), get("AGENT_EVM_ADDRESS")
        if not pk:
            return None
        from eth_account import Account
        derived = Account.from_key(pk).address
        if derived.lower() != (addr or "").lower():
            raise Fail(f"key derives {derived}, stored address is {addr}")
        eth = int(rpc_call(ARBITRUM_RPC, "eth_getBalance", [derived, "latest"]), 16)
        data = "0x70a08231" + derived[2:].lower().rjust(64, "0")
        usdc = int(rpc_call(ARBITRUM_RPC, "eth_call", [{"to": ARBITRUM_USDC, "data": data}, "latest"]), 16)
        return f"{derived} key matches; Arbitrum ETH {eth / 1e18:.6f}, USDC {usdc / 1e6:.2f}"

    def hl_account():
        acct = get("HL_ACCOUNT_ADDRESS")
        if not acct:
            return None
        perp = hl_info({"type": "clearinghouseState", "user": acct})
        spot = hl_info({"type": "spotClearinghouseState", "user": acct})
        usdc_spot = next((b["total"] for b in spot.get("balances", []) if b.get("coin") == "USDC"), "0")
        return f"{acct} perp account value {perp['marginSummary']['accountValue']} USDC, spot USDC {usdc_spot}"

    def hl_agent():
        agent, acct = get("HL_API_WALLET_ADDRESS"), get("HL_ACCOUNT_ADDRESS")
        pk = get("HL_API_WALLET_PRIVATE_KEY")
        if not agent or not pk:
            return None
        try:
            from eth_account import Account
            if Account.from_key(pk).address.lower() != agent.lower():
                raise Fail("HL_API_WALLET_PRIVATE_KEY does not derive HL_API_WALLET_ADDRESS")
        except ImportError:
            pass  # host check without eth-account: role check below still runs
        role = hl_info({"type": "userRole", "user": agent})
        if role.get("role") != "agent" or role.get("data", {}).get("user", "").lower() != (acct or "").lower():
            raise Fail(f"userRole for {agent} is {role}; expected agent of {acct}")
        agents = hl_info({"type": "extraAgents", "user": acct})
        mine = next((a for a in agents if a.get("address", "").lower() == agent.lower()), None)
        until = mine.get("validUntil") if mine else None
        until_s = time.strftime("%Y-%m-%d", time.gmtime(until / 1000)) if until else "no expiry listed"
        return f"{agent} is an approved agent of {acct} (valid until {until_s}); cannot withdraw by design"

    def bybit():
        key, sec = get("BYBIT_API_KEY"), get("BYBIT_API_SECRET")
        if not key or not sec:
            return None
        info = bybit_signed_get("/v5/user/query-api", {}, key, sec)
        perms = {k: v for k, v in (info.get("permissions") or {}).items() if v}
        if any(k.lower().startswith("withdraw") for k in perms) or "Withdraw" in json.dumps(perms):
            raise Fail(f"key has withdrawal permission: {perms}")
        bal = bybit_signed_get("/v5/account/wallet-balance", {"accountType": "UNIFIED"}, key, sec)
        equity = (bal.get("list") or [{}])[0].get("totalEquity", "?")
        return (f"uid {info.get('userID')} (master={info.get('isMaster')}, parent {info.get('parentUid')}), "
                f"readOnly={info.get('readOnly')}, expires {info.get('expiredAt') or 'never'}, "
                f"ips={info.get('ips')}, permissions={perms}, UTA equity {equity} USD")

    def lighter_key():
        pk, acct, idx = get("LIGHTER_API_PRIVATE_KEY"), get("LIGHTER_ACCOUNT_INDEX"), get("LIGHTER_API_KEY_INDEX")
        if not pk or not acct or not idx:
            return None
        why = lighter_key_matches(pk, int(acct), int(idx))
        if why is not None:
            raise Fail(f"key at account {acct} index {idx} does not match: {HEX_RUN.sub('[hex]', why)[:200]}")
        keys = lighter_get("/api/v1/apikeys", {"account_index": acct, "api_key_index": idx}).get("api_keys") or []
        kind = {0: "Schnorr", 1: "ECDSA"}.get(keys[0].get("key_type"), "?") if keys else "?"
        info = (lighter_get("/api/v1/account", {"by": "index", "value": acct}).get("accounts") or [{}])[0]
        return (f"{kind} key matches account {acct} index {idx} (owner {info.get('l1_address')}, "
                f"sub-account={info.get('account_type') == 1}), collateral {info.get('collateral')} USDC")

    ok &= _check("agent EVM hot wallet", evm)
    ok &= _check("Hyperliquid account", hl_account)
    ok &= _check("Hyperliquid API wallet", hl_agent)
    ok &= _check("Bybit AI sub-account key", bybit)
    try:
        import lighter  # noqa: F401
    except ImportError:
        print("SKIP  Lighter API key: lighter-sdk not installed in this Python")
    else:
        ok &= _check("Lighter API key", lighter_key)
    return 0 if ok else 1


def _exportable(*scopes: Scope) -> dict[str, str]:
    """Keychain values of the set entries in `scopes`; unset entries are skipped."""
    out = {}
    for e in ENTRIES:
        if e.scope in scopes:
            v = kc_get(e.name)
            if v:
                out[e.name] = v
    return out


def cmd_write_env(args: argparse.Namespace) -> int:
    target = Path(args.path).resolve()
    vals = _exportable(Scope.LOCAL, Scope.HOST)
    if not vals:
        raise Fail("nothing to write: no exportable entries in the Keychain")
    lines = ["# Generated by scripts/secrets/mmkeys.py write-env from the macOS Keychain.",
             "# Do not edit by hand; re-run write-env after rotating. Never commit.", ""]
    lines += [f"{k}={v}" for k, v in vals.items()]
    fd, tmp = tempfile.mkstemp(dir=target.parent, prefix=".env.tmp-")
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w") as f:
            f.write("\n".join(lines) + "\n")
        os.replace(tmp, target)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise
    print(f"Wrote {len(vals)} entries to {target} (0600): {', '.join(vals)}")
    return 0


def cmd_push_aws(args: argparse.Namespace) -> int:
    vals = _exportable(Scope.HOST)
    if not vals:
        raise Fail("nothing to push: no exportable entries in the Keychain")
    for k in vals:
        if not ENV_NAME.match(k):
            raise Fail(f"bad env name {k}")
    with tempfile.TemporaryDirectory(prefix="mmkeys-") as d:
        p = Path(d) / "secret.json"
        p.touch(mode=0o600)
        p.write_text(json.dumps(vals))
        r = subprocess.run(
            ["aws", "secretsmanager", "put-secret-value", "--secret-id", args.secret_id,
             "--secret-string", f"file://{p}", "--profile", args.profile, "--region", args.region,
             "--output", "json", "--cli-connect-timeout", "10", "--cli-read-timeout", "30"],
            capture_output=True, text=True, timeout=90,
        )
    if r.returncode != 0:
        raise Fail(f"put-secret-value failed (exit {r.returncode}): {r.stderr.strip()[:400]}")
    version = json.loads(r.stdout).get("VersionId")
    print(f"Pushed {len(vals)} entries to {args.secret_id} ({args.region}), version {version}: {', '.join(vals)}")
    return 0


def main(argv: list[str]) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("status", help="list known names, whether each is set, and where it is exported")
    sub.add_parser("new-evm-wallet", help="generate the agent hot wallet (refuses if one exists)")

    o = sub.add_parser("bybit-oauth", help="authorize a Bybit AI sub-account via OAuth (PKCE, localhost callback)")
    o.add_argument("--port", type=int, default=9876)
    o.add_argument("--timeout", type=int, default=600)
    g = o.add_mutually_exclusive_group()
    g.add_argument("--sub-member-id")
    g.add_argument("--create", action="store_true", help="create a new AI sub-account")

    r = sub.add_parser("bybit-oauth-redeem", help="redeem a code shown on Bybit's page (code on stdin)")
    g3 = r.add_mutually_exclusive_group()
    g3.add_argument("--sub-member-id")
    g3.add_argument("--create", action="store_true")

    f = sub.add_parser("bybit-fetch", help="re-fetch AI sub-account keys with the stored OAuth token")
    f.add_argument("--refresh", action="store_true")
    g2 = f.add_mutually_exclusive_group()
    g2.add_argument("--sub-member-id")
    g2.add_argument("--create", action="store_true")

    h = sub.add_parser("hl-approve-agent", help="approve a trade-only Hyperliquid API wallet for the hot wallet")
    h.add_argument("--name", default="mm-agents")
    h.add_argument("--valid-days", type=int, default=180)
    h.add_argument("--replace", action="store_true")

    lc = sub.add_parser("lighter-capture", help="store a Lighter API key read from a browser page (candidates on stdin)")
    lc.add_argument("--account-index", type=int, required=True)
    lc.add_argument("--api-key-index", type=int, required=True)
    lc.add_argument("--replace", action="store_true")
    lc.add_argument("--wait-seconds", type=int, default=180,
                    help="how long to wait for the key to be registered on Lighter (default 180)")

    v = sub.add_parser("verify", help="check every stored credential against its venue (read-only)")
    v.add_argument("--env-file", help="read values from a dotenv file instead of the Keychain (hosts)")

    w = sub.add_parser("write-env", help="write .env.local and host-scoped entries to a 0600 dotenv file")
    w.add_argument("path", nargs="?", default=str(REPO_ROOT / ".env.local"))

    a = sub.add_parser("push-aws", help="put host-scoped entries into an AWS Secrets Manager secret")
    a.add_argument("--secret-id", required=True)
    a.add_argument("--profile", required=True)
    a.add_argument("--region", required=True)

    args = p.parse_args(argv)
    handlers = {
        "status": cmd_status, "new-evm-wallet": cmd_new_evm_wallet, "bybit-oauth": cmd_bybit_oauth,
        "bybit-oauth-redeem": cmd_bybit_oauth_redeem,
        "bybit-fetch": cmd_bybit_fetch, "hl-approve-agent": cmd_hl_approve_agent,
        "lighter-capture": cmd_lighter_capture, "verify": cmd_verify,
        "write-env": cmd_write_env, "push-aws": cmd_push_aws,
    }
    try:
        return handlers[args.cmd](args)
    except Fail as e:
        print(f"error: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
