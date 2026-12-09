# shellcheck shell=bash
# Runs on a trading host as root over SSM (see infra/aws/sync_trading_secrets.sh), after the caller
# prepends validated `SECRET_ARN='...'` and `REGION='...'` assignments. Fetches the host's trading
# secret with the instance role, renders /etc/mm/trading.env (0600 root:root) atomically, prints only
# entry names, then checks the Bybit and Hyperliquid keys from this host's IP.
: "${SECRET_ARN:?SECRET_ARN must be set by the caller}"
: "${REGION:?REGION must be set by the caller}"
umask 077
# Root only, like every /etc/mm/*.env (host_accounts.sh): systemd reads EnvironmentFile= as root.
install -d -m 0700 -o root -g root /etc/mm
tmp="$(mktemp /etc/mm/.trading.env.XXXXXX)"
trap 'rm -f "$tmp"' EXIT
aws --cli-connect-timeout 10 --cli-read-timeout 30 secretsmanager get-secret-value \
    --region "$REGION" --secret-id "$SECRET_ARN" --query SecretString --output text \
  | jq -r 'if type != "object" then error("secret is not a JSON object") else . end
      | to_entries[]
      | if (.key | test("^[A-Z][A-Z0-9_]*$")) and (.value | type == "string") and ((.value | test("[\\n\\r]")) | not)
        then "\(.key)=\(.value)" else error("rejected entry \(.key)") end' > "$tmp"
[[ -s "$tmp" ]] || { echo "rendered trading.env is empty" >&2; exit 1; }
chown root:root "$tmp"
chmod 0600 "$tmp"
mv -f "$tmp" /etc/mm/trading.env
trap - EXIT
echo "rendered /etc/mm/trading.env (0600 root:root): $(cut -d= -f1 /etc/mm/trading.env | paste -sd, -)"

python3 -I - <<'PY'
import hashlib, hmac, json, sys, time, urllib.request
env = {}
for line in open("/etc/mm/trading.env"):
    line = line.rstrip("\n")
    if line and not line.startswith("#") and "=" in line:
        k, v = line.split("=", 1)
        env[k] = v

def call(url, headers=None, body=None):
    req = urllib.request.Request(url, data=body, headers={"User-Agent": "rust_crypto_mm-host-check/1.0", **(headers or {})})
    with urllib.request.urlopen(req, timeout=15) as r:
        return json.loads(r.read())

ok = True
if env.get("BYBIT_API_KEY") and env.get("BYBIT_API_SECRET"):
    k, s = env["BYBIT_API_KEY"], env["BYBIT_API_SECRET"]
    ts, rw = str(int(time.time() * 1000)), "10000"
    sig = hmac.new(s.encode(), (ts + k + rw).encode(), hashlib.sha256).hexdigest()
    r = call("https://api.bybit.com/v5/user/query-api",
             {"X-BAPI-API-KEY": k, "X-BAPI-TIMESTAMP": ts, "X-BAPI-RECV-WINDOW": rw, "X-BAPI-SIGN": sig})
    if r.get("retCode") == 0:
        res = r["result"]
        print(f"PASS bybit from host: uid {res.get('userID')}, readOnly={res.get('readOnly')}, expires {res.get('expiredAt')}")
    else:
        ok = False
        print(f"FAIL bybit from host: retCode={r.get('retCode')} retMsg={r.get('retMsg')}")
else:
    print("SKIP bybit: not in trading.env")

if env.get("HL_API_WALLET_ADDRESS") and env.get("HL_ACCOUNT_ADDRESS"):
    r = call("https://api.hyperliquid.xyz/info", {"Content-Type": "application/json"},
             json.dumps({"type": "userRole", "user": env["HL_API_WALLET_ADDRESS"]}).encode())
    owner = (r.get("data") or {}).get("user", "")
    if r.get("role") == "agent" and owner.lower() == env["HL_ACCOUNT_ADDRESS"].lower():
        print(f"PASS hyperliquid from host: {env['HL_API_WALLET_ADDRESS']} is an agent of {owner}")
    else:
        ok = False
        print(f"FAIL hyperliquid from host: userRole={r}")
else:
    print("SKIP hyperliquid API wallet: not in trading.env")

# The host has no Lighter signer here, so this proves the slot is registered and reachable from this
# IP; `mmkeys.py verify` on the operator's Mac proves the stored private key matches it.
if env.get("LIGHTER_API_PRIVATE_KEY") and env.get("LIGHTER_ACCOUNT_INDEX") and env.get("LIGHTER_API_KEY_INDEX"):
    acct, idx = env["LIGHTER_ACCOUNT_INDEX"], env["LIGHTER_API_KEY_INDEX"]
    r = call(f"https://mainnet.zklighter.elliot.ai/api/v1/apikeys?account_index={acct}&api_key_index={idx}")
    keys = [k for k in r.get("api_keys") or [] if str(k.get("api_key_index")) == idx]
    if r.get("code") == 200 and keys:
        print(f"PASS lighter from host: key slot {idx} registered on account {acct}")
    else:
        ok = False
        print(f"FAIL lighter from host: no key at account {acct} index {idx}: code={r.get('code')}")
else:
    print("SKIP lighter: not in trading.env")

sys.exit(0 if ok else 1)
PY
