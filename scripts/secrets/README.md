# Trading credentials for agents

`mmkeys.py` creates, stores, verifies and distributes the venue credentials research agents trade
with. It never prints a secret: output shows names, lengths and public addresses only.

## What exists and what it can do

| Env var | Venue | Can trade | Can withdraw | Blast radius |
|---|---|---|---|---|
| `AGENT_EVM_PRIVATE_KEY` / `AGENT_EVM_ADDRESS` | Any EVM chain, and its own Hyperliquid account | yes | **yes** (it is the wallet) | whatever is sent to this address |
| `HL_API_WALLET_PRIVATE_KEY` / `HL_API_WALLET_ADDRESS`, `HL_ACCOUNT_ADDRESS` | Hyperliquid (account = the hot wallet) | yes | no | margin in the hot wallet's HL account |
| `BYBIT_API_KEY` / `BYBIT_API_SECRET`, `BYBIT_SUB_UID` | Bybit **AI sub-account** (OAuth, HMAC key) | yes | no (Bybit-enforced) | funds moved into the AI sub-account (Bybit asset cap) |
| `LIGHTER_API_PRIVATE_KEY`, `LIGHTER_ACCOUNT_INDEX`, `LIGHTER_API_KEY_INDEX`, `LIGHTER_L1_ADDRESS` | Lighter **sub-account** `mm-agents` (Schnorr key, slot 5) | yes | only back to the owner's MetaMask (`LIGHTER_L1_ADDRESS`); transfers to other owners need the wallet | funds moved into the sub-account |
| `BYBIT_OAUTH_*` | Bybit OAuth tokens | — | — | Keychain only, never exported |
| `R2_BUCKET`, `R2_ACCOUNT_ID`, `R2_ENDPOINT_URL`, `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY` | Cloudflare R2 tick archive (optional) | — | — | read/write on the bucket; `.env.local` only, never in a host's `trading.env` |

The owner's MetaMask wallet, main Hyperliquid, Bybit and Lighter accounts are **not** here and
must never be. Capital at risk is set by how much the owner funds the hot wallet, the Bybit AI
sub-account and the Lighter `mm-agents` sub-account, plus Bybit's per-sub-account asset cap and
leverage limit.

## Where values live

```
macOS Keychain (service rust_crypto_mm)        source of truth
  ├─ <repo>/.env.local (0600, gitignored)       mmkeys.py write-env (trading + R2 entries)
  └─ AWS Secrets Manager <host>/trading-keys-*  infra/aws/sync_trading_secrets.sh (trading only)
       └─ /etc/mm/trading.env (0600 root:root)  rendered on the host by its instance role;
                                                mm-engine.service loads it
```

Each entry's scope is in `mmkeys.py status`: `keychain only`, `keychain+.env.local` (the R2
entries) or `keychain+.env.local+host`. R2 entries are optional and never pushed to a host's
`trading.env`, so `mm-engine` never holds storage credentials; a host's shipper reads its own
`/etc/mm/r2-shipper.env`, filled in over SSM ([infra/aws/README.md](../../infra/aws/README.md)).

Agents on the Mac read `.env.local` (for example `set -a; source .env.local; set +a`). On a host, no
service account can read `/etc/mm/trading.env` (`/etc/mm` is `0700 root:root`, every `*.env` `0600
root:root`, per `infra/aws/host_accounts.sh`): systemd reads it as root through
`EnvironmentFile=-/etc/mm/trading.env` in `mm-engine.service` and passes the values only to that unit,
which then runs as `mm-engine`. To give another unit credentials, add the `EnvironmentFile=` line to
that unit; never loosen the file's mode or owner. Never copy values anywhere else, put them in argv,
configs, logs, commits, or chat.

## Setup and common operations

```bash
python3 -m venv ~/.local/share/rust_crypto_mm/venv
~/.local/share/rust_crypto_mm/venv/bin/pip install -r scripts/secrets/requirements.txt
K=~/.local/share/rust_crypto_mm/venv/bin/python

$K -I scripts/secrets/mmkeys.py status            # what is set, where it is exported
$K -I scripts/secrets/mmkeys.py verify            # read-only check of every key against its venue
$K -I scripts/secrets/mmkeys.py write-env         # refresh <repo>/.env.local
infra/aws/sync_trading_secrets.sh --profile personal --default   # push to AWS + render on host
```

- **Hot wallet**: `new-evm-wallet` creates it once and refuses to overwrite (a replaced funded key
  is lost money). Fund it from MetaMask with only what agents may lose.
- **Hyperliquid API wallet**: `hl-approve-agent` (the hot wallet's HL account must have received
  funds first; the cheapest way is a HyperCore Send from the owner's HL account, which costs a
  1 USDC fee to a never-used address). Valid 180 days (current key: until 2027-06-07, checked with
  `extraAgents`); re-run with `--replace` to rotate. Funds sent this way land in the spot balance.
- **Bybit**: `bybit-oauth --create` opens a PKCE flow; the owner approves in the browser with 2FA
  and the key lands in the Keychain via a localhost callback. If the browser blocks the callback,
  Bybit shows a one-time code on the page: `bybit-oauth-redeem --create` reads it from stdin
  within 10 minutes (Aside's browser has blocked the callback every time so far, so expect this
  path). The AI sub-account key has no IP allowlist, so Bybit expires it after 90 days (current
  key: 2027-03-09). Bybit issued no refresh token, so renewing means another `bybit-oauth` with
  2FA, then `bybit-fetch --sub-member-id <uid>` while the 24 h access token is valid.
- **Lighter**: the owner's account has a sub-account `mm-agents`; its key is made on Lighter's
  API Keys page (Tools → API Keys, while that sub-account is selected) with the owner's MetaMask
  signing. The page shows the private key only once and only behind a copy button, so a browser
  script intercepts the copy and pipes it into `lighter-capture --account-index <n> --api-key-index
  <k>`, which stores whichever copied value the signer accepts for that slot. Expiry is set on the
  key's page (current key: 2027-06-08, the 180-day maximum; another MetaMask signature to extend).
  The key is ECgFp5 Schnorr because the bundled `libs/lighter` signer predates ECDSA keys; Lighter
  is deprecating Schnorr, so before its announced cutoff update the signer to lighter-go >= 1.0.16
  and register an ECDSA key in the same slot. Funds move into the sub-account with the Transfer
  button on Tools → Sub-Accounts.
- **Rotate anywhere**: update the Keychain, then `write-env` and `sync_trading_secrets.sh`.
- **Revoke**: delete the Bybit AI sub-account, revoke the HL API wallet in the Hyperliquid UI,
  revoke Lighter key 5 on the sub-account's API Keys page, and sweep the hot wallet back to
  MetaMask.
