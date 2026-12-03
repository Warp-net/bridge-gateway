# Deploying the bridge-gateway

A step-by-step runbook for putting Warpnet users on the Fediverse and Nostr,
served on a domain of your own behind a TLS-terminating reverse proxy.

The official gateway runs at `bridge.warpnet.site`: `GATEWAY_HOST` in
[deploy/docker-compose.yml](deploy/docker-compose.yml), with TLS terminated by
the droplet's shared Caddy (deployed from the warpnet repo, which owns ports 80
and 443 there).

Deployment is three parts: **A)** a domain and a reverse proxy, **B)** gathering
the Warpnet values, **C)** building and running the container — then verifying.

## Prerequisites

- **Docker** on the host that will run the gateway.
- A **domain** whose DNS you control, and ports 80 and 443 open on the host.
- Outbound internet — the gateway joins Warpnet through the network's public
  bootstrap nodes on its own; you don't run or point at a specific node.

The gateway keeps only its key on disk; profiles and the follower graph live in
Warpnet. It is agnostic to node, user, and network.

---

## A. Domain and reverse proxy

**A1. DNS.** Point an `A` record for the domain (e.g. `gw.example.org`) at the
host.

**A2. Reverse proxy.** The gateway serves plain HTTP on `GATEWAY_LISTEN`
(`127.0.0.1:4090`). Put a TLS-terminating proxy in front of it, e.g. Caddy,
which also gets and renews the certificate:

```sh
docker run -d --name gw-proxy --network host -v gw-proxy-data:/data \
  caddy:2-alpine caddy reverse-proxy --from gw.example.org --to 127.0.0.1:4090
```

Any other proxy works if it keeps the `Host` header (HTTP signatures cover it)
and sets `X-Forwarded-For` (the rate limiter keys clients by it).

---

## B. Warpnet settings (all optional)

The gateway joins Warpnet by itself and serves **any** user, so none of these
are required:

| Variable                    | When to set it                            | Default   |
| --------------------------- | ----------------------------------------- | --------- |
| `NODE_NETWORK`              | a non-default network, or several at once | `warpnet` |
| `GATEWAY_DISABLE_<NETWORK>` | to switch one node off                    | on        |
| `GATEWAY_DISCOVERY_HOST` | Mastodon instance supplying who-to-follow candidates; empty disables discovery | `mastodon.social` |
| `GATEWAY_NOSTR_RELAYS` | comma-separated `wss://` relays replacing the default Nostr relays | damus, primal, nos.lol, purplepag.es, user.kindpag.es |

Who-to-follow uses the instance's public `/api/v1/directory` (`order=active`,
`local=false`), cached in memory for five minutes. These are discovery candidates,
not personalized `/api/v2/suggestions`, which requires a Mastodon user's OAuth
token. The gateway's entry account exposes candidates through the standard
`PUBLIC_GET_USERS` route. Warpnet's existing user refresh stores their profiles on
the user node; who-to-follow then filters the owner and accounts already followed.
Discovery and foreign-account validation live in the gateway, which stores no
profiles on disk. The who-to-follow route remains available for compatibility.

`NODE_NETWORK` takes one network or a comma-separated list
(`warpnet,testnet`). Each name gets its own libp2p node in the one process, all
behind the single ActivityPub host: a handle carries no network, so a requested
user is resolved on whichever network has them, and everything that user does
afterwards stays on that network.

Each node has an off switch named after its network —
`GATEWAY_DISABLE_WARPNET`, `GATEWAY_DISABLE_TESTNET` — so one can be taken out
without rewriting the list. Only a real boolean (`true`, `1`) disables a node;
an unset or unparseable value leaves it running, so a typo can't silently drop a
network. If every network ends up disabled or unreachable, the gateway serves
the static profile only.

> [!IMPORTANT]
> **Never run two gateways from the same `/data`.** The libp2p peer id is
> derived from the RSA key in `/data`, so two processes sharing that state fight
> over one identity, and requests reach whichever wins. Since one process covers
> every network, one deployment per state is the whole deployment — use
> `GATEWAY_DISABLE_<NETWORK>` to narrow it rather than running a copy alongside.
> A gateway with its own `/data` is a different gateway with its own peer id and
> conflicts with nobody.

---

## C. Build and run (Docker)

**C1. Build the image** (run from the repository root — the build context is the
module root):

```sh
docker build -f Dockerfile.bridge-gateway -t bridge-gateway .
```

**C2. Run it:**

```sh
docker run -d --name warpnet-gw --network host -v warpnet-gw-data:/data \
  -e GATEWAY_HOST=gw.example.org \
  bridge-gateway
```

The gateway joins Warpnet through the network's bootstrap nodes on its own — no
`NODE_NETWORK` needed (add it only per the table in B).

- Fediverse traffic arrives through the proxy from A2 on the loopback listener.
  `--network host` keeps the Warpnet listeners (TCP 4040 for `warpnet`, 4041
  for `testnet`) reachable from other nodes, as in the official deployment.
- The `/data` volume holds the RSA key, so the peer id stays stable across
  restarts. Nothing else is written to disk. `GATEWAY_HOST` is what Fediverse
  followers store: changing it orphans them.
- The gateway's libp2p peer id is derived from that RSA key and logged at start
  (`nodeserver: serving … as <peer>`). Users of a self-hosted gateway set it as
  their gateway in the node settings; losing the key changes it.

---

## D. Verify

**D1. Logs:**

```sh
docker logs -f warpnet-gw
```

Look for:

```
bridge-gateway: joined Warpnet (warpnet); any user is resolvable via the network
bridge-gateway: serving public https://gw.example.org behind a reverse proxy on 127.0.0.1:4090
```

Any Warpnet user is reachable at `@<warpnet-user-id>@gw.example.org`.

**D2. From any Mastodon account**, search `@<warpnet-user-id>@gw.example.org`:
the profile should resolve, and **Follow** should flip to "Following" (not stay
pending). The gateway logs `inbox: Follow from …` and `accept: Follow accepted …`.

---

## Troubleshooting

| Symptom                                          | Cause → fix                                                                 |
| ------------------------------------------------ | --------------------------------------------------------------------------- |
| `GATEWAY_HOST is not set` on startup             | set `GATEWAY_HOST` to the public domain                                     |
| 502 from the domain                              | gateway not running, or the proxy points at a different `GATEWAY_LISTEN`    |
| `serving the static profile only` in logs        | couldn't reach Warpnet bootstrap → check outbound internet                  |
| handle doesn't resolve from Mastodon             | DNS or certificate not in place (A1, A2), or you searched the wrong host    |
| `signature verification failed` on inbound       | host clock drift → sync NTP                                                 |

---

## If the network is unreachable

If the gateway can't reach any Warpnet bootstrap peer, it logs `serving the
static profile only` and serves an empty source — no users resolve until it can
join. Check the container's outbound internet. Normally it joins automatically
and serves any user.

## Without Docker

The same binary runs directly with the same environment variables —
see "Run your own gateway" in [README.md](README.md).
