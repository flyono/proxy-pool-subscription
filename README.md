# Proxy Pool Subscription

Daily updated proxy pool aggregated from publicly published node feeds,
deduplicated and verified end to end with a Mihomo delay test. Last update:
**2026-12-25 23:27:51** (UTC).

## Subscription links

- Clash / Mihomo: `https://raw.githubusercontent.com/flyono/proxy-pool-subscription/main/clash.yaml`
- Universal Base64 (v2rayNG / Shadowrocket / NekoBox): `https://raw.githubusercontent.com/flyono/proxy-pool-subscription/main/subscription.txt`
- Plain node list: `https://raw.githubusercontent.com/flyono/proxy-pool-subscription/main/list.txt`

Import the link that matches your client, then choose the `AUTO` group in
Clash/Mihomo so the client re-tests nodes and picks a working one.

## Current pool

- Clash/Mihomo nodes kept: 100 (delay-test passed: 804 of 900 tested, unique seen: 3023)
- Universal nodes kept: 100 (check passed: 2895, unique seen: 2951)

## How it updates

GitHub Actions runs `scripts/update_pool.py` once a day. The script fetches
the public sources below, deduplicates nodes, checks TCP reachability,
delay-tests candidates through a Mihomo core (a real HTTP request via
each node), keeps up to 100 verified nodes, and commits refreshed
files. Only nodes that actually carried traffic are published.

Sources: MetaFetch, NodesRadar, awesome-vpn, free-vpn-subscriptions.

## Warning

These are publicly shared third-party nodes. They can disappear, be slow,
or be operated by unknown parties. Do not use them for banking or other
sensitive accounts, and do not publish private or paid subscription nodes
in this public repository.
