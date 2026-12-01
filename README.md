# kevaso-provider-linode

The [Kevaso](https://github.com/dlebee/kevaso) provider for Linode (Akamai Cloud). One binary, the
two sides of one `Provider` ([provider.yaml](provider.yaml)), which kevasod runs as hardened systemd units:

| Side | Runs on | Drivers | Does | Holds |
|---|---|---|---|---|
| controller | one worker (`placement: {on: workers}`) | KHI, KLBI, KAI (addresses), KSI, KDI | calls the Linode API for kevasod | the API token (the Provider's secret, key `token`) |
| node | every worker | KAI (announcer) | announces shared IPs over BGP when kevasod puts one on the host's loopback, withdraws it when it takes it off | nothing |

What it serves:

| | Name | What you get |
|---|---|---|
| Hosts | | Workers that are Linodes are recognised by their external or internal IP: `kvo describe host` shows the Linode and region, and the Linode's private address becomes the host's internal IP when the operator set none ([Addresses](#addresses)) |
| Load balancers | NodeBalancers | A service of `type: LoadBalancer` with `loadBalancer: { provider: linode }` gets its own NodeBalancer, a config per port, each to the ready silos' hosts on a node port over the private network (the node port is open to the NodeBalancer only). Services of one namespace that name the same `linode.kevaso.com/nodebalancer` share one, each on its own ports; it is made with the first and removed with the last. Its address is its own (a kept IP can't front it), on no host, so a silo can't send from it. It answers on IPv6 too: the service's status shows both (`loadBalancerIP`, `loadBalancerIPv6`), and the backends stay on private IPv4 |
| Provider IPs | reserved IPv4s | An `IP` of `type: Provider, provider: linode, region: R` is a Linode reserved IPv4 in R, shared with the region's Linodes and announced over BGP by whichever worker runs the silo using it (`hostPort: { ip: NAME }`), so it follows the silo within the region and the silo can send from it. Only regions with Linode's BGP failover. Deleting the silo keeps it; deleting the `IP` releases it. IPv4 only: Linode gives extra IPv6 only as /64 ranges, and a range moves between Linodes as one unit, so `family: IPv6` is refused at apply. For IPv6, use the worker's own (each Linode's SLAAC address is its `externalIPv6`, found by the worker) or a host address of a /64 added to that Linode. Sharing a second IPv4 with a Linode needs Linode support to raise the account's per-Linode IPv4 limit |
| Storage | `linode-block` | Block Storage, created in the host's region, attached to it, formatted once and mounted for a container silo |
| DNS | `linode` | Linode DNS records for an IngressClass's host names, and for ACME DNS-01 |

An address reserved for an `IP` is remembered by the controller side until core records it; one that
crashes in between leaves an unused reserved IPv4 in the account (Linode's reserved IPs carry no
label to find it by): the account's reserved IPs (Cloud Manager, or `GET /v4/networking/reserved/ips`) show them.

The provider shares, and on release unshares, only addresses it reserved: a machine's own address,
and sharing set up outside Kevaso, are never touched.

### Annotations

Declared to core, which refuses a misspelled one or a bad value at apply. Under the name of the
Provider (`linode-work.kevaso.com/…` for a second account); on a LoadBalancer
service:

| Annotation | Values | Default |
|---|---|---|
| `linode.kevaso.com/nodebalancer` | a name (lower-case letters, digits, `-`; 19 at most): share that NodeBalancer with the namespace's services naming it | one per service |
| `linode.kevaso.com/nodebalancer-type` | `common`, `premium` (Linode has plan types, not sizes); fixed when it is made | `common` |
| `linode.kevaso.com/client-conn-throttle` | 0–20 new connections per second per client IP; 0 is no limit | 0 |
| `linode.kevaso.com/algorithm` | `roundrobin`, `leastconn`, `source` | `roundrobin` |
| `linode.kevaso.com/proxy-protocol` | `none`, `v1`, `v2`: the client's address to the silo (it must speak PROXY protocol on that port); the only way a silo sees it behind a NodeBalancer | `none` |
| `linode.kevaso.com/check` | `connection`, `none` | `connection` |
| `linode.kevaso.com/check-interval`, `check-timeout`, `check-attempts` | seconds (2–3600), seconds (1–30, below the interval), tries (1–30) | 5, 3, 2 |

Services sharing a NodeBalancer share its type and throttle: the type is the first one's (another
type is refused), the throttle the last one set.

## Addresses

The provider never sets a host's `internalIP` or `externalIP`: the operator declares them when
installing it (`kvoadm worker install --host root@PUBLIC --kevasod PATH --external-ip PUBLIC`, or
`--internal-ip`; `kvoadm system install` and `system add` take the same two). From the
Linode's own record (`ipv4` in the Linode API) it reads only:

| Linode has | Provider reports | Host's internal IP | Host's external IP |
|---|---|---|---|
| a public IPv4 and a private IPv4 (192.168.128.0/17) | the private one, as `status.provider.privateAddress` | `spec.internalIP` if declared, else the private address | `spec.externalIP` as declared |
| a public IPv4 only | no private address | `spec.internalIP` if declared, else none | `spec.externalIP` as declared |

A host is recognised as a Linode when its declared internal or external IP is one of the Linode's
`ipv4` addresses. VLAN and VPC addresses are not in that list: the provider doesn't read them, and
a host declared only by such an address isn't recognised as a Linode.

On a Linode's public interface the public IPv4 is on the interface itself, so `hostPort: [external]`
opens on it. The provider and its tests only use Linodes with that interface (public plus the
optional private IPv4); a VPC interface whose public address is a 1:1 NAT hasn't been tried.

## Install

Put the token in a Secret of `kevaso-system`, then apply the Provider (and a StorageClass for
Block Storage, [examples/storageclass.yaml](examples/storageclass.yaml)):

```bash
kvo create secret linode -n kevaso-system --from-file token=FILE
make provider BASE_URL=https://HOST/PATH   # bin/provider.yaml, with the binaries' sha256s; serve bin/ at BASE_URL
kvo apply -f bin/provider.yaml
kvo apply -f examples/storageclass.yaml
```

The example class sets `allowVolumeExpansion: true` (core's default is `false`): raising a claim's
`spec.size` resizes its Linode volume (whole GiB, never smaller), and the host it's attached to then
grows the file system.

The Provider's `spec.devicePrefixes` says where its volumes' devices are
(`/dev/disk/by-id/scsi-0Linode_Volume_…`): kevasod refuses any other device it answers.
Its `spec.config` (strings) takes:

| Key | Side | |
|---|---|---|
| `tags` | controller | comma-separated tags for everything it creates, besides `kevaso` |
| `labelPrefix` | controller | replaces `kvo-` at the start of its volumes' and NodeBalancers' labels |
| `region` | node | the workers' Linode region, which picks the BGP route servers |
| `dcid` | node | the route servers' BGP data-center ID (instead of `region`) |

An unknown key is refused. The user guide is
[dlebee.github.io/kevaso-docs/providers/linode](https://dlebee.github.io/kevaso-docs/providers/linode/).

## Build

```bash
make build      # bin/kevaso-provider-linode-linux-amd64 and -arm64
```

## Test

```bash
make test
```

The e2e runs on real Linodes (it costs a few cents and deletes everything it made):

```bash
KEVASO_LINODE_TOKEN_FILE=~/linode-token.txt make e2e
```
