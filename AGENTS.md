# rmsql

Regional Multi SQL: a layer over `github.com/tpyle/msql` that runs one
msql cluster per region plus one global cluster. Module:
`github.com/tpyle/rmsql`. License: MIT. Pure Go, must build with
`CGO_ENABLED=0`. Early stage: the API is expected to change (v0).

## Layout

| Path | Purpose |
|---|---|
| `doc.go` | Package documentation. |
| `site.go` | Everything: `Config`, `Site`, `Open`, `JoinGlobal`, `Follow`, `Takeover`, `Refollow`, the database accessors and the tenant directory (`Assign`, `HomeOf`, `For`). |
| `site_test.go` | Integration tests with real nodes on loopback, and the helpers `startSites`, `placeOrder`, `countOrders`. |
| `bench_test.go` | Benchmarks. |
| `examples/regions/` | Three regions in one process. |
| `wiki/` | User documentation, published to the GitHub wiki by `.github/workflows/wiki.yaml`. Link between pages as `Page.md` and to anything else with a full URL. |
| `.github/` | Same CI as msql: `workflows/auto.yaml` (job `Test and Lint`), `workflows/wiki.yaml`, `dependabot.yml`, `CODEOWNERS`. |

## Design facts worth knowing

- Only msql's public API is used. When this layer needs something msql
  does not offer, add it to msql as a proper feature and release it; do
  not reach into msql's internals.
- A site holds one `msql.Node` per cluster, keyed by cluster name
  (`Site.nodes`): a voter in its region's cluster and in `global`, a
  non-voter (`msql.WithNonVoter`) in every region it follows. The site's
  name is its node ID in all of them.
- Each cluster's shared secret is `Config.Secret + "/" + cluster`, so a
  node pointed at the wrong cluster's address is refused.
- The global cluster holds the directory (migration `directory`):
  `tenant_homes(tenant, region)` and `region_leads(region, epoch, addr)`.
- `HomeOf` reads the local copy and confirms a miss with a linearizable
  read. A follower learns of a commit only from the leader's next
  message, and during an election that takes long enough for a
  just-assigned tenant to look unassigned.
- `Takeover` claims the region in the directory first, with a
  compare-and-set on `epoch`, then runs `msql.Recover` on the site's
  replica. The claim is what stops two sites from both continuing the
  same region. If `Recover` fails after the claim, the directory points
  at a site that does not lead the region; there is no rollback yet.
- Fencing after a takeover comes from msql's cluster identity
  (msql v0.4.0): `Recover` gives the cluster a new identity, so replicas
  and former voters with the old one cannot connect. That is why other
  sites must `Refollow`, which erases their copy and joins again.
- Takeover is manual on purpose: the directory cannot tell a lost region
  from a partitioned one that still accepts writes.
- Known gap: `region_leads` has one address per region, the site that
  announced it first (or took it over). Several sites per region work
  for voting (`Config.HomeJoin`), but followers find the region only
  through that one address.

## Conventions

- Public API follows semantic versioning (currently v0).
- No emojis; ASCII in logs and code.
- Doc comments describe current behaviour, not history.
- Never run `git commit` / `git merge` / `git rebase`: commits are signed
  with a hardware key by the human. Stage changes and print the command.

## Checks

```
gofmt -l .
go vet ./...
go run honnef.co/go/tools/cmd/staticcheck@latest ./...
go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0 run ./...
go test -race ./...
CGO_ENABLED=0 go build ./...
```

The development machine has no C headers, so `-race` only works in a
container (`golang` image, repository mounted); everything else runs
natively with `CGO_ENABLED=0`. Tests that take a region over need fixed
ports (`freeAddrs`), because a node's address must survive a restart.
To develop against an unreleased msql, use a `go.work` next to both
checkouts; do not commit a `replace`.
