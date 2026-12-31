# rmsql

Regional Multi SQL: a layer over `github.com/tpyle/msql` that runs one
msql cluster per region plus one global cluster. Module:
`github.com/tpyle/rmsql`. License: MIT. Pure Go, must build with
`CGO_ENABLED=0`. Early stage: the API is expected to change (v0).

## Layout

| Path | Purpose |
|---|---|
| `doc.go` | Package documentation. |
| `site.go` | Everything: `Config`, `Site`, `Open`, `JoinGlobal`, `Follow`, `Promote`, `Unfollow`, `Takeover`, `Refollow`, `Leave`, the database accessors and the tenant directory (`Assign`, `HomeOf`, `For`). |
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
  `tenant_homes(tenant, region)`,
  `regions(region, epoch, holder, cluster_id)` and
  `region_sites(region, site, addr, cluster_id)`. A region is defined by
  the msql cluster identity in `regions.cluster_id`; only `region_sites`
  rows with that identity are handed out (`Site.lead`). This is what
  keeps a returning site of a given-up cluster from being used as a join
  address: a node without state adopts the identity of whichever cluster
  answers it, so a stale address would make a follower join the old
  cluster. `announce` (in `JoinGlobal`) fails for a site whose home node
  has another identity than the region's.
- `HomeOf` reads the local copy and confirms a miss with a linearizable
  read. A follower learns of a commit only from the leader's next
  message, and during an election that takes long enough for a
  just-assigned tenant to look unassigned.
- `Takeover` has two steps. It claims the region with a compare-and-set
  on `epoch`, setting `holder` and clearing `cluster_id`; then it runs
  `msql.Recover` on the site's replica, opens it and publishes the new
  identity and its address. The claim stops two sites from both
  continuing the same region. While `cluster_id` is empty nobody can
  follow the region; `Takeover` on the holder resumes instead of
  claiming again. A site may only claim when its copy has the region's
  current identity: a copy from before an earlier takeover lacks the
  writes made since (the test caught exactly this).
- Results are checked by reading the row back, not with `RowsAffected`.
- Fencing after a takeover comes from msql's cluster identity
  (msql v0.4.0): `Recover` gives the cluster a new identity, so replicas
  and former voters with the old one cannot connect. That is why other
  sites must `Refollow`, which erases their copy and joins again.
- Takeover is manual on purpose: the directory cannot tell a lost region
  from a partitioned one that still accepts writes.
- `Promote` restarts the site's replica without `msql.WithNonVoter` and
  with `msql.WithJoin`: a node with state announces itself again when it
  starts, and msql's leader changes the role of a known node ID on such
  a join. That happens in the background after `msql.Open` returned, so
  `Promote` polls `Members` until the node votes, then lists the site in
  `region_sites`. No msql change was needed.
- `Leave` and `Unfollow` delete the site's `region_sites` rows before
  the nodes leave, so no site is sent to a node on its way out. `Leave`
  leaves the global cluster last, because it needs it for that delete.
- `Config.AutoRefollow` (opt-in, the user's decision: it deletes data
  unasked) starts a ticker goroutine in `JoinGlobal` (`Site.watch`,
  ended by `halt` in `Close` and `Leave`). `reconnect` compares each
  followed node's cluster identity with the site's local copy of the
  directory, then confirms with a linearizable read before discarding
  anything: the local directory can be behind the region copy the site
  holds, and acting on it alone would discard a good copy over and
  over. `Site.refetch` marks regions whose copy was discarded and not
  fetched again; `Refollow` and the ticker both pick them up.
- Known gaps: a lost site cannot be removed by another site (directory
  row and cluster memberships stay); a voter cannot be demoted in
  place; a site restarted with its data has to call
  `JoinGlobal` and `Follow` again in the same way as at first start.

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
