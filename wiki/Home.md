# rmsql

rmsql runs [msql](https://github.com/tpyle/msql) with one cluster per
region. A tenant's writes are committed inside its home region, and every
region can read everything from its own copy.

Use it when your data divides cleanly by region or tenant. If it does
not, a single msql cluster with replicas is simpler; see msql's
[Geo-Replication](https://github.com/tpyle/msql/wiki/Geo-Replication)
page.

- [Concepts](Concepts.md): sites, regions, the global cluster, what each
  operation costs.
- [Losing a region](Losing-a-Region.md): taking a region over and
  reconnecting the other sites.
- [Limitations](Limitations.md)

## Quick start

```go
site, err := rmsql.Open(rmsql.Config{
	Name:    "east-1",
	Region:  "east",
	Schema:  schema, // the same list at every site
	Secret:  secret,
	DataDir: "/var/lib/app",
	Bind:    func(cluster string) string { return ports[cluster] },
})
```

1. `Open` starts the site as a voter of its own region. The first site of
   a region starts that region's cluster; later ones pass `HomeJoin`.
2. `JoinGlobal` makes it a voter of the global cluster. The very first
   site passes no address; all others pass the global address of a site
   that already joined (`site.Addr(rmsql.GlobalCluster)`).
3. `Follow` makes it a replica of another region, once a site of that
   region has joined the global cluster.

Then assign tenants and use the database of a tenant's region:

```go
err = site.Assign(ctx, "acme", "east")
db, region, err := site.For(ctx, "acme")
```

Every node needs a port of its own, so a site with three regions and the
global cluster listens on four. `Bind` chooses them.

## Shutting down

- `Close` stops a site that will come back, for example for a restart.
- `Leave` removes a site for good. Always use it when an instance goes
  away permanently: shared data can only be written while a majority of
  all sites that have not left is reachable.
- `Unfollow` drops a site's copy of one region.
