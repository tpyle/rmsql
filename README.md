# rmsql

Regional Multi SQL: [msql](https://github.com/tpyle/msql) with one cluster
per region, for programs whose data divides by region or tenant and that
want writes to stay inside the region that owns the data.

```
go get github.com/tpyle/rmsql
```

This module is at an early stage. Its API will change.

## The model

- Every region has its own msql cluster. Only that region's sites vote in
  it, so its writes are committed without leaving the region.
- Sites of other regions join it as non-voting replicas. They read the
  region's data locally, and their writes to it travel to the region.
- One more cluster, `global`, has every site as a voter. It holds what
  all regions share: which region each tenant lives in and where each
  region's cluster can be reached.

A site is one instance of the program. It holds one msql node per cluster
and hands out the matching `*sql.DB`.

```go
site, err := rmsql.Open(rmsql.Config{
	Name:   "east-1",
	Region: "east",
	Schema: schema,
	Secret: secret,
})
err = site.JoinGlobal(ctx)       // the first site starts the global cluster
err = site.Follow(ctx, "west")   // once a site of west has joined

err = site.Assign(ctx, "acme", "east")
db, region, err := site.For(ctx, "acme")
_, err = db.ExecContext(ctx, "INSERT INTO orders(id, tenant, item) VALUES(?, ?, ?)", id, "acme", "anvil")
```

`examples/regions` runs three regions in one process:

```
go run ./examples/regions
```

## What it does not do

- There is no transaction across regions, and no query across them:
  `EachRegion` runs a query per region and the program combines the
  results. Keys must be unique across regions by construction.
- A tenant cannot be moved to another region.
- Every site stores the data of every region it follows.
- Losing a region is handled by hand, with `Takeover` and `Refollow`.
- The directory lists one address per region.

See the [wiki](wiki/Home.md) for details.

## License

MIT
