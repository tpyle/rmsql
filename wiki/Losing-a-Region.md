# Losing a region

When all sites of a region are unreachable:

- Other regions keep working. Their own data is unaffected.
- The lost region's data cannot be written from anywhere.
- Reads of it fail with `msql.ErrStale` once `MaxStaleness` has passed. A
  reader that accepts old data can still get it:
  `msql.WithStaleness(ctx, 0)`.
- Shared data and tenant assignment keep working while a majority of all
  sites is reachable.

If the region comes back, nothing needs to be done.

## Taking a region over

If the region is gone for good, another site can continue it on its copy:

```go
err := site.Takeover(ctx, "east")
```

The site needs to follow the region and keep its data on disk
(`Config.DataDir`). Afterwards it is the region's only voter.

Every other site then drops its copy and fetches the data again:

```go
err := other.Refollow(ctx, "east")
```

Before you take a region over, know this:

- **Writes can be lost.** Anything the lost region committed that had
  not reached the site taking over is gone.
- **rmsql cannot tell lost from cut off.** A region that is merely cut
  off keeps accepting writes from its own sites. After a takeover those
  writes are lost as well. This is why a takeover is never automatic: a
  person has to decide the region is not coming back.
- **Only one site wins.** If several sites try, the directory lets one
  succeed and the others get an error.
- **Erase the old sites.** Sites of the lost region that return with
  their old data cannot reach the continued cluster, but they still
  serve the old data to anything attached to them. Erase their data
  directories before starting them again.

The region now has one voter, in another region. Add voters to it as you
would to any msql cluster.
