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
- **Only a current copy can take over.** A site that still holds a copy
  from before an earlier takeover is refused until it has called
  `Refollow`.
- **Erase the old sites.** A site of the lost region that returns with
  its old data is refused by `JoinGlobal`, with an error saying the
  region is held by a different cluster. It cannot reach the continued
  cluster and other sites are never sent to it. Its own database still
  holds the old data, so erase its data directory before starting it
  again.

Until the other sites have called `Refollow` they cannot read new data of
the region or write to it.

### Reconnecting automatically

A site can do this by itself:

```go
rmsql.Config{
	// ...
	AutoRefollow: 5 * time.Second, // how often to check
}
```

When it finds that a region it follows was taken over, it discards its
copy and fetches the data again. If fetching fails it keeps trying.

This is off unless you set it, because the site then deletes data without
being asked. If a takeover turns out to have been a mistake, copies that
were not yet discarded are the only place left to find what the region's
own sites had written. With `AutoRefollow` those copies are gone within
moments.

## If a takeover is interrupted

A takeover has two steps: the site claims the region in the directory,
then continues it. If the program stops in between, no site can follow
the region. Call `Takeover` again on the same site, also after a restart,
and it finishes what it started.

If that site is lost too, another site that still follows the region can
take it over instead.

## Afterwards

The region now has one voter. If that site is lost, the region is lost
with it, so give it more voters soon. On two sites close to the one that
took the region over, after they have followed the region again:

```go
err := other.Refollow(ctx, "east")
err = other.Promote(ctx, "east")
```

With three voters the region survives the loss of one. Its data now
lives where those sites are: writes to it are fast there, and the
region's name no longer says where it runs.
