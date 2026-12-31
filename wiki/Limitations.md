# Limitations

- **No transaction across regions.** A change that touches two regions
  is two separate writes.
- **No query across regions.** Use `EachRegion` and combine the results.
- **Tenants cannot move.** A tenant is assigned to a region once.
- **Every site stores every region it follows.**
- **A site that is lost cannot be removed by another site.** Only the
  site itself can `Leave`. A lost site stays listed in the directory,
  where others skip it when it does not answer, and keeps counting
  towards the majority the global cluster needs.
- **A voter cannot be turned back into a replica** directly. `Unfollow`
  the region and `Follow` it again.
- **The last site of a region cannot leave it.**
- **Sites do not reconnect after a takeover by themselves** unless
  `Config.AutoRefollow` is set.
- **Takeover is manual**, and can lose writes. See
  [Losing a region](Losing-a-Region.md).
- **Region names** must not be `global`, and a site's name must be unique
  among all sites.
- The limitations of msql itself apply to every database:
  [msql Limitations](https://github.com/tpyle/msql/wiki/Limitations).
