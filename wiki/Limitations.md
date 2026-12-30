# Limitations

- **No transaction across regions.** A change that touches two regions
  is two separate writes.
- **No query across regions.** Use `EachRegion` and combine the results.
- **Tenants cannot move.** A tenant is assigned to a region once.
- **Every site stores every region it follows.**
- **One address per region.** The directory records a single site through
  which others find a region's cluster. If that site is down, new sites
  cannot follow the region until it is back, even when the region has
  other sites.
- **Takeover is manual**, and can lose writes. See
  [Losing a region](Losing-a-Region.md).
- **Region names** must not be `global`, and a site's name must be unique
  among all sites.
- The limitations of msql itself apply to every database:
  [msql Limitations](https://github.com/tpyle/msql/wiki/Limitations).
