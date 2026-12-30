# Limitations

- **No transaction across regions.** A change that touches two regions
  is two separate writes.
- **No query across regions.** Use `EachRegion` and combine the results.
- **Tenants cannot move.** A tenant is assigned to a region once.
- **Every site stores every region it follows.**
- **Sites are never removed from the directory.** A site that is gone
  for good stays listed as a way to reach its region. Others skip it when
  it does not answer, so this only costs a moment when following a
  region.
- **A region that was taken over has one voter**, the site that took it
  over. rmsql has no call yet to make a site of another region a voter.
- **Takeover is manual**, and can lose writes. See
  [Losing a region](Losing-a-Region.md).
- **Region names** must not be `global`, and a site's name must be unique
  among all sites.
- The limitations of msql itself apply to every database:
  [msql Limitations](https://github.com/tpyle/msql/wiki/Limitations).
