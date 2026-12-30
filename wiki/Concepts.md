# Concepts

## Sites, regions and clusters

A **site** is one running instance of your program. A **region** is a
group of sites that are close to each other.

Every region has its own msql cluster:

- The region's own sites are its voters. A write to the region's data
  needs only them, so it does not wait for another region.
- Sites of other regions that `Follow` it are non-voting replicas. They
  hold a copy of the data and never slow the region's writes down.
- `Promote` turns such a replica into a voter. Use it to give a region
  voters again after it was taken over, not to spread a region's voters
  far apart: every write waits for a majority of them.

The **global cluster** has every site as a voter. It holds data shared by
all regions. rmsql keeps its directory there: which region each tenant
lives in (`Assign`, `HomeOf`) and where each region's sites can be
reached. A region is found as long as one of its sites answers.

## Databases

| Call | Database | Writes are committed by |
|---|---|---|
| `Home()` | The site's own region | The region's own sites |
| `Region(name)` | Another region | That region's sites, one trip away |
| `For(ctx, tenant)` | The tenant's home region | That region's sites |
| `Global()` | Shared data | A majority of all sites |

Each is an ordinary `*sql.DB` backed by msql, so everything in msql's
documentation applies to it.

## What things cost

- **Writing your own region's data:** a round trip between the region's
  sites.
- **Writing another region's data:** one trip to that region and back.
  Prefer `Node(region).ExecBatch` over an interactive transaction there;
  a transaction pays the trip for every statement.
- **Reading any region:** local. A copy of another region is a moment
  behind. `Config.MaxStaleness` bounds how long a site may be out of
  contact with a region before reads of its data fail with
  `msql.ErrStale`.
- **Looking up a tenant's region:** local, except for a tenant the site
  has not heard of yet, where it asks the global cluster to be sure.
- **Writing shared data or assigning a tenant:** a majority of all sites,
  across regions. Keep it rare.

## Reading across regions

There is no single database to run one query against. `EachRegion` calls
your function once per region and your program combines the results.

Because the regions are separate databases, nothing stops two of them
from using the same key. Make keys unique by construction, for example
by putting the region name in them.
