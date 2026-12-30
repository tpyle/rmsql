// Package rmsql runs msql with one cluster per region, for programs whose
// data divides by region or tenant and that want writes to stay inside
// the region that owns the data.
//
// Every region has its own msql cluster. Only that region's sites vote in
// it, so its writes are committed without leaving the region. Sites of
// other regions join it as non-voting replicas: they read the region's
// data locally, and their writes to it travel to the region. One more
// cluster, named by GlobalCluster, has every site as a voter and holds
// what all regions share, including the directory of which region each
// tenant lives in.
//
// A Site is one instance of the program. It opens one msql node per
// cluster and hands out the matching *sql.DB: Home, Region, Global, and
// For a tenant. There is no transaction and no query across regions.
package rmsql
