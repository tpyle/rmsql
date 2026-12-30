// Command regions shows rmsql with three regions in one process: a
// tenant's writes are committed inside its home region, while every
// region reads everything locally. In a real deployment a region has
// several sites and each is its own process.
package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"time"

	"github.com/tpyle/msql"
	"github.com/tpyle/rmsql"
)

var schema = []msql.Migration{{
	Version: 1,
	Name:    "orders",
	// Order IDs carry the region, so they stay unique across regions.
	SQL: `CREATE TABLE orders(id TEXT PRIMARY KEY, tenant TEXT NOT NULL, item TEXT NOT NULL)`,
}}

func config(region string) rmsql.Config {
	return rmsql.Config{
		Name:         region + "-1",
		Region:       region,
		Schema:       schema,
		Secret:       "example-secret",
		MaxStaleness: time.Second,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		Options: []msql.Option{
			// Short timeouts make the demo snappy; between regions use
			// several times the slowest round trip.
			msql.WithHeartbeatTimeout(200 * time.Millisecond),
			msql.WithElectionTimeout(200 * time.Millisecond),
		},
	}
}

// startSites opens one site per region and connects them: all vote in
// the global cluster and each follows the other regions.
func startSites(ctx context.Context, configs ...rmsql.Config) (map[string]*rmsql.Site, error) {
	sites := make(map[string]*rmsql.Site)
	var first *rmsql.Site
	for _, cfg := range configs {
		site, err := rmsql.Open(cfg)
		if err != nil {
			return nil, err
		}
		sites[cfg.Region] = site
		var global []string
		if first != nil {
			global = []string{first.Addr(rmsql.GlobalCluster)}
		} else {
			first = site
		}
		if err := site.JoinGlobal(ctx, global...); err != nil {
			return nil, err
		}
	}
	for _, site := range sites {
		for other := range sites {
			if other != site.HomeRegion() {
				if err := site.Follow(ctx, other); err != nil {
					return nil, err
				}
			}
		}
	}
	return sites, nil
}

// placeOrder stores an order with the tenant's home region, from whichever
// site it is called on.
func placeOrder(ctx context.Context, site *rmsql.Site, id, tenant, item string) (string, error) {
	db, region, err := site.For(ctx, tenant)
	if err != nil {
		return "", err
	}
	_, err = db.ExecContext(ctx, "INSERT INTO orders(id, tenant, item) VALUES(?, ?, ?)", id, tenant, item)
	return region, err
}

// countOrders adds up the orders of all regions as seen from one site.
func countOrders(ctx context.Context, site *rmsql.Site) (map[string]int, error) {
	counts := make(map[string]int)
	err := site.EachRegion(func(region string, db *sql.DB) error {
		var n int
		if err := db.QueryRowContext(ctx, "SELECT count(*) FROM orders").Scan(&n); err != nil {
			return err
		}
		counts[region] = n
		return nil
	})
	return counts, err
}

// waitFor polls until check passes; replicas apply writes a moment after
// they are committed in their home region.
func waitFor(check func() bool) {
	for deadline := time.Now().Add(10 * time.Second); !check() && time.Now().Before(deadline); {
		time.Sleep(20 * time.Millisecond)
	}
}

func main() {
	ctx := context.Background()
	sites, err := startSites(ctx, config("east"), config("west"), config("south"))
	if err != nil {
		log.Fatal(err)
	}
	east, west, south := sites["east"], sites["west"], sites["south"]
	defer func() { _ = west.Close(); _ = south.Close() }()

	// The directory lives in the global cluster and is visible everywhere.
	if err := east.Assign(ctx, "acme", "east"); err != nil {
		log.Fatal(err)
	}
	if err := west.Assign(ctx, "globex", "west"); err != nil {
		log.Fatal(err)
	}
	waitFor(func() bool { _, err := south.HomeOf(ctx, "globex"); return err == nil })

	// A tenant's order is committed by its home region alone.
	region, err := placeOrder(ctx, east, "east-1", "acme", "anvil")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("east placed an order for acme: committed in %s, led by %s\n",
		region, leader(east.Node(region)))

	// Another region can write the same tenant's data; the write travels
	// to the home region.
	region, err = placeOrder(ctx, west, "west-1", "acme", "rocket")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("west placed an order for acme: committed in %s, led by %s\n",
		region, leader(west.Node(region)))
	if _, err := placeOrder(ctx, west, "west-2", "globex", "magnet"); err != nil {
		log.Fatal(err)
	}

	// Every site reads every region from its own copies.
	waitFor(func() bool { c, _ := countOrders(ctx, south); return c["east"] == 2 && c["west"] == 1 })
	counts, err := countOrders(ctx, south)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("south reads all regions locally: east=%d west=%d south=%d\n",
		counts["east"], counts["west"], counts["south"])

	// The east region is lost.
	_ = east.Close()
	eastData, _ := west.Region("east")
	var n int
	waitFor(func() bool {
		return errors.Is(eastData.QueryRowContext(ctx, "SELECT count(*) FROM orders").Scan(&n), msql.ErrStale)
	})
	fmt.Println("after losing east:")
	fmt.Println("  west refuses bounded reads of east's data")
	if err := eastData.QueryRowContext(msql.WithStaleness(ctx, 0), "SELECT count(*) FROM orders").Scan(&n); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("  west still has east's data for readers that accept its age: %d orders\n", n)

	short, cancel := context.WithTimeout(ctx, time.Second)
	_, err = placeOrder(short, west, "west-3", "acme", "glue")
	cancel()
	fmt.Printf("  orders for acme cannot be placed: %t\n", errors.Is(err, msql.ErrNoLeader))

	if _, err := placeOrder(ctx, west, "west-4", "globex", "spring"); err != nil {
		log.Fatal(err)
	}
	fmt.Println("  orders for globex, homed in west, are unaffected")

	// Two of three sites still form a majority of the global cluster.
	if err := south.Assign(ctx, "initech", "south"); err != nil {
		log.Fatal(err)
	}
	fmt.Println("  new tenants can still be assigned")
}

func leader(n *msql.Node) string {
	id, _ := n.Leader()
	return id
}
