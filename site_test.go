package rmsql

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"runtime"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tpyle/msql"
)

var schema = []msql.Migration{{
	Version: 1,
	Name:    "orders",
	SQL:     `CREATE TABLE orders(id TEXT PRIMARY KEY, tenant TEXT NOT NULL, item TEXT NOT NULL)`,
}}

// startSites opens one site per region and connects them: all vote in
// the global cluster and each follows the other regions.
func startSites(ctx context.Context, configs ...Config) (map[string]*Site, error) {
	sites := make(map[string]*Site)
	var first *Site
	for _, cfg := range configs {
		site, err := Open(cfg)
		if err != nil {
			return nil, err
		}
		sites[cfg.Region] = site
		var global []string
		if first != nil {
			global = []string{first.Addr(GlobalCluster)}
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
func placeOrder(ctx context.Context, site *Site, id, tenant, item string) (string, error) {
	db, region, err := site.For(ctx, tenant)
	if err != nil {
		return "", err
	}
	_, err = db.ExecContext(ctx, "INSERT INTO orders(id, tenant, item) VALUES(?, ?, ?)", id, tenant, item)
	return region, err
}

// countOrders adds up the orders of all regions as seen from one site.
func countOrders(ctx context.Context, site *Site) (map[string]int, error) {
	counts := make(map[string]int)
	err := site.EachRegion(func(region string, db *sql.DB) error {
		n, err := orders(ctx, db)
		counts[region] = n
		return err
	})
	return counts, err
}

func testCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// freeAddrs hands out a fixed loopback address per cluster.
func freeAddrs(t *testing.T) func(cluster string) string {
	var mu sync.Mutex
	addrs := make(map[string]string)
	return func(cluster string) string {
		mu.Lock()
		defer mu.Unlock()
		if addr, ok := addrs[cluster]; ok {
			return addr
		}
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = ln.Close() }()
		addrs[cluster] = ln.Addr().String()
		return addrs[cluster]
	}
}

func testConfig(region string) Config {
	return Config{
		Name:         region + "-1",
		Region:       region,
		Schema:       schema,
		Secret:       "test",
		MaxStaleness: 500 * time.Millisecond,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		Options: []msql.Option{
			msql.WithHeartbeatTimeout(150 * time.Millisecond),
			msql.WithElectionTimeout(150 * time.Millisecond),
		},
	}
}

func eventually(t *testing.T, what string, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !check() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func orders(ctx context.Context, db *sql.DB) (int, error) {
	var n int
	err := db.QueryRowContext(ctx, "SELECT count(*) FROM orders").Scan(&n)
	return n, err
}

func TestOpenValidation(t *testing.T) {
	for name, cfg := range map[string]Config{
		"needs a name":            {Region: "east"},
		"not a valid region name": {Name: "a"},
		`"global" is not a valid`: {Name: "a", Region: GlobalCluster},
	} {
		if _, err := Open(cfg); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("got %v, want an error mentioning %q", err, name)
		}
	}
}

// TestRouting covers the normal life of three regions kept in memory.
func TestRouting(t *testing.T) {
	ctx := testCtx(t)
	before := runtime.NumGoroutine()
	sites, err := startSites(ctx, testConfig("east"), testConfig("west"), testConfig("south"))
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range sites {
		t.Cleanup(func() { _ = s.Close() })
	}
	t.Logf("3 sites, 12 nodes: %d goroutines", runtime.NumGoroutine()-before)
	east, west, south := sites["east"], sites["west"], sites["south"]

	if west.Name() != "west-1" || west.HomeRegion() != "west" {
		t.Fatalf("got %q in %q", west.Name(), west.HomeRegion())
	}
	if got := west.Regions(); len(got) != 3 || got[0] != "west" || got[1] != "east" || got[2] != "south" {
		t.Fatalf("regions: %v", got)
	}
	if err := east.Assign(ctx, "acme", "east"); err != nil {
		t.Fatal(err)
	}
	if err := west.Assign(ctx, "acme", "west"); err == nil {
		t.Fatal("a tenant must not be assigned twice")
	}
	if _, err := east.HomeOf(ctx, "nobody"); !errors.Is(err, ErrNoHome) {
		t.Fatalf("got %v", err)
	}
	if _, _, err := east.For(ctx, "nobody"); !errors.Is(err, ErrNoHome) {
		t.Fatalf("got %v", err)
	}
	eventually(t, "the directory to reach south", func() bool {
		region, err := south.HomeOf(ctx, "acme")
		return err == nil && region == "east"
	})

	// Written from another region, committed by the home region.
	if region, err := placeOrder(ctx, south, "south-1", "acme", "anvil"); err != nil || region != "east" {
		t.Fatalf("got %q, %v", region, err)
	}
	if id, _ := south.Node("east").Leader(); id != "east-1" {
		t.Fatalf("east's cluster is led by %q", id)
	}
	for _, m := range mustMembers(t, east.Node("east")) {
		if m.Voter != (m.ID == "east-1") {
			t.Fatalf("only the region's own site may vote: %+v", m)
		}
	}
	// The writer sees its own write at once, the others a moment later.
	if n, err := orders(ctx, mustRegion(t, south, "east")); err != nil || n != 1 {
		t.Fatalf("got %d, %v", n, err)
	}
	eventually(t, "the order to reach west", func() bool {
		counts, err := countOrders(ctx, west)
		return err == nil && counts["east"] == 1 && counts["west"] == 0 && counts["south"] == 0
	})

	if _, err := east.Region("north"); err == nil {
		t.Fatal("an unknown region must be reported")
	}
	if _, err := east.Region(GlobalCluster); err == nil {
		t.Fatal("the global cluster is not a region")
	}
	if err := east.Follow(ctx, "east"); err == nil {
		t.Fatal("a site cannot follow its own region")
	}
	if err := east.Follow(ctx, "west"); err == nil {
		t.Fatal("a region is followed once")
	}
	if err := east.Follow(ctx, "north"); err == nil || !strings.Contains(err.Error(), "announced") {
		t.Fatalf("got %v", err)
	}
	if err := east.Takeover(ctx, "west"); err == nil || !strings.Contains(err.Error(), "memory") {
		t.Fatalf("got %v", err)
	}
	wantErr := errors.New("stop")
	if err := east.EachRegion(func(string, *sql.DB) error { return wantErr }); !errors.Is(err, wantErr) {
		t.Fatalf("got %v", err)
	}

	if err := east.Close(); err != nil {
		t.Fatal(err)
	}
	if east.Home() != nil || east.Addr("east") != "" {
		t.Fatal("a closed site has no databases")
	}
	if _, err := east.Global(); err == nil {
		t.Fatal("a closed site has no global database")
	}
	if err := east.JoinGlobal(ctx); err == nil || !strings.Contains(err.Error(), "closed") {
		t.Fatalf("got %v", err)
	}
}

func mustRegion(t *testing.T, s *Site, region string) *sql.DB {
	t.Helper()
	db, err := s.Region(region)
	if err != nil {
		t.Fatal(err)
	}
	return db
}

func mustMembers(t *testing.T, n *msql.Node) []msql.Member {
	t.Helper()
	members, err := n.Members()
	if err != nil {
		t.Fatal(err)
	}
	return members
}

// TestTakeover loses a region and continues it on another region's copy.
func TestTakeover(t *testing.T) {
	ctx := testCtx(t)
	var configs []Config
	for _, region := range []string{"east", "west", "south"} {
		cfg := testConfig(region)
		cfg.DataDir = t.TempDir()
		cfg.Bind = freeAddrs(t)
		configs = append(configs, cfg)
	}
	sites, err := startSites(ctx, configs...)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range sites {
		t.Cleanup(func() { _ = s.Close() })
	}
	east, west, south := sites["east"], sites["west"], sites["south"]
	if err := east.Assign(ctx, "acme", "east"); err != nil {
		t.Fatal(err)
	}
	for i, id := range []string{"east-1", "east-2", "east-3"} {
		if _, err := placeOrder(ctx, east, id, "acme", "anvil"); err != nil {
			t.Fatalf("order %d: %v", i, err)
		}
	}
	for _, s := range []*Site{west, south} {
		eventually(t, "the orders to reach "+s.cfg.Name, func() bool {
			n, err := orders(ctx, mustRegion(t, s, "east"))
			return err == nil && n == 3
		})
	}

	if err := east.Close(); err != nil {
		t.Fatal(err)
	}
	short, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	_, err = placeOrder(short, west, "west-1", "acme", "glue")
	cancel()
	// Which of the two it is depends on whether west has noticed the loss
	// by the time the deadline passes.
	if !errors.Is(err, msql.ErrNoLeader) && !errors.Is(err, msql.ErrTimeout) {
		t.Fatalf("got %v", err)
	}
	eventually(t, "west to refuse bounded reads of east", func() bool {
		_, err := orders(ctx, mustRegion(t, west, "east"))
		return errors.Is(err, msql.ErrStale)
	})

	// West continues the east region, as a cluster with a new identity.
	identity := west.Node("east").ClusterID()
	if err := west.Takeover(ctx, "east"); err != nil {
		t.Fatal(err)
	}
	if got := west.Node("east").ClusterID(); got == "" || got == identity {
		t.Fatalf("the continued cluster has identity %q, before the takeover %q", got, identity)
	}
	if err := south.Takeover(ctx, "south"); err == nil {
		t.Fatal("a site cannot take over its own region")
	}
	if err := south.Takeover(ctx, "east"); err == nil || !strings.Contains(err.Error(), "holds a copy from before") {
		t.Fatalf("a region taken over a moment ago must not be taken over from an old copy: got %v", err)
	}
	if id, _ := west.Node("east").Leader(); id != "west-1" {
		eventually(t, "west to lead east's cluster", func() bool {
			id, _ := west.Node("east").Leader()
			return id == "west-1"
		})
	}
	if n, err := orders(ctx, mustRegion(t, west, "east")); err != nil || n != 3 {
		t.Fatalf("after the takeover west has %d orders of east, %v", n, err)
	}
	if region, err := placeOrder(ctx, west, "west-1", "acme", "glue"); err != nil || region != "east" {
		t.Fatalf("got %q, %v", region, err)
	}

	// South still follows the cluster that was given up; it cannot reach
	// the new one until it follows again.
	short, cancel = context.WithTimeout(ctx, 500*time.Millisecond)
	_, err = placeOrder(short, south, "south-1", "acme", "rope")
	cancel()
	if err == nil {
		t.Fatal("south must not reach the region before following it again")
	}
	if err := south.Refollow(ctx, "east"); err != nil {
		t.Fatal(err)
	}
	if n, err := orders(ctx, mustRegion(t, south, "east")); err != nil || n != 4 {
		t.Fatalf("after following again south has %d orders of east, %v", n, err)
	}
	if _, err := placeOrder(ctx, south, "south-1", "acme", "rope"); err != nil {
		t.Fatal(err)
	}
	members := mustMembers(t, west.Node("east"))
	if len(members) != 2 {
		t.Fatalf("members of east's cluster: %+v", members)
	}
	for _, m := range members {
		if m.Voter != (m.ID == "west-1") {
			t.Fatalf("unexpected member %+v", m)
		}
	}
	// The directory names the site that leads the region now.
	st, err := south.lead(ctx, "east")
	if err != nil || st.epoch != 1 || st.holder != "west-1" || len(st.addrs) != 1 || st.addrs[0] != west.Addr("east") ||
		st.clusterID != west.Node("east").ClusterID() {
		t.Fatalf("lead: %+v, %v", st, err)
	}

	// The lost site returns with its old data. It is told that the
	// region moved on, and does not become a way to reach the region.
	returned, err := Open(configs[0])
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = returned.Close() })
	err = returned.JoinGlobal(ctx)
	if err == nil || !strings.Contains(err.Error(), "different cluster") {
		t.Fatalf("got %v", err)
	}
	st, err = south.lead(ctx, "east")
	if err != nil || len(st.addrs) != 1 || st.addrs[0] != west.Addr("east") {
		t.Fatalf("lead after the old site returned: %+v, %v", st, err)
	}
	if _, err := placeOrder(ctx, south, "south-2", "acme", "tape"); err != nil {
		t.Fatal(err)
	}
	if n, err := orders(ctx, returned.Home()); err != nil || n != 3 {
		t.Fatalf("the returned site has %d orders, %v; it must not receive new ones", n, err)
	}
}

// TestTakeoverResumes finishes a takeover that was claimed in the
// directory and then interrupted, and checks that another site's claim in
// between is noticed.
func TestTakeoverResumes(t *testing.T) {
	ctx := testCtx(t)
	var configs []Config
	for _, region := range []string{"east", "west", "south"} {
		cfg := testConfig(region)
		cfg.DataDir = t.TempDir()
		cfg.Bind = freeAddrs(t)
		configs = append(configs, cfg)
	}
	sites, err := startSites(ctx, configs...)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range sites {
		t.Cleanup(func() { _ = s.Close() })
	}
	east, west, south := sites["east"], sites["west"], sites["south"]
	if err := east.Assign(ctx, "acme", "east"); err != nil {
		t.Fatal(err)
	}
	if _, err := placeOrder(ctx, east, "east-1", "acme", "anvil"); err != nil {
		t.Fatal(err)
	}
	for _, s := range []*Site{west, south} {
		eventually(t, "the order to reach "+s.Name(), func() bool {
			n, err := orders(ctx, mustRegion(t, s, "east"))
			return err == nil && n == 1
		})
	}
	if err := east.Close(); err != nil {
		t.Fatal(err)
	}
	global, _ := west.Global()
	claim := func(site string) {
		t.Helper()
		if _, err := global.ExecContext(ctx, "UPDATE regions SET epoch = epoch + 1, holder = ?, cluster_id = '' WHERE region = 'east'", site); err != nil {
			t.Fatal(err)
		}
	}

	// West claimed the region and stopped before continuing it.
	claim("west-1")
	if err := south.Refollow(ctx, "east"); err == nil || !strings.Contains(err.Error(), "being taken over by site west-1") {
		t.Fatalf("got %v", err)
	}
	// South gave up its copy above, so it cannot take over either.
	if err := south.Takeover(ctx, "east"); err == nil || !strings.Contains(err.Error(), "does not follow") {
		t.Fatalf("got %v", err)
	}
	if err := west.Takeover(ctx, "east"); err != nil {
		t.Fatal(err)
	}
	st, err := west.lead(ctx, "east")
	if err != nil || st.epoch != 1 || st.holder != "west-1" || st.clusterID != west.Node("east").ClusterID() {
		t.Fatalf("lead: %+v, %v", st, err)
	}
	if n, err := orders(ctx, mustRegion(t, west, "east")); err != nil || n != 1 {
		t.Fatalf("got %d, %v", n, err)
	}
	if err := south.Follow(ctx, "east"); err != nil {
		t.Fatal(err)
	}
	if _, err := placeOrder(ctx, south, "south-1", "acme", "rope"); err != nil {
		t.Fatal(err)
	}

	// West takes over once more, as it would after a restart during
	// which it does not hold the region's node; this time another site
	// claims the region before west has published.
	claim("west-1")
	if err := west.drop("east"); err != nil {
		t.Fatal(err)
	}
	claim("south-1")
	if err := west.Takeover(ctx, "east"); err == nil || !strings.Contains(err.Error(), "does not follow") {
		t.Fatalf("got %v", err)
	}
}

// TestSeveralSitesPerRegion checks that a region with several sites is
// found through any of them.
func TestSeveralSitesPerRegion(t *testing.T) {
	ctx := testCtx(t)
	var east []*Site
	for _, name := range []string{"east-1", "east-2", "east-3"} {
		cfg := testConfig("east")
		cfg.Name = name
		var global []string
		if len(east) > 0 {
			cfg.HomeJoin = []string{east[0].Addr("east")}
			global = []string{east[0].Addr(GlobalCluster)}
		}
		site, err := Open(cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = site.Close() })
		if err := site.JoinGlobal(ctx, global...); err != nil {
			t.Fatal(err)
		}
		east = append(east, site)
	}
	st, err := east[2].lead(ctx, "east")
	if err != nil || len(st.addrs) != 3 || st.epoch != 0 || st.clusterID != east[0].Node("east").ClusterID() {
		t.Fatalf("lead: %+v, %v", st, err)
	}
	if err := east[1].Assign(ctx, "acme", "east"); err != nil {
		t.Fatal(err)
	}
	if _, err := placeOrder(ctx, east[1], "east-1", "acme", "anvil"); err != nil {
		t.Fatal(err)
	}

	// The site that started the region is gone. The other two still
	// commit writes, and a new region finds them.
	if err := east[0].Close(); err != nil {
		t.Fatal(err)
	}
	west, err := Open(testConfig("west"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = west.Close() })
	if err := west.JoinGlobal(ctx, east[1].Addr(GlobalCluster)); err != nil {
		t.Fatal(err)
	}
	if err := west.Follow(ctx, "east"); err != nil {
		t.Fatal(err)
	}
	if region, err := placeOrder(ctx, west, "west-1", "acme", "glue"); err != nil || region != "east" {
		t.Fatalf("got %q, %v", region, err)
	}
	if n, err := orders(ctx, east[2].Home()); err != nil || n != 2 {
		eventually(t, "the order to reach east-3", func() bool {
			n, err := orders(ctx, east[2].Home())
			return err == nil && n == 2
		})
	}
	var voters int
	for _, m := range mustMembers(t, east[1].Node("east")) {
		if m.Voter {
			voters++
		}
	}
	if voters != 3 {
		t.Fatalf("east's cluster has %d voters", voters)
	}

	// A site that starts a second cluster under a taken region name is
	// told so.
	stray := testConfig("east")
	stray.Name = "east-9"
	other, err := Open(stray)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = other.Close() })
	if err := other.JoinGlobal(ctx, east[1].Addr(GlobalCluster)); err == nil || !strings.Contains(err.Error(), "different cluster") {
		t.Fatalf("got %v", err)
	}
	if st, err := west.lead(ctx, "east"); err != nil || len(st.addrs) != 3 {
		t.Fatalf("lead: %+v, %v", st, err)
	}
}

// TestPromote gives a region that was taken over three voters again and
// then loses the site that took it over.
func TestPromote(t *testing.T) {
	for _, disk := range []bool{true, false} {
		name := "memory"
		if disk {
			name = "disk"
		}
		t.Run(name, func(t *testing.T) { promote(t, disk) })
	}
}

func promote(t *testing.T, disk bool) {
	ctx := testCtx(t)
	var sites []*Site
	for i, name := range []string{"east-1", "west-1", "west-2", "west-3"} {
		cfg := testConfig(strings.SplitN(name, "-", 2)[0])
		cfg.Name = name
		if disk {
			cfg.DataDir = t.TempDir()
			cfg.Bind = freeAddrs(t)
		}
		var global []string
		if i > 0 {
			global = []string{sites[0].Addr(GlobalCluster)}
		}
		if i > 1 {
			cfg.HomeJoin = []string{sites[1].Addr("west")}
		}
		site, err := Open(cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = site.Close() })
		if err := site.JoinGlobal(ctx, global...); err != nil {
			t.Fatal(err)
		}
		sites = append(sites, site)
	}
	east, west := sites[0], sites[1:]
	if err := east.Follow(ctx, "west"); err != nil {
		t.Fatal(err)
	}
	for _, s := range west {
		if err := s.Follow(ctx, "east"); err != nil {
			t.Fatal(err)
		}
	}
	if err := east.Assign(ctx, "acme", "east"); err != nil {
		t.Fatal(err)
	}
	if _, err := placeOrder(ctx, east, "east-1", "acme", "anvil"); err != nil {
		t.Fatal(err)
	}
	eastVoters := func(via *Site) (voters []string) {
		for _, m := range mustMembers(t, via.Node("east")) {
			if m.Voter {
				voters = append(voters, m.ID)
			}
		}
		sort.Strings(voters)
		return voters
	}

	if err := west[0].Promote(ctx, "west"); err == nil {
		t.Fatal("a site votes in its own region already")
	}
	if err := east.Promote(ctx, "north"); err == nil {
		t.Fatal("an unknown region must be reported")
	}

	if !disk {
		// Without a takeover: a site of another region becomes a voter.
		if err := west[0].Promote(ctx, "east"); err != nil {
			t.Fatal(err)
		}
		if got := eastVoters(east); len(got) != 2 || got[1] != "west-1" {
			t.Fatalf("voters of east: %v", got)
		}
		if st, err := east.lead(ctx, "east"); err != nil || len(st.addrs) != 2 {
			t.Fatalf("lead: %+v, %v", st, err)
		}
		if _, err := placeOrder(ctx, west[0], "west-1", "acme", "glue"); err != nil {
			t.Fatal(err)
		}
		if n, err := orders(ctx, mustRegion(t, west[0], "east")); err != nil || n != 2 {
			t.Fatalf("got %d, %v", n, err)
		}
		return
	}

	for _, s := range west {
		eventually(t, "the order to reach "+s.Name(), func() bool {
			n, err := orders(ctx, mustRegion(t, s, "east"))
			return err == nil && n == 1
		})
	}
	if err := east.Close(); err != nil {
		t.Fatal(err)
	}
	if err := west[0].Takeover(ctx, "east"); err != nil {
		t.Fatal(err)
	}
	// A copy from before the takeover cannot be promoted.
	if err := west[1].Promote(ctx, "east"); err == nil || !strings.Contains(err.Error(), "follow the region again") {
		t.Fatalf("got %v", err)
	}
	for _, s := range west[1:] {
		if err := s.Refollow(ctx, "east"); err != nil {
			t.Fatal(err)
		}
		if err := s.Promote(ctx, "east"); err != nil {
			t.Fatal(err)
		}
	}
	if got := eastVoters(west[0]); strings.Join(got, " ") != "west-1 west-2 west-3" {
		t.Fatalf("voters of east: %v", got)
	}
	if st, err := west[2].lead(ctx, "east"); err != nil || len(st.addrs) != 3 {
		t.Fatalf("lead: %+v, %v", st, err)
	}

	// The site that took the region over is lost. The region carries on.
	if err := west[0].Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := placeOrder(ctx, west[1], "west-2", "acme", "glue"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the order to reach west-3", func() bool {
		n, err := orders(ctx, mustRegion(t, west[2], "east"))
		return err == nil && n == 2
	})
}

// TestLeave removes a site for good and stops following a region.
func TestLeave(t *testing.T) {
	ctx := testCtx(t)
	var sites []*Site
	for i, name := range []string{"east-1", "east-2", "east-3", "west-1"} {
		cfg := testConfig(strings.SplitN(name, "-", 2)[0])
		cfg.Name = name
		cfg.DataDir = t.TempDir()
		cfg.Bind = freeAddrs(t)
		var global []string
		if i > 0 {
			global = []string{sites[0].Addr(GlobalCluster)}
		}
		if i > 0 && cfg.Region == "east" {
			cfg.HomeJoin = []string{sites[0].Addr("east")}
		}
		site, err := Open(cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = site.Close() })
		if err := site.JoinGlobal(ctx, global...); err != nil {
			t.Fatal(err)
		}
		sites = append(sites, site)
	}
	east, west := sites[:3], sites[3]
	if err := west.Follow(ctx, "east"); err != nil {
		t.Fatal(err)
	}
	if err := east[0].Follow(ctx, "west"); err != nil {
		t.Fatal(err)
	}
	if err := west.Promote(ctx, "east"); err != nil {
		t.Fatal(err)
	}
	if err := east[1].Assign(ctx, "acme", "east"); err != nil {
		t.Fatal(err)
	}
	ids := func(n *msql.Node) string {
		var out []string
		for _, m := range mustMembers(t, n) {
			out = append(out, m.ID)
		}
		sort.Strings(out)
		return strings.Join(out, " ")
	}

	// West stops following east, where it had a vote.
	if err := west.Unfollow(ctx, "west"); err == nil {
		t.Fatal("a site cannot unfollow its own region")
	}
	if err := west.Unfollow(ctx, "east"); err != nil {
		t.Fatal(err)
	}
	if err := west.Unfollow(ctx, "east"); err == nil {
		t.Fatal("a region is unfollowed once")
	}
	if _, err := west.Region("east"); err == nil {
		t.Fatal("west still has a database of east")
	}
	if got := ids(east[1].Node("east")); got != "east-1 east-2 east-3" {
		t.Fatalf("members of east: %s", got)
	}
	if st, err := east[1].lead(ctx, "east"); err != nil || len(st.addrs) != 3 {
		t.Fatalf("lead: %+v, %v", st, err)
	}
	if _, err := os.Stat(west.dataDir("east")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("west kept its copy of east: %v", err)
	}
	if err := west.Follow(ctx, "east"); err != nil {
		t.Fatalf("following again: %v", err)
	}

	// The site that started everything leaves for good.
	if err := east[0].Leave(ctx); err != nil {
		t.Fatal(err)
	}
	if err := east[0].Leave(ctx); err == nil || !strings.Contains(err.Error(), "closed") {
		t.Fatalf("got %v", err)
	}
	if got := ids(east[1].Node(GlobalCluster)); got != "east-2 east-3 west-1" {
		t.Fatalf("members of the global cluster: %s", got)
	}
	if got := ids(east[1].Node("east")); got != "east-2 east-3 west-1" {
		t.Fatalf("members of east: %s", got)
	}
	if got := ids(west.Node("west")); got != "west-1" {
		t.Fatalf("members of west: %s", got)
	}
	st, err := west.lead(ctx, "east")
	if err != nil || len(st.addrs) != 2 {
		t.Fatalf("lead: %+v, %v", st, err)
	}
	if _, err := placeOrder(ctx, west, "west-1", "acme", "anvil"); err != nil {
		t.Fatal(err)
	}

	// With one more site gone for good the global cluster still has a
	// majority, which it would not have had with four listed members.
	if err := east[2].Leave(ctx); err != nil {
		t.Fatal(err)
	}
	if err := west.Assign(ctx, "globex", "west"); err != nil {
		t.Fatal(err)
	}
}

// TestAutoRefollow checks that sites which ask for it reconnect to a
// region after a takeover without being told, and fetch a copy again
// that was discarded and could not be fetched at the time.
func TestAutoRefollow(t *testing.T) {
	ctx := testCtx(t)
	var configs []Config
	for _, region := range []string{"east", "west", "south", "north"} {
		cfg := testConfig(region)
		cfg.DataDir = t.TempDir()
		cfg.Bind = freeAddrs(t)
		if region != "north" {
			cfg.AutoRefollow = 50 * time.Millisecond
		}
		configs = append(configs, cfg)
	}
	sites, err := startSites(ctx, configs...)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range sites {
		t.Cleanup(func() { _ = s.Close() })
	}
	east, west, south, north := sites["east"], sites["west"], sites["south"], sites["north"]
	if err := east.Assign(ctx, "acme", "east"); err != nil {
		t.Fatal(err)
	}
	if _, err := placeOrder(ctx, east, "east-1", "acme", "anvil"); err != nil {
		t.Fatal(err)
	}
	for _, s := range []*Site{west, south, north} {
		eventually(t, "the order to reach "+s.Name(), func() bool {
			n, err := orders(ctx, mustRegion(t, s, "east"))
			return err == nil && n == 1
		})
	}
	// Nothing is discarded while nothing was taken over.
	before := south.Node("east")
	time.Sleep(200 * time.Millisecond)
	if before == nil || before != south.Node("east") {
		t.Fatal("south reconnected without a reason")
	}

	if err := east.Close(); err != nil {
		t.Fatal(err)
	}
	if err := west.Takeover(ctx, "east"); err != nil {
		t.Fatal(err)
	}
	want := west.Node("east").ClusterID()
	eventually(t, "south to follow east again", func() bool {
		n := south.Node("east")
		return n != nil && n.ClusterID() == want
	})
	if _, err := placeOrder(ctx, south, "south-1", "acme", "rope"); err != nil {
		t.Fatal(err)
	}
	if n, err := orders(ctx, mustRegion(t, south, "east")); err != nil || n != 2 {
		t.Fatalf("got %d, %v", n, err)
	}
	// The site that took over keeps its copy, and a site that did not ask
	// to reconnect keeps its old one.
	if west.Node("east").ClusterID() != want {
		t.Fatal("west discarded the region it took over")
	}
	if id := north.Node("east").ClusterID(); id == want || id == "" {
		t.Fatalf("north reconnected without being asked to: %q", id)
	}

	// A copy that was discarded and not fetched again is fetched later.
	if err := south.drop("east"); err != nil {
		t.Fatal(err)
	}
	south.mu.Lock()
	south.refetch["east"] = true
	south.mu.Unlock()
	eventually(t, "south to fetch east again", func() bool {
		n := south.Node("east")
		return n != nil && n.ClusterID() == want
	})
	south.mu.RLock()
	pending := len(south.refetch)
	south.mu.RUnlock()
	if pending != 0 {
		t.Fatal("the region is still marked as not fetched")
	}

	// By hand: a discarded copy can be given up or fetched.
	if err := north.drop("east"); err != nil {
		t.Fatal(err)
	}
	north.mu.Lock()
	north.refetch["east"] = true
	north.mu.Unlock()
	if err := north.Refollow(ctx, "east"); err != nil {
		t.Fatal(err)
	}
	if north.Node("east").ClusterID() != want {
		t.Fatal("north did not reach the continued region")
	}
	north.mu.Lock()
	north.refetch["west"] = true
	north.mu.Unlock()
	if err := north.Unfollow(ctx, "west"); err != nil {
		t.Fatal(err)
	}
	if err := north.Refollow(ctx, "nowhere"); err == nil {
		t.Fatal("an unknown region must be reported")
	}
	if err := north.Refollow(ctx, "north"); err == nil {
		t.Fatal("a site cannot follow its own region again")
	}

	// Closing ends the check.
	if err := south.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-south.done:
	default:
		t.Fatal("the background check outlived the site")
	}
}
