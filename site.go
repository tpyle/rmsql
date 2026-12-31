package rmsql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/tpyle/msql"
)

// GlobalCluster is the name of the cluster that every site votes in. It
// holds the data that is shared by all regions, including the directory
// of which region each tenant lives in.
const GlobalCluster = "global"

// directory is the schema of the global cluster's own tables.
//
// tenant_homes records which region each tenant lives in.
//
// regions has one row per region. cluster_id is the identity of the msql
// cluster that holds the region's data now. epoch counts how often the
// region was taken over after a loss and holder names the site that did
// so last; a takeover is claimed by raising the epoch, which is what lets
// only one of several sites take a region over. While a takeover is under
// way cluster_id is empty.
//
// region_sites lists the addresses at which sites that vote in a region's
// cluster can be reached, with the identity of the cluster each belongs
// to. Only rows that carry the region's current identity count, so a site
// of a cluster that was given up is never handed out.
var directory = msql.Migration{
	Version: 1,
	Name:    "directory",
	SQL: `CREATE TABLE tenant_homes(tenant TEXT PRIMARY KEY, region TEXT NOT NULL);
		CREATE TABLE regions(region TEXT PRIMARY KEY, epoch INTEGER NOT NULL, holder TEXT NOT NULL, cluster_id TEXT NOT NULL);
		CREATE TABLE region_sites(region TEXT NOT NULL, site TEXT NOT NULL, addr TEXT NOT NULL, cluster_id TEXT NOT NULL,
			PRIMARY KEY(region, site))`,
}

// ErrNoHome means a tenant has not been assigned to a region.
var ErrNoHome = errors.New("rmsql: tenant has no home region")

// Name returns the site's name.
func (s *Site) Name() string { return s.cfg.Name }

// HomeRegion returns the name of the region the site runs in.
func (s *Site) HomeRegion() string { return s.cfg.Region }

// Config describes one site: one instance of the program in one region.
type Config struct {
	// Name identifies the site. It is the node ID of the site in every
	// cluster it takes part in, so it must be unique among all sites.
	Name string
	// Region is the region the site runs in. The site votes in that
	// region's cluster and only follows the others.
	Region string
	// HomeJoin lists addresses of sites already in the home region's
	// cluster. When empty the site starts that cluster.
	HomeJoin []string
	// Schema is applied to every regional cluster. All sites pass the
	// same list.
	Schema []msql.Migration
	// Secret authenticates sites to each other. Each cluster derives its
	// own secret from it, so that a node given the address of the wrong
	// cluster is refused instead of joining it.
	Secret string
	// MaxStaleness bounds reads of other regions' data; see
	// msql.WithMaxStaleness. Zero means no bound.
	MaxStaleness time.Duration
	// DataDir is where the site keeps its data, one directory per cluster
	// below it. When empty everything is kept in memory and a region
	// cannot be taken over by this site.
	DataDir string
	// Bind returns the address the node of the given cluster listens on.
	// Every node needs a port of its own. Nil lets the system pick ports,
	// which is only suitable for sites that keep their data in memory.
	Bind func(cluster string) string
	// Options are added to every node the site opens, for example
	// timeouts.
	Options []msql.Option
	// AutoRefollow makes the site reconnect by itself to a region that
	// another site took over: it discards its copy of the region's data
	// and fetches it again, as Refollow does. The value is how often the
	// site checks; a few seconds is plenty. Zero leaves this to the
	// program, which calls Refollow.
	//
	// Until a site has reconnected it cannot write to the region and
	// reads data from before the takeover. Turning this on means the site
	// deletes data without being asked: after a takeover that should not
	// have happened, copies that were not yet discarded are the only
	// place where writes made by the region's former sites can still be
	// found.
	AutoRefollow time.Duration
	// Logger receives the logs of all nodes. Nil means slog.Default.
	Logger *slog.Logger
}

// Site is one instance of the program. It holds one msql node per
// cluster: a voting node in the cluster of its own region and in the
// global cluster, and a non-voting replica of every other region it
// follows. Writes to data of the site's own region are committed inside
// the region; everything else is readable locally and written through the
// region that owns it.
type Site struct {
	cfg Config

	mu    sync.RWMutex
	nodes map[string]*msql.Node
	// refetch holds the regions whose copy was discarded and has not
	// been fetched again yet.
	refetch map[string]bool

	// stop ends the background check started by JoinGlobal, and done
	// reports that it has ended.
	stop context.CancelFunc
	done chan struct{}
}

// Open starts a site and makes it a voting member of its region's
// cluster. The site does not see other regions or shared data until
// JoinGlobal and then Follow have been called.
func Open(cfg Config) (*Site, error) {
	switch {
	case cfg.Name == "":
		return nil, errors.New("rmsql: a site needs a name")
	case cfg.Region == "" || cfg.Region == GlobalCluster:
		return nil, fmt.Errorf("rmsql: %q is not a valid region name", cfg.Region)
	}
	s := &Site{cfg: cfg, nodes: make(map[string]*msql.Node), refetch: make(map[string]bool)}
	role := msql.WithBootstrap()
	if len(cfg.HomeJoin) > 0 {
		role = msql.WithJoin(cfg.HomeJoin...)
	}
	if err := s.open(cfg.Region, role, msql.WithMigrations(cfg.Schema...)); err != nil {
		return nil, err
	}
	return s, nil
}

// nodeOptions returns the options of the site's node for one cluster.
func (s *Site) nodeOptions(cluster string) []msql.Option {
	opts := []msql.Option{
		msql.WithNodeID(s.cfg.Name),
		msql.WithSharedSecret(s.cfg.Secret + "/" + cluster),
	}
	if s.cfg.Logger != nil {
		opts = append(opts, msql.WithLogger(s.cfg.Logger.With("cluster", cluster)))
	}
	if s.cfg.DataDir == "" {
		opts = append(opts, msql.WithInMemory())
	} else {
		opts = append(opts, msql.WithDataDir(s.dataDir(cluster)))
	}
	bind := "127.0.0.1:0"
	if s.cfg.Bind != nil {
		bind = s.cfg.Bind(cluster)
	}
	return append(append(opts, msql.WithBindAddr(bind)), s.cfg.Options...)
}

func (s *Site) dataDir(cluster string) string { return filepath.Join(s.cfg.DataDir, cluster) }

// open starts the site's node for one cluster.
func (s *Site) open(cluster string, extra ...msql.Option) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.nodes == nil {
		return errors.New("rmsql: site is closed")
	}
	if _, ok := s.nodes[cluster]; ok {
		return fmt.Errorf("rmsql: site %s already takes part in cluster %q", s.cfg.Name, cluster)
	}
	node, err := msql.Open(append(s.nodeOptions(cluster), extra...)...)
	if err != nil {
		return fmt.Errorf("rmsql: site %s, cluster %q: %w", s.cfg.Name, cluster, err)
	}
	s.nodes[cluster] = node
	return nil
}

// drop closes the site's node for one cluster and forgets it.
func (s *Site) drop(cluster string) error {
	s.mu.Lock()
	node := s.nodes[cluster]
	delete(s.nodes, cluster)
	s.mu.Unlock()
	if node == nil {
		return fmt.Errorf("rmsql: site %s takes no part in cluster %q", s.cfg.Name, cluster)
	}
	return node.Close()
}

// JoinGlobal makes the site a voting member of the global cluster,
// reachable through addrs. The first site passes no address and starts
// the cluster. The global cluster only accepts writes while a majority of
// all sites is reachable, and every write to it crosses regions.
//
// Joining also announces the site in the directory, which is how sites of
// other regions find its region. It fails when the directory says the
// region's data is held by a different cluster than the one this site is
// a member of: the region was taken over while the site was away, or
// unrelated sites use the same region name.
func (s *Site) JoinGlobal(ctx context.Context, addrs ...string) error {
	role := msql.WithBootstrap()
	if len(addrs) > 0 {
		role = msql.WithJoin(addrs...)
	}
	if err := s.open(GlobalCluster, role, msql.WithMigrations(directory)); err != nil {
		return err
	}
	if err := s.announce(ctx); err != nil {
		return err
	}
	if s.cfg.AutoRefollow > 0 {
		s.watch()
	}
	return nil
}

// watch starts the background check for regions that were taken over.
func (s *Site) watch() {
	ctx, cancel := context.WithCancel(context.Background())
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.nodes == nil {
		cancel()
		return
	}
	s.stop, s.done = cancel, make(chan struct{})
	go func() {
		defer close(s.done)
		ticker := time.NewTicker(s.cfg.AutoRefollow)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				s.reconnect(ctx)
			}
		}
	}()
}

// halt ends the background check and waits for it.
func (s *Site) halt() {
	s.mu.RLock()
	stop, done := s.stop, s.done
	s.mu.RUnlock()
	if stop != nil {
		stop()
		<-done
	}
}

func (s *Site) logger() *slog.Logger {
	if s.cfg.Logger != nil {
		return s.cfg.Logger
	}
	return slog.Default()
}

// reconnect follows again every region whose copy at this site belongs to
// a cluster the region has left behind, and every region whose copy was
// discarded and not fetched again.
func (s *Site) reconnect(ctx context.Context) {
	global, err := s.Global()
	if err != nil {
		return
	}
	s.mu.RLock()
	var regions []string
	for region := range s.refetch {
		regions = append(regions, region)
	}
	followed := make(map[string]*msql.Node)
	for region, node := range s.nodes {
		if region != GlobalCluster && region != s.cfg.Region {
			followed[region] = node
		}
	}
	s.mu.RUnlock()
	for region, node := range followed {
		// The site's own copy of the directory answers first; it costs
		// nothing and is right except for a moment after a takeover.
		var id string
		err := global.QueryRowContext(ctx, "SELECT cluster_id FROM regions WHERE region = ?", region).Scan(&id)
		if err == nil && id != "" && id != node.ClusterID() {
			regions = append(regions, region)
		}
	}
	for _, region := range regions {
		// The directory's leader has the last word: this site's copy of
		// the directory may be behind the copy of the region it holds.
		st, err := s.lead(ctx, region)
		if err != nil || len(st.addrs) == 0 {
			continue
		}
		if node := s.node(region); node != nil {
			if node.ClusterID() == st.clusterID {
				continue
			}
			s.logger().Info("region was taken over; discarding this site's copy and following it again",
				"region", region, "taken_over_by", st.holder)
		}
		if err := s.Refollow(ctx, region); err != nil && ctx.Err() == nil {
			s.logger().Warn("could not follow region again; will retry", "region", region, "error", err)
		}
	}
}

const upsertSite = `INSERT INTO region_sites(region, site, addr, cluster_id) VALUES(?, ?, ?, ?)
	ON CONFLICT(region, site) DO UPDATE SET addr = excluded.addr, cluster_id = excluded.cluster_id`

// announce records the site as a voter of its own region's cluster. The
// first site of a region also records the cluster as the region's.
func (s *Site) announce(ctx context.Context) error {
	region := s.cfg.Region
	home, global := s.node(region), s.node(GlobalCluster)
	if home == nil || global == nil {
		return errors.New("rmsql: site is closed")
	}
	id := home.ClusterID()
	_, err := global.ExecBatch(ctx,
		msql.Statement{SQL: "INSERT OR IGNORE INTO regions(region, epoch, holder, cluster_id) VALUES(?, 0, '', ?)", Args: []any{region, id}},
		msql.Statement{SQL: upsertSite, Args: []any{region, s.cfg.Name, home.Addr(), id}},
	)
	if err != nil {
		return fmt.Errorf("rmsql: announce site %s: %w", s.cfg.Name, err)
	}
	st, err := s.lead(ctx, region)
	if err != nil {
		return err
	}
	if st.clusterID != id {
		return fmt.Errorf("rmsql: region %q is held by a different cluster than the one site %s belongs to; if the region was taken over, erase this site's data", region, s.cfg.Name)
	}
	return nil
}

// regionState is a region's entry in the directory.
type regionState struct {
	epoch     int
	holder    string
	clusterID string
	// addrs are the addresses of the sites that vote in the region's
	// current cluster.
	addrs []string
}

// lead returns a region's entry in the directory. It asks for an answer
// that reflects every completed takeover, since acting on an outdated one
// would connect to a cluster that was given up.
func (s *Site) lead(ctx context.Context, region string) (regionState, error) {
	var st regionState
	global, err := s.Global()
	if err != nil {
		return st, err
	}
	ctx = msql.WithConsistency(ctx, msql.ReadLinearizable)
	err = global.QueryRowContext(ctx, "SELECT epoch, holder, cluster_id FROM regions WHERE region = ?", region).
		Scan(&st.epoch, &st.holder, &st.clusterID)
	if errors.Is(err, sql.ErrNoRows) {
		return st, fmt.Errorf("rmsql: no site has announced region %q", region)
	}
	if err != nil || st.clusterID == "" {
		return st, err
	}
	rows, err := global.QueryContext(ctx, "SELECT addr FROM region_sites WHERE region = ? AND cluster_id = ? ORDER BY site", region, st.clusterID)
	if err != nil {
		return st, err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var addr string
		if err := rows.Scan(&addr); err != nil {
			return st, err
		}
		st.addrs = append(st.addrs, addr)
	}
	return st, rows.Err()
}

// Follow makes the site a non-voting replica of another region's cluster,
// which it finds through the directory; any one of the region's sites
// being reachable is enough. Afterwards the site reads that region's data
// locally, as far behind as MaxStaleness allows, and its writes to that
// data travel to the region that owns it.
func (s *Site) Follow(ctx context.Context, region string) error {
	if region == s.cfg.Region || region == GlobalCluster {
		return fmt.Errorf("rmsql: site %s cannot follow %q", s.cfg.Name, region)
	}
	st, err := s.lead(ctx, region)
	if err != nil {
		return err
	}
	if len(st.addrs) == 0 {
		return fmt.Errorf("rmsql: region %q is being taken over by site %s; try again when it has finished", region, st.holder)
	}
	err = s.open(region,
		msql.WithJoin(st.addrs...),
		msql.WithNonVoter(),
		msql.WithMaxStaleness(s.cfg.MaxStaleness),
		msql.WithMigrations(s.cfg.Schema...),
	)
	if err != nil {
		return err
	}
	s.mu.Lock()
	delete(s.refetch, region)
	s.mu.Unlock()
	return nil
}

// Takeover continues a region whose own sites are lost for good, on this
// site's copy of its data. The site must follow the region and keep its
// data on disk. Afterwards this site is the region's only voter; the
// other sites have to call Refollow. The region's former sites, should
// they return with their old data, cannot reach the continued cluster,
// but they still form the old one among themselves; erase their data
// before using them again.
//
// The directory decides who takes over: of several sites that try at the
// same time, one succeeds. A takeover that was interrupted after it was
// claimed is finished by calling Takeover again on the same site, also
// after a restart. The directory cannot tell a lost region from one that is
// merely cut off, and a region that is cut off keeps accepting writes
// from its own sites. Those writes, and any that had not reached this
// site, are lost. Taking over is therefore a decision for a person.
func (s *Site) Takeover(ctx context.Context, region string) error {
	if s.cfg.DataDir == "" {
		return errors.New("rmsql: a site that keeps its data in memory cannot take over a region")
	}
	if region == s.cfg.Region || region == GlobalCluster {
		return fmt.Errorf("rmsql: site %s cannot take over %q", s.cfg.Name, region)
	}
	global := s.node(GlobalCluster)
	if global == nil {
		return fmt.Errorf("rmsql: site %s has not joined the global cluster", s.cfg.Name)
	}
	st, err := s.lead(ctx, region)
	if err != nil {
		return err
	}
	// A takeover this site claimed earlier and did not finish is carried
	// on with; the claim is not made twice.
	if resumed := st.holder == s.cfg.Name && st.clusterID == ""; !resumed {
		node := s.node(region)
		if node == nil {
			return fmt.Errorf("rmsql: site %s does not follow region %q", s.cfg.Name, region)
		}
		// A copy of a cluster the region has left behind lacks whatever
		// was written since.
		if node.ClusterID() != st.clusterID {
			return fmt.Errorf("rmsql: region %q was taken over by site %s; site %s holds a copy from before and has to follow the region again", region, st.holder, s.cfg.Name)
		}
		_, err := global.DB().ExecContext(ctx,
			"UPDATE regions SET epoch = epoch + 1, holder = ?, cluster_id = '' WHERE region = ? AND epoch = ?",
			s.cfg.Name, region, st.epoch)
		if err != nil {
			return fmt.Errorf("rmsql: claim region %q: %w", region, err)
		}
		claimed, err := s.lead(ctx, region)
		if err != nil {
			return err
		}
		if claimed.epoch != st.epoch+1 || claimed.holder != s.cfg.Name || claimed.clusterID != "" {
			return fmt.Errorf("rmsql: region %q was taken over by site %s", region, claimed.holder)
		}
		st = claimed
	}
	if s.node(region) != nil {
		if err := s.drop(region); err != nil {
			return err
		}
	}
	if err := msql.Recover(s.nodeOptions(region)...); err != nil {
		return fmt.Errorf("rmsql: take over region %q: %w", region, err)
	}
	if err := s.open(region, msql.WithMigrations(s.cfg.Schema...)); err != nil {
		return err
	}
	// Publish the continued cluster. Until this is done no site can
	// follow the region.
	node := s.node(region)
	_, err = global.ExecBatch(ctx,
		msql.Statement{SQL: "UPDATE regions SET cluster_id = ? WHERE region = ? AND epoch = ? AND holder = ?",
			Args: []any{node.ClusterID(), region, st.epoch, s.cfg.Name}},
		msql.Statement{SQL: upsertSite, Args: []any{region, s.cfg.Name, node.Addr(), node.ClusterID()}},
	)
	if err != nil {
		return fmt.Errorf("rmsql: publish the takeover of region %q: %w", region, err)
	}
	if st, err = s.lead(ctx, region); err != nil {
		return err
	}
	if st.clusterID != node.ClusterID() {
		return fmt.Errorf("rmsql: region %q was taken over by site %s while this site was taking it over", region, st.holder)
	}
	return nil
}

// Promote makes the site a voter of a region it follows. The region's
// writes then need a majority that includes this site's vote, so promote
// sites that are close to the region's other voters.
//
// Its main use is after a takeover, which leaves a region with a single
// voter: promoting two more sites lets the region survive the loss of
// one again.
func (s *Site) Promote(ctx context.Context, region string) error {
	node := s.node(region)
	if node == nil || region == s.cfg.Region || region == GlobalCluster {
		return fmt.Errorf("rmsql: site %s does not follow region %q", s.cfg.Name, region)
	}
	st, err := s.lead(ctx, region)
	if err != nil {
		return err
	}
	if len(st.addrs) == 0 || node.ClusterID() != st.clusterID {
		return fmt.Errorf("rmsql: region %q was taken over by site %s; site %s has to follow the region again first", region, st.holder, s.cfg.Name)
	}
	// A node asks for its role when it starts, so it is started again,
	// this time asking to vote.
	if err := s.drop(region); err != nil {
		return err
	}
	err = s.open(region,
		msql.WithJoin(st.addrs...),
		msql.WithMaxStaleness(s.cfg.MaxStaleness),
		msql.WithMigrations(s.cfg.Schema...),
	)
	if err != nil {
		return err
	}
	node = s.node(region)
	for !votes(node) {
		select {
		case <-ctx.Done():
			return fmt.Errorf("rmsql: promote site %s in region %q: %w", s.cfg.Name, region, ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	global := s.node(GlobalCluster)
	if global == nil {
		return errors.New("rmsql: site is closed")
	}
	_, err = global.DB().ExecContext(ctx, upsertSite, region, s.cfg.Name, node.Addr(), node.ClusterID())
	if err != nil {
		return fmt.Errorf("rmsql: announce site %s as a voter of region %q: %w", s.cfg.Name, region, err)
	}
	return nil
}

// votes reports whether the node is a voter of its cluster.
func votes(n *msql.Node) bool {
	members, err := n.Members()
	if err != nil {
		return false
	}
	for _, m := range members {
		if m.ID == n.ID() {
			return m.Voter
		}
	}
	return false
}

// Refollow reconnects the site to a region after another site took it
// over. The site discards its copy of the region's data and fetches it
// again from the sites that hold the region now. When fetching fails the
// copy stays discarded; call Refollow again. Config.AutoRefollow does
// both without being asked.
func (s *Site) Refollow(ctx context.Context, region string) error {
	s.mu.Lock()
	node, again := s.nodes[region], s.refetch[region]
	if s.nodes == nil || region == s.cfg.Region || region == GlobalCluster || (node == nil && !again) {
		s.mu.Unlock()
		return fmt.Errorf("rmsql: site %s does not follow region %q", s.cfg.Name, region)
	}
	delete(s.nodes, region)
	s.refetch[region] = true
	s.mu.Unlock()
	if node != nil {
		if err := node.Close(); err != nil {
			return err
		}
	}
	if s.cfg.DataDir != "" {
		if err := os.RemoveAll(s.dataDir(region)); err != nil {
			return fmt.Errorf("rmsql: discard data of region %q: %w", region, err)
		}
	}
	return s.Follow(ctx, region)
}

// Addr returns the address other sites pass to JoinGlobal or
// Config.HomeJoin to reach this site's node of the given cluster. It is
// empty when the site takes no part in that cluster.
func (s *Site) Addr(cluster string) string {
	if n := s.node(cluster); n != nil {
		return n.Addr()
	}
	return ""
}

func (s *Site) node(cluster string) *msql.Node {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.nodes[cluster]
}

// Node returns the site's msql node of the given cluster, or nil.
func (s *Site) Node(cluster string) *msql.Node { return s.node(cluster) }

// Home returns the database of the site's own region. Writes to it are
// committed without leaving the region.
// It is nil once the site is closed.
func (s *Site) Home() *sql.DB {
	if n := s.node(s.cfg.Region); n != nil {
		return n.DB()
	}
	return nil
}

// Region returns the database of the given region.
func (s *Site) Region(region string) (*sql.DB, error) {
	if n := s.node(region); n != nil && region != GlobalCluster {
		return n.DB(), nil
	}
	return nil, fmt.Errorf("rmsql: site %s does not follow region %q", s.cfg.Name, region)
}

// Global returns the database shared by all regions.
func (s *Site) Global() (*sql.DB, error) {
	if n := s.node(GlobalCluster); n != nil {
		return n.DB(), nil
	}
	return nil, fmt.Errorf("rmsql: site %s has not joined the global cluster", s.cfg.Name)
}

// Regions lists the regions whose data the site holds, its own first.
func (s *Site) Regions() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var others []string
	for name := range s.nodes {
		if name != GlobalCluster && name != s.cfg.Region {
			others = append(others, name)
		}
	}
	sort.Strings(others)
	return append([]string{s.cfg.Region}, others...)
}

// Assign records region as the home of tenant. A tenant is assigned once;
// assigning it again fails. Moving a tenant is more than changing this
// entry, because its data has to move with it.
func (s *Site) Assign(ctx context.Context, tenant, region string) error {
	global, err := s.Global()
	if err != nil {
		return err
	}
	if _, err := global.ExecContext(ctx, "INSERT INTO tenant_homes(tenant, region) VALUES(?, ?)", tenant, region); err != nil {
		return fmt.Errorf("rmsql: assign tenant %q: %w", tenant, err)
	}
	return nil
}

// HomeOf returns the region a tenant was assigned to. It reads the site's
// own copy of the directory, which does not leave the site. Only when the
// tenant is not found there does it ask the global cluster's leader: the
// site's copy can be behind by a recent assignment, and for longer than
// usual while the global cluster elects a leader.
func (s *Site) HomeOf(ctx context.Context, tenant string) (string, error) {
	global, err := s.Global()
	if err != nil {
		return "", err
	}
	const lookup = "SELECT region FROM tenant_homes WHERE tenant = ?"
	var region string
	err = global.QueryRowContext(ctx, lookup, tenant).Scan(&region)
	if errors.Is(err, sql.ErrNoRows) {
		err = global.QueryRowContext(msql.WithConsistency(ctx, msql.ReadLinearizable), lookup, tenant).Scan(&region)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return "", fmt.Errorf("%w: %q", ErrNoHome, tenant)
	}
	return region, err
}

// For returns the database that holds a tenant's data, and its region.
func (s *Site) For(ctx context.Context, tenant string) (*sql.DB, string, error) {
	region, err := s.HomeOf(ctx, tenant)
	if err != nil {
		return nil, "", err
	}
	db, err := s.Region(region)
	return db, region, err
}

// EachRegion calls fn once per region the site holds data of, with that
// region's database. It is the way to read across regions: there is no
// single database to run one query against. It stops at the first error.
func (s *Site) EachRegion(fn func(region string, db *sql.DB) error) error {
	for _, region := range s.Regions() {
		db, err := s.Region(region)
		if err != nil {
			return err
		}
		if err := fn(region, db); err != nil {
			return fmt.Errorf("region %s: %w", region, err)
		}
	}
	return nil
}

// Unfollow makes the site stop following a region: it leaves the region's
// cluster, also when it was promoted to a voter there, and discards its
// copy of the region's data.
func (s *Site) Unfollow(ctx context.Context, region string) error {
	s.mu.Lock()
	again := s.refetch[region]
	delete(s.refetch, region)
	s.mu.Unlock()
	if again {
		// The copy is gone already; it is only not fetched again.
		return nil
	}
	node := s.node(region)
	if node == nil || region == s.cfg.Region || region == GlobalCluster {
		return fmt.Errorf("rmsql: site %s does not follow region %q", s.cfg.Name, region)
	}
	// Only voters are listed in the directory. The entry goes first, so
	// that no site is sent to a node that is about to leave.
	if votes(node) {
		global, err := s.Global()
		if err != nil {
			return err
		}
		if _, err := global.ExecContext(ctx, "DELETE FROM region_sites WHERE region = ? AND site = ?", region, s.cfg.Name); err != nil {
			return fmt.Errorf("rmsql: remove site %s from region %q: %w", s.cfg.Name, region, err)
		}
	}
	s.mu.Lock()
	delete(s.nodes, region)
	s.mu.Unlock()
	err := node.Leave(ctx)
	if s.cfg.DataDir != "" {
		err = errors.Join(err, os.RemoveAll(s.dataDir(region)))
	}
	if err != nil {
		return fmt.Errorf("rmsql: unfollow region %q: %w", region, err)
	}
	return nil
}

// Leave removes the site for good: from the directory, from every
// region's cluster and from the global cluster, and shuts it down. Use it
// when the instance goes away permanently; a site that is only restarted
// uses Close. The global cluster needs a majority of all sites that have
// not left, so sites that are gone and never left make it more fragile.
//
// The site is shut down even when leaving fails in part, in which case
// the error is returned. The last site of a region cannot leave its
// region's cluster: the region's data would have no home.
func (s *Site) Leave(ctx context.Context) error {
	s.halt()
	s.mu.Lock()
	nodes := s.nodes
	s.nodes = nil
	s.mu.Unlock()
	if nodes == nil {
		return errors.New("rmsql: site is closed")
	}
	var errs []error
	global := nodes[GlobalCluster]
	if global != nil {
		if _, err := global.DB().ExecContext(ctx, "DELETE FROM region_sites WHERE site = ?", s.cfg.Name); err != nil {
			errs = append(errs, fmt.Errorf("rmsql: remove site %s from the directory: %w", s.cfg.Name, err))
		}
	}
	for cluster, n := range nodes {
		if cluster == GlobalCluster {
			continue
		}
		if err := n.Leave(ctx); err != nil {
			errs = append(errs, fmt.Errorf("rmsql: leave cluster %q: %w", cluster, err))
		}
	}
	if global != nil {
		if err := global.Leave(ctx); err != nil {
			errs = append(errs, fmt.Errorf("rmsql: leave the global cluster: %w", err))
		}
	}
	return errors.Join(errs...)
}

// Close shuts down all nodes of the site. The site stays a member of its
// clusters, as with msql.Node.Close.
func (s *Site) Close() error {
	s.halt()
	s.mu.Lock()
	nodes := s.nodes
	s.nodes = nil
	s.mu.Unlock()
	var errs []error
	for _, n := range nodes {
		errs = append(errs, n.Close())
	}
	return errors.Join(errs...)
}
