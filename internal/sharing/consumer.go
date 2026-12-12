package sharing

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/duckdb/duckdb-go/v2"

	"github.com/akkio-inc/igloo/internal/catalog"
	"github.com/akkio-inc/igloo/internal/sqllex"
)

// External tables. Each is a view in DuckDB's own database (memory.s.t for
// the external table s.t) over the shared table's Parquet files, read
// through the Proxy (see view.go). Before a statement that names one runs,
// Igloo makes sure the view lists the table's current version: it asks the
// provider for the version at most every checkInterval, and lists the files
// again when the version changed or the provider's URLs are about to
// expire. A table read only through views, whose statements do not name
// it, is kept current in the background while DuckDB reads it.

// Engine is the part of the query engine external tables need;
// *engine.Engine implements it.
type Engine interface {
	Connect(ctx context.Context) (*duckdb.Conn, error)
	LocalDatabase() string
	Catalog() string
}

const (
	// checkInterval is how often statements on an external table make
	// Igloo ask the provider whether the table has a new version.
	checkInterval = 15 * time.Second
	// urlMargin is how long before the provider's file URLs expire Igloo
	// lists the files again.
	urlMargin = 10 * time.Minute
	// syncInterval is how often a replica picks up providers and
	// external tables that other replicas created or dropped, and keeps
	// tables in use current.
	syncInterval = 10 * time.Second
	// activeWindow is how recently DuckDB must have read a table's files
	// for the background refresh to keep it current.
	activeWindow = 10 * time.Minute
	// retryInterval spaces out attempts to create a view whose provider
	// failed.
	retryInterval = time.Minute
)

// Consumer keeps external tables.
type Consumer struct {
	store  consumerStore
	tokens *sealer
	proxy  *Proxy
	eng    Engine
	log    *slog.Logger

	// connMu guards conn, which creates and drops the views.
	connMu sync.Mutex
	conn   *duckdb.Conn

	syncMu       sync.Mutex // serializes catalog snapshots and view removals
	pendingDrops map[string]ExternalTable
	mu           sync.Mutex
	providers    map[string]*client
	tables       map[string]*external
	// known is the external tables by key, for lock-free lookups.
	known atomic.Pointer[map[string]*external]
}

// external is an external table and the state of its view.
type external struct {
	def ExternalTable
	key string

	// mu serializes refreshes.
	mu       sync.Mutex
	version  int64
	checked  time.Time
	attempt  time.Time
	expires  time.Time
	viewSQL  string
	scans    atomic.Int32
	ready    atomic.Bool
	tableKey string // namespace for file IDs, including the provider revision
	retired  bool
	expired  atomic.Bool // the proxy saw an expired link during this refresh
	// columns are the view's, for the data catalog.
	columns atomic.Pointer[[]catalog.ColumnMeta]

	// What the last listing found, for the next (see view): the columns
	// of each scan of files by its SQL, the serialized deletion vectors
	// by key, and the file of deleted rows made from them, with the sum
	// of the vectors' keys.
	shapes     map[string]map[string]*duckShape
	vectors    map[string][]byte
	deletes    []byte
	deletesSum string
}

func tableKey(schema, name string) string {
	return strings.ToLower(schema) + "." + strings.ToLower(name)
}

func newConsumer(ctx context.Context, store consumerStore, tokens *sealer, proxy *Proxy, eng Engine, log *slog.Logger) (*Consumer, error) {
	conn, err := eng.Connect(ctx)
	if err != nil {
		return nil, err
	}
	c := &Consumer{
		store: store, tokens: tokens, proxy: proxy, eng: eng, conn: conn,
		log:       log.With("component", "sharing-consumer"),
		providers: map[string]*client{}, tables: map[string]*external{},
	}
	c.known.Store(&map[string]*external{})
	proxy.refresh = func(ctx context.Context, table string) error {
		if t := (*c.known.Load())[table]; t != nil {
			// DuckDB may be waiting for this response while refresh holds
			// both t.mu and connMu. Let that refresh retry with new links.
			if !t.mu.TryLock() {
				t.expired.Store(true)
				return errRefreshActive
			}
			defer t.mu.Unlock()
			return c.refreshLocked(ctx, t, true)
		}
		return ErrNotFound
	}
	return c, nil
}

// close releases the consumer's connection.
func (c *Consumer) close() error {
	c.connMu.Lock()
	defer c.connMu.Unlock()
	return c.conn.Close()
}

// IsExternal reports whether schema.name is an external table, and how many
// scans of Parquet files its view makes: one, or none while the shared
// table is empty.
func (c *Consumer) IsExternal(schema, name string) (scans int, ok bool) {
	t := (*c.known.Load())[tableKey(schema, name)]
	if t == nil {
		return 0, false
	}
	return int(t.scans.Load()), true
}

// CatalogTables describes the external tables for the data catalog: their
// providers, and their columns once their views are made. It says nothing
// of the shares they come from.
func (c *Consumer) CatalogTables() []catalog.TableMeta {
	known := *c.known.Load()
	out := make([]catalog.TableMeta, 0, len(known))
	for _, t := range known {
		m := catalog.TableMeta{Schema: t.def.Schema, Name: t.def.Name, Provider: t.def.Provider, Rows: -1, Bytes: -1, Files: -1}
		if cols := t.columns.Load(); cols != nil {
			m.Columns = *cols
		}
		out = append(out, m)
	}
	slices.SortFunc(out, func(a, b catalog.TableMeta) int {
		return strings.Compare(tableKey(a.Schema, a.Name), tableKey(b.Schema, b.Name))
	})
	return out
}

// ProviderOf names the provider the external table schema.name reads
// from, or is empty when there is no such table.
func (c *Consumer) ProviderOf(schema, name string) string {
	if t := (*c.known.Load())[tableKey(schema, name)]; t != nil {
		return t.def.Provider
	}
	return ""
}

// TableNames lists the external tables in schema.
func (c *Consumer) TableNames(schema string) []string {
	var out []string
	for _, t := range *c.known.Load() {
		if strings.EqualFold(t.def.Schema, schema) {
			out = append(out, t.def.Name)
		}
	}
	return out
}

// Prepare readies the external tables a statement names and points
// references to them at their views.
func (c *Consumer) Prepare(ctx context.Context, query string) (string, error) {
	return c.PrepareInSchema(ctx, query, "public")
}

// PrepareInSchema resolves bare relation names in the caller's default
// schema. The original Prepare uses the catalog's default, public.
func (c *Consumer) PrepareInSchema(ctx context.Context, query, schema string) (string, error) {
	known := *c.known.Load()
	if len(known) == 0 {
		return query, nil
	}
	var refs []*external
	rewritten := rewriteRefs(query, c.eng.Catalog(), quoteIdent(c.eng.LocalDatabase()), func(qualifier, name string) bool {
		if qualifier == "" {
			qualifier = schema
		}
		t := known[tableKey(qualifier, name)]
		if t == nil {
			return false
		}
		if !slices.Contains(refs, t) {
			refs = append(refs, t)
		}
		return true
	})
	for _, t := range refs {
		if err := c.refresh(ctx, t, false); err != nil {
			return "", fmt.Errorf("external table %s.%s could not be read from provider %s: %w", t.def.Schema, t.def.Name, t.def.Provider, err)
		}
	}
	return rewritten, nil
}

// refresh makes t's view list the shared table's current files. Unless
// force is set, a view checked within checkInterval whose URLs are good
// for a while yet is left as it is.
func (c *Consumer) refresh(ctx context.Context, t *external, force bool) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return c.refreshLocked(ctx, t, force)
}

func (c *Consumer) refreshLocked(ctx context.Context, t *external, force bool) error {
	if t.retired {
		return ErrNotFound
	}
	t.expired.Store(false)
	err := c.refreshOnce(ctx, t, force)
	if err != nil && t.expired.Load() && ctx.Err() == nil {
		return c.refreshOnce(ctx, t, true)
	}
	return err
}

func (c *Consumer) refreshOnce(ctx context.Context, t *external, force bool) error {
	now := time.Now()
	fresh := t.ready.Load() && now.Before(t.expires.Add(-urlMargin))
	if fresh && !force && now.Sub(t.checked) < checkInterval {
		return nil
	}
	t.attempt = now
	cl, err := c.client(t.def.Provider)
	if err != nil {
		return err
	}
	if fresh && !force {
		// A failed version check falls through to listing the files,
		// which reports the error if it persists.
		if v, err := cl.version(ctx, t.def.Share, t.def.RemoteSchema, t.def.RemoteTable); err == nil && v == t.version {
			t.checked = now
			return nil
		}
	}
	snap, err := cl.query(ctx, t.def.Share, t.def.RemoteSchema, t.def.RemoteTable, now)
	if err != nil {
		return err
	}
	expires := now.Add(24 * time.Hour)
	for _, f := range snap.files {
		if f.Expires.Before(expires) {
			expires = f.Expires
		}
	}
	sql, scans, err := c.view(ctx, t, snap, expires)
	if err != nil {
		return err
	}
	if sql != t.viewSQL || !t.ready.Load() {
		if err := c.createView(ctx, t.def, sql); err != nil {
			return fmt.Errorf("read the shared table's files: %w", err)
		}
		t.viewSQL = sql
		t.scans.Store(int32(scans))
		t.ready.Store(true)
		if cols, err := remoteColumns(snap); err == nil {
			t.columns.Store(&cols)
		}
	}
	t.version, t.checked, t.expires = snap.version, now, expires
	return nil
}

// hiveType is the type of a partition column's values, which the protocol
// writes as text: timestamps without a zone, and binary values as text.
func hiveType(t any) (string, error) {
	switch t {
	case "timestamp", "timestamp_ntz":
		return "TIMESTAMP", nil
	case "binary":
		return "VARCHAR", nil
	}
	return duckType(t)
}

func (c *Consumer) localName(schema, name string) string {
	return quoteIdent(c.eng.LocalDatabase()) + "." + quoteIdent(schema) + "." + quoteIdent(name)
}

func (c *Consumer) createView(ctx context.Context, def ExternalTable, sql string) error {
	c.connMu.Lock()
	defer c.connMu.Unlock()
	if _, err := c.conn.ExecContext(ctx, "CREATE SCHEMA IF NOT EXISTS "+quoteIdent(c.eng.LocalDatabase())+"."+quoteIdent(def.Schema), nil); err != nil {
		return err
	}
	_, err := c.conn.ExecContext(ctx, "CREATE OR REPLACE VIEW "+c.localName(def.Schema, def.Name)+" AS "+sql, nil)
	return err
}

func (c *Consumer) dropView(ctx context.Context, def ExternalTable) error {
	c.connMu.Lock()
	defer c.connMu.Unlock()
	_, err := c.conn.ExecContext(ctx, "DROP VIEW IF EXISTS "+c.localName(def.Schema, def.Name), nil)
	return err
}

// client returns the client of a provider.
func (c *Consumer) client(provider string) (*client, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	cl := c.providers[provider]
	if cl == nil {
		return nil, fmt.Errorf("provider %q %w", provider, ErrNotFound)
	}
	return cl, nil
}

func (c *Consumer) newClient(p Provider) *client {
	c.proxy.dialer.allow(endpointHostPort(p.Endpoint))
	return &client{endpoint: p.Endpoint, token: p.Token, http: c.proxy.http}
}

// Sync loads the providers and external tables from the metadata
// database, creating and dropping views to match. changed says whether
// external tables came or went.
func (c *Consumer) Sync(ctx context.Context) (changed bool, err error) {
	c.syncMu.Lock()
	defer c.syncMu.Unlock()
	providers, sealed, err := c.store.Providers(ctx)
	if err != nil {
		return false, err
	}
	defs, err := c.store.ExternalTables(ctx)
	if err != nil {
		return false, err
	}

	clients := map[string]*client{}
	identities := map[string]string{}
	for i, p := range providers {
		token, err := c.tokens.open(sealed[i])
		if err != nil {
			c.log.Error("could not decrypt a provider's token", "provider", p.Name, "err", err)
			continue
		}
		p.Token = string(token)
		clients[p.Name] = c.newClient(p)
		identities[p.Name] = fmt.Sprintf("%s\x00%d", p.Endpoint, p.Revision)
	}

	known := make(map[string]*external, len(defs))
	for _, d := range defs {
		k := tableKey(d.Schema, d.Name)
		id := fmt.Sprintf("%s\x00%s\x00%d", identities[d.Provider], d.Remote(), d.CreatedAt.UnixNano())
		if old := c.tables[k]; old != nil && old.tableKey == id {
			known[k] = old
		} else {
			known[k] = &external{def: d, key: k, tableKey: id}
			changed = true
		}
	}
	// Retire the previous generation before publishing its replacement.
	// A refresh holding the old snapshot must never reinstall its view.
	for k, t := range c.tables {
		if known[k] == t {
			continue
		}
		t.mu.Lock()
		t.retired = true
		t.mu.Unlock()
		c.proxy.forget(k)
		if c.pendingDrops == nil {
			c.pendingDrops = map[string]ExternalTable{}
		}
		c.pendingDrops[k] = t.def
		changed = true
	}
	var errs []error
	for k, def := range c.pendingDrops {
		if known[k] != nil && c.tables[k] == nil {
			// The definition was recreated after removal. This old drop no
			// longer owns the name, even before we first refresh its new view.
			delete(c.pendingDrops, k)
			continue
		}
		// A replacement might have installed a fresh view since a failed
		// drop. Hold its lock through the check and any retry.
		current := known[k]
		if current != nil {
			current.mu.Lock()
		}
		var err error
		if current == nil || !current.ready.Load() {
			err = c.dropView(ctx, def)
		}
		if current != nil {
			current.mu.Unlock()
		}
		if err != nil {
			errs = append(errs, err)
		} else {
			delete(c.pendingDrops, k)
		}
	}
	c.mu.Lock()
	c.providers = clients
	c.tables = known
	c.known.Store(&known)
	c.mu.Unlock()
	return changed, errors.Join(errs...)
}

// Run keeps external tables in sync with other replicas, creates views
// whose provider was unreachable, and keeps tables that DuckDB is reading
// current, until ctx is done.
func (c *Consumer) Run(ctx context.Context) {
	tick := time.NewTicker(syncInterval)
	defer tick.Stop()
	for {
		if _, err := c.Sync(ctx); err != nil && ctx.Err() == nil {
			c.log.Warn("could not load external tables", "err", err)
		}
		for _, t := range *c.known.Load() {
			if ctx.Err() != nil {
				return
			}
			t.mu.Lock()
			due := !t.ready.Load() && time.Since(t.attempt) > retryInterval ||
				t.ready.Load() && time.Since(c.proxy.lastUsed(t.key)) < activeWindow && time.Since(t.checked) > time.Minute
			t.mu.Unlock()
			if !due {
				continue
			}
			if err := c.refresh(ctx, t, false); err != nil && ctx.Err() == nil {
				c.log.Info("could not refresh an external table", "table", t.def.Schema+"."+t.def.Name, "err", err)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// --- statements -----------------------------------------------------------

// CreateProvider registers a partner's profile file as provider name, after
// checking that its token works. With replace an existing provider's
// profile is replaced, as when the partner rotates the token.
func (c *Consumer) CreateProvider(ctx context.Context, name, profileText, by string, replace bool) error {
	p, err := parseProfile(profileText)
	if err != nil {
		return err
	}
	p.Name, p.CreatedBy = name, by
	if _, err := c.newClient(p).shares(ctx); err != nil {
		return fmt.Errorf("check the profile with the provider: %w", err)
	}
	sealed, err := c.tokens.seal([]byte(p.Token))
	if err != nil {
		return err
	}
	if err := c.store.PutProvider(ctx, p, sealed, replace); err != nil {
		return err
	}
	_, err = c.Sync(ctx)
	return err
}

// DropProvider forgets a provider. External tables must be dropped first.
func (c *Consumer) DropProvider(ctx context.Context, name string) error {
	if err := c.store.DropProvider(ctx, name); err != nil {
		return err
	}
	_, err := c.Sync(ctx)
	return err
}

// Providers lists the providers, without their tokens.
func (c *Consumer) Providers(ctx context.Context) ([]Provider, error) {
	providers, _, err := c.store.Providers(ctx)
	return providers, err
}

// RemoteTables lists the tables provider shares with Igloo.
func (c *Consumer) RemoteTables(ctx context.Context, provider string) ([]remoteTable, error) {
	if _, err := c.Sync(ctx); err != nil {
		return nil, err
	}
	cl, err := c.client(provider)
	if err != nil {
		return nil, err
	}
	shares, err := cl.shares(ctx)
	if err != nil {
		return nil, err
	}
	var out []remoteTable
	for _, sh := range shares {
		tables, err := cl.tables(ctx, sh)
		if err != nil {
			return nil, err
		}
		out = append(out, tables...)
	}
	return out, nil
}

// CreateExternalTable records def and creates its view, after checking that
// the provider shares the table.
func (c *Consumer) CreateExternalTable(ctx context.Context, def ExternalTable) error {
	if _, err := c.Sync(ctx); err != nil {
		return err
	}
	cl, err := c.client(def.Provider)
	if err != nil {
		return err
	}
	if _, err := cl.version(ctx, def.Share, def.RemoteSchema, def.RemoteTable); err != nil {
		return fmt.Errorf("read %s from the provider: %w", def.Remote(), err)
	}
	if err := c.store.CreateExternalTable(ctx, def); err != nil {
		return err
	}
	if _, err := c.Sync(ctx); err != nil {
		return err
	}
	t := (*c.known.Load())[tableKey(def.Schema, def.Name)]
	if t == nil {
		return fmt.Errorf("external table %s.%s %w", def.Schema, def.Name, ErrNotFound)
	}
	if err := c.refresh(ctx, t, true); err != nil {
		// Recorded already; the first query retries.
		return fmt.Errorf("created, but could not read the shared table yet: %w", err)
	}
	return nil
}

// DropExternalTable drops the external table schema.name.
func (c *Consumer) DropExternalTable(ctx context.Context, schema, name string) error {
	if err := c.store.DropExternalTable(ctx, schema, name); err != nil {
		return err
	}
	_, err := c.Sync(ctx)
	return err
}

// ExternalTableInfo describes an external table for SHOW EXTERNAL TABLES.
type ExternalTableInfo struct {
	ExternalTable
	// Version is the shared table's version the view last listed, or -1.
	Version int64
	Checked time.Time
}

// ExternalTables lists the external tables.
func (c *Consumer) ExternalTables(ctx context.Context) ([]ExternalTableInfo, error) {
	if _, err := c.Sync(ctx); err != nil {
		return nil, err
	}
	defs, err := c.store.ExternalTables(ctx)
	if err != nil {
		return nil, err
	}
	known := *c.known.Load()
	out := make([]ExternalTableInfo, len(defs))
	for i, d := range defs {
		out[i] = ExternalTableInfo{ExternalTable: d, Version: -1}
		if t := known[tableKey(d.Schema, d.Name)]; t != nil && t.ready.Load() {
			t.mu.Lock()
			out[i].Version, out[i].Checked = t.version, t.checked
			t.mu.Unlock()
		}
	}
	return out, nil
}

// --- name rewriting ---------------------------------------------------------

// rewriteRefs points references to external tables at their views in the
// local database: catalog.schema.name and schema.name become
// local.schema.name. (A bare name needs nothing: sessions' search path
// includes the local database's default schema.) Literals, comments and
// everything else are left as written.
func rewriteRefs(query, catalog, local string, isExternal func(schema, name string) bool) string {
	toks := nameTokens(query)
	isName := func(i int) bool { return i >= 0 && i < len(toks) && !toks[i].dot && !toks[i].brk }
	isDot := func(i int) bool { return i >= 0 && i < len(toks) && toks[i].dot }

	// Each parenthesized subquery has its own FROM list and CTE scope.
	type scope struct {
		from, wantTable, with, recursive, query bool
		pendingCTE                              string
		ctes                                    []string
	}
	scopes := []scope{{}}
	var out strings.Builder
	last := 0
	for i := 0; i < len(toks); i++ {
		tok := toks[i]
		cur := &scopes[len(scopes)-1]
		switch tok.keyword {
		case "(":
			scopes = append(scopes, scope{wantTable: cur.wantTable})
			scopes[len(scopes)-2].wantTable = false
			continue
		case ")":
			if len(scopes) > 1 {
				scopes = scopes[:len(scopes)-1]
				parent := &scopes[len(scopes)-1]
				// A nonrecursive CTE sees earlier definitions, not its own.
				if parent.pendingCTE != "" && cur.query {
					parent.ctes = append(parent.ctes, parent.pendingCTE)
					parent.pendingCTE = ""
				}
			}
			continue
		case ";":
			scopes = []scope{{}}
			continue
		case "WITH":
			cur.with, cur.query = true, true
			continue
		case "RECURSIVE":
			cur.recursive = cur.with
			continue
		case "LATERAL", "ONLY":
			continue
		case "SELECT", "VALUES":
			cur.from, cur.wantTable, cur.with, cur.query = false, false, false, true
			continue
		case "WHERE", "GROUP", "ORDER", "LIMIT", "HAVING", "QUALIFY", "WINDOW", "UNION", "EXCEPT", "INTERSECT", "RETURNING", "SET":
			cur.from, cur.wantTable, cur.with = false, false, false
			continue
		case "FROM", "JOIN", "USING":
			// USING (columns), IS DISTINCT FROM, and expression syntax
			// such as EXTRACT(day FROM ts) do not introduce relations.
			if tok.keyword == "USING" && i+1 < len(toks) && toks[i+1].keyword == "(" {
				continue
			}
			if tok.keyword == "FROM" && i > 0 && (toks[i-1].keyword == "DISTINCT" ||
				len(scopes) > 1 && !cur.query && toks[i-1].keyword != "(") {
				continue
			}
			cur.from, cur.wantTable, cur.query = true, true, true
			continue
		case "TABLE", "UPDATE", "INTO", "DESCRIBE", "DESC":
			cur.wantTable, cur.query = true, true
			continue
		case ",":
			cur.wantTable = cur.from
			continue
		}
		if cur.with && isName(i) && (toks[i-1].keyword == "WITH" || toks[i-1].keyword == "RECURSIVE" || toks[i-1].keyword == ",") {
			if cur.recursive {
				cur.ctes = append(cur.ctes, strings.ToLower(tok.name))
			} else {
				cur.pendingCTE = strings.ToLower(tok.name)
			}
			continue
		}
		if !cur.wantTable {
			continue
		}
		cur.wantTable = false
		if !isName(i) || isDot(i-1) {
			continue
		}
		end := i
		for isDot(end+1) && isName(end+2) {
			end += 2
		}
		start := i
		i = end
		if end+1 < len(toks) && toks[end+1].keyword == "(" {
			continue // table function
		}
		switch end - start {
		case 0:
			shadowed := false
			for _, sc := range scopes {
				if slices.Contains(sc.ctes, strings.ToLower(tok.name)) {
					shadowed = true
					break
				}
			}
			if !shadowed {
				isExternal("", tok.name)
			}
		case 2:
			if isExternal(tok.name, toks[end].name) {
				out.WriteString(query[last:tok.start])
				out.WriteString(local + ".")
				last = tok.start
			}
		case 4:
			if strings.EqualFold(tok.name, catalog) || strings.EqualFold(tok.name, sqllex.UnquoteIdent(local)) {
				if isExternal(toks[start+2].name, toks[end].name) && strings.EqualFold(tok.name, catalog) {
					out.WriteString(query[last:tok.start])
					out.WriteString(local)
					last = tok.end
				}
			}
		}
	}
	if last == 0 {
		return query
	}
	out.WriteString(query[last:])
	return out.String()
}

// nameToken is an identifier or a dot in a query; anything else is a break.
type nameToken struct {
	start, end    int
	name, keyword string
	dot, brk      bool
}

// nameTokens lists the identifiers and dots in query, in order, with breaks
// for anything else that could separate them. Whitespace and comments do
// not break a name.
func nameTokens(query string) []nameToken {
	var toks []nameToken
	pos := 0
	for _, s := range sqllex.Segments(query) {
		start := pos
		pos += len(s.Text)
		switch s.Kind {
		case sqllex.Ident:
			toks = append(toks, nameToken{start: start, end: pos, name: sqllex.UnquoteIdent(s.Text)})
		case sqllex.String:
			toks = append(toks, nameToken{brk: true})
		case sqllex.Code:
			for i := 0; i < len(s.Text); {
				ch := s.Text[i]
				switch {
				case ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r' || ch == '\f':
					i++
				case ch == '.':
					toks = append(toks, nameToken{start: start + i, end: start + i + 1, dot: true})
					i++
				case sqllex.IdentByte(ch) && !(ch >= '0' && ch <= '9'):
					j := i
					for j < len(s.Text) && sqllex.IdentByte(s.Text[j]) {
						j++
					}
					toks = append(toks, nameToken{start: start + i, end: start + j, name: s.Text[i:j], keyword: strings.ToUpper(s.Text[i:j])})
					i = j
				default:
					toks = append(toks, nameToken{brk: true, keyword: string(ch)})
					i++
				}
			}
		}
	}
	return toks
}
