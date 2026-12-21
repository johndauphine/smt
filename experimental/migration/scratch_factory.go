package migration

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/johndauphine/smt/internal/logging"
)

const (
	scratchStatementTimeout = 8 * time.Second
	scratchLifetime         = 45 * time.Second
)

type scratchSlot struct {
	trust              scratchSlotTrust
	leaseID            string
	mu                 sync.Mutex
	inUse, quarantined bool
}

type nativeScratch struct {
	journal        LeaseJournal
	protection     string
	source, target *scratchSlot
	protected      []scratchResource
	dial           scratchConnector
}

func newScratchWithConnector(c nativeScratchConfig, connect scratchConnector) (*nativeScratch, error) {
	if err := validateScratchConfig(c); err != nil {
		return nil, err
	}
	if connect == nil {
		return nil, fmt.Errorf("missing scratch connector")
	}
	c.Source.Route.RootPEM = slices.Clone(c.Source.Route.RootPEM)
	c.Target.Route.RootPEM = slices.Clone(c.Target.Route.RootPEM)
	return &nativeScratch{
		source:    &scratchSlot{trust: c.Source, leaseID: uuid.NewString()},
		target:    &scratchSlot{trust: c.Target, leaseID: uuid.NewString()},
		protected: slices.Clone(c.Protected), dial: connect,
	}, nil
}

func (f *nativeScratch) Validate(ctx context.Context, req ValidationRequest) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	// Validation has no database or credential operations. Open reparses
	// the bytes and independently verifies the execution prerequisites.
	program, err := parseScratchDDL(req)
	return err == nil && (req.Names.Profile.Engine != "mysql" || allowedMySQLProgram(program)), nil
}

func (f *nativeScratch) attest(ctx context.Context) (ScratchPair, error) {
	visit := func(slot *scratchSlot) (LabIdentity, error) {
		session, err := f.lease(ctx, slot)
		if err != nil {
			return LabIdentity{}, err
		}
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), scratchStatementTimeout)
		defer cancel()
		if err := session.Close(closeCtx); err != nil {
			return LabIdentity{}, err
		}
		id := session.identity
		id.CleanupReady = true
		return id, nil
	}
	a, err := visit(f.source)
	if err != nil {
		return ScratchPair{}, err
	}
	b, err := visit(f.target)
	if err != nil {
		return ScratchPair{}, err
	}
	pair := ScratchPair{Source: a, Target: b}
	return pair, CheckLabPair(a, b, a.Engine, b.Engine)
}

type nativeScratchSession struct {
	reservation     LeaseReservation
	slot            *scratchSlot
	builder, writer *pinnedScratch
	identity        LabIdentity
	denied          []scratchResource
	locked          bool
	uncertain       bool
	closed, used    bool
	closeErr        error
	program         parsedDDL
	created         map[string]string // physical table -> inventory identity
	seen            map[string]bool   // every MySQL identity this lease observed (programs only)
	catalog         Catalog
	readbackCatalog Catalog
	names           NameMap
	side            Side
	expires         time.Time
	// admitted lists a hybrid request's gap sites, in source names; nil
	// outside hybrid mode. Read-back exempts their expressions.
	admitted map[hybridSite]bool
}

func (f *nativeScratch) lease(ctx context.Context, slot *scratchSlot) (*nativeScratchSession, error) {
	slot.mu.Lock()
	if slot.inUse || slot.quarantined {
		slot.mu.Unlock()
		return nil, fmt.Errorf("scratch slot is leased or quarantined")
	}
	slot.inUse = true
	slot.mu.Unlock()

	s := &nativeScratchSession{slot: slot, denied: f.protected, created: make(map[string]string), expires: time.Now().Add(scratchLifetime)}
	ok := false
	defer func() {
		if !ok {
			clean, cancel := context.WithTimeout(context.WithoutCancel(ctx), scratchStatementTimeout)
			defer cancel()
			_ = s.Close(clean)
		}
	}()
	trust := slot.trust
	setup := func(builder bool) (*pinnedScratch, LabIdentity, error) {
		ctx, cancel := context.WithTimeout(ctx, scratchStatementTimeout)
		defer cancel()
		conn, err := f.dial(ctx, trust, builder)
		if err != nil {
			return nil, LabIdentity{}, fmt.Errorf("scratch transport failed")
		}
		// A connection is recorded even if verification fails, so lease
		// teardown always closes it.
		if builder {
			s.builder = conn
		} else {
			s.writer = conn
		}
		// Both sessions can only run trusted local session setup until their
		// identities, privileges and the independent marker are verified.
		if _, err := verifyScratchIdentity(ctx, conn.Conn, trust, builder, false, f.protected); err != nil {
			return conn, LabIdentity{}, err
		}
		for _, statement := range scratchDialectSQL(trust).setup {
			if _, err := conn.ExecContext(ctx, statement); err != nil {
				return conn, LabIdentity{}, fmt.Errorf("could not establish restricted session settings")
			}
		}
		id, err := verifyScratchIdentity(ctx, conn.Conn, trust, builder, true, f.protected)
		if err != nil {
			return conn, LabIdentity{}, err
		}
		if err := verifyScratchPrivileges(ctx, conn.Conn, trust, builder); err != nil {
			return conn, LabIdentity{}, err
		}
		return conn, id, nil
	}
	_, builderID, err := setup(true)
	if err != nil {
		return nil, err
	}
	_, writerID, err := setup(false)
	if err != nil {
		return nil, err
	}
	if builderID.Database != writerID.Database || builderID.Server != writerID.Server || builderID.Namespace != writerID.Namespace ||
		builderID.Principal == writerID.Principal {
		return nil, fmt.Errorf("pinned scratch roles do not identify the same authorized slot with distinct principals")
	}
	leaseCtx, cancel := context.WithTimeout(ctx, scratchStatementTimeout)
	defer cancel()
	var acquired bool
	err = s.builder.QueryRowContext(leaseCtx, scratchDialectSQL(trust).lock, s.lockKey()).Scan(&acquired)
	if err != nil || !acquired {
		return nil, fmt.Errorf("database advisory scratch lease is unavailable")
	}
	s.locked = true
	environment := func(conn *pinnedScratch) ([]Setting, error) {
		_, settings, err := (NativeCatalog{Query: conn.Conn, Engine: trust.Resource.Engine, VisibilityAttested: true}).Environment(leaseCtx)
		return settings, err
	}
	builderSettings, builderErr := environment(s.builder)
	writerSettings, writerErr := environment(s.writer)
	if builderErr != nil || writerErr != nil || !slices.Equal(builderSettings, writerSettings) {
		return nil, fmt.Errorf("construction and test session settings could not be verified as equivalent")
	}
	inventory, err := scratchInventory(leaseCtx, s.builder.Conn, trust)
	if err != nil || len(inventory) != 0 {
		s.uncertain = true
		return nil, fmt.Errorf("scratch namespace is occupied or inspection failed")
	}
	if trust.Resource.Engine == "mysql" {
		for _, conn := range []*pinnedScratch{s.builder, s.writer} {
			ids, err := readMySQLIdentities(leaseCtx, conn.Conn, trust)
			if err != nil || len(ids) != 0 {
				return nil, fmt.Errorf("empty MySQL identity projection could not be attested")
			}
		}
	}
	if f.journal != nil {
		key := jsonDigest(trust.Resource)
		reservation, err := f.journal.Reserve(leaseCtx, key, slot.leaseID)
		if err != nil {
			return nil, fmt.Errorf("scratch slot has an outstanding lease or quarantine record")
		}
		s.reservation = reservation
	}
	s.identity = builderID
	s.identity.Lease, s.identity.PrivilegesVerified = slot.leaseID, true
	ok = true
	return s, nil
}

func (s *nativeScratchSession) lockKey() any {
	t := s.slot.trust
	key := sha256.Sum256([]byte(t.MarkerSHA256 + ":" + t.Resource.Server + ":" + t.Resource.DatabaseID + ":" + t.Namespace))
	if t.Resource.Engine == "postgres" {
		return int64(binary.BigEndian.Uint64(key[:8]))
	}
	return fmt.Sprintf("smt-%x", key[:16])
}

func (s *nativeScratchSession) holdsLock(ctx context.Context) bool {
	var q string
	switch s.slot.trust.Resource.Engine {
	case "postgres":
		q = `SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_locks WHERE locktype='advisory' AND pid=pg_catalog.pg_backend_pid()
		   AND granted AND objsubid=1 AND classid::bigint=(($1::bigint >> 32) & 4294967295)
		   AND objid::bigint=($1::bigint & 4294967295))`
	case "mssql":
		q = `SELECT CONVERT(bit,CASE WHEN APPLOCK_MODE('public',@p1,'Session')='Exclusive' THEN 1 ELSE 0 END)`
	default:
		q = `SELECT COALESCE(IS_USED_LOCK(?)=CONNECTION_ID(),0)`
	}
	var active bool
	return s.builder.QueryRowContext(ctx, q, s.lockKey()).Scan(&active) == nil && active
}

func (f *nativeScratch) Open(ctx context.Context, req ScratchRequest) (ScratchSession, Build, error) {
	var slot *scratchSlot
	switch req.Side {
	case SourceSide:
		slot = f.source
		if req.Script != "" {
			return nil, Build{}, fmt.Errorf("source rehearsal does not accept candidate SQL")
		}
	case TargetSide:
		slot = f.target
	default:
		return nil, Build{}, fmt.Errorf("invalid scratch side")
	}
	if req.Engine != slot.trust.Resource.Engine || req.Names.Profile.Engine != req.Engine ||
		req.Names.Profile.Version != slot.trust.Version || req.SourceCatalog.Version != CatalogVersion {
		return nil, Build{}, fmt.Errorf("scratch role, version, or catalog is outside its attested scope")
	}
	admitted, err := requestScope(req)
	if err != nil {
		return nil, Build{}, err
	}
	if req.program != nil {
		return f.openProgram(ctx, slot, req, admitted)
	}
	if req.hybrid {
		return f.openHybridSource(ctx, slot, req, admitted)
	}
	script := req.Script
	if req.Side == SourceSide {
		var err error
		script, err = renderSourceCopy(req.SourceCatalog, req.Names)
		if err != nil {
			return nil, Build{}, err
		}
	}
	parsed, err := parseScratchDDL(ValidationRequest{Catalog: req.SourceCatalog, Names: req.Names, Script: script})
	if err != nil {
		return nil, Build{}, err
	}
	if req.Engine == "mysql" && !allowedMySQLProgram(parsed) {
		return nil, Build{}, fmt.Errorf("MySQL scratch requires plain tables with stable identities")
	}
	s, err := f.lease(ctx, slot)
	if err != nil {
		return nil, Build{}, err
	}
	s.catalog, s.names, s.side = cloneCatalog(req.SourceCatalog), cloneNames(req.Names), req.Side
	if build, err := s.installProgram(ctx, script, parsed); err != nil || build.Fidelity == BuildRejected {
		return s, build, err
	}
	build, err := s.readBack(ctx, req)
	return s, build, err
}

// openProgram installs a deterministic program in place of a
// grammar-checked script (decision 6 of docs/hybrid-ai-migration-plan.md).
// The program is rendered again here from the request's own catalog and
// target profile. It runs only if that render, the program the caller
// rendered and the request's Script are the same bytes and bind the same
// names, so the evidence records exactly what executed.
//
// A hybrid program is rendered again with its own fills, so every fill
// passes the fragment grammar again here, at the execution boundary, and
// its gaps, fills and provenance must match too.
func (f *nativeScratch) openProgram(ctx context.Context, slot *scratchSlot, req ScratchRequest, admitted map[hybridSite]bool) (ScratchSession, Build, error) {
	if req.Side != TargetSide {
		return nil, Build{}, fmt.Errorf("source rehearsal does not accept a deterministic program")
	}
	program, err := req.program.rerender(req.SourceCatalog, req.Names.Profile)
	if err != nil || program.target != req.Engine || program.script() != req.Script ||
		!sameProgram(program, *req.program) || !slices.Equal(program.names, req.Names.Names) {
		logging.Debug("scratch: program refused before lease (hybrid %t, render error: %v)", req.hybrid, err != nil)
		return nil, Build{}, fmt.Errorf("program does not match its catalog, names and fills")
	}
	s, err := f.lease(ctx, slot)
	if err != nil {
		return nil, Build{}, err
	}
	s.catalog, s.names, s.side = cloneCatalog(req.SourceCatalog), cloneNames(req.Names), req.Side
	s.admitted = admitted
	// Cleanup drops lease-created tables in reverse dependency order.
	s.program = parsedDDL{order: slices.Clone(program.order), createAt: map[int]string{}}
	logging.Debug("scratch: installing deterministic program, %d statements", len(program.statements))
	if build, err := s.installStatements(ctx, program.statements); err != nil || build.Fidelity == BuildRejected {
		return s, build, err
	}
	build, err := s.readBack(ctx, req)
	return s, build, err
}

// installStatements runs a deterministic program's statements in order
// through the leased builder, with the same lock check, timeouts and
// rejection classification as installProgram. A rejection cites the
// statement's index and kind, never driver text. Each created table's
// identity is recorded as soon as it exists, so a partial build can be
// retired safely. On MySQL every statement is bracketed by the attested
// identity projection (mysqlIdentityDelta), because ADD FOREIGN KEY can
// rebuild a table under a new identity.
func (s *nativeScratchSession) installStatements(ctx context.Context, statements []programStatement) (Build, error) {
	engine := s.slot.trust.Resource.Engine
	for i, statement := range statements {
		if engine == "mysql" {
			if err := s.checkMySQLProjection(ctx); err != nil {
				s.uncertain = true
				return Build{}, err
			}
		}
		var rejection string
		if err := s.executeDDL(ctx, statement.sql); err != nil {
			rejection = programRejectionCode(engine, err)
			if ctx.Err() != nil || rejection == "" {
				s.uncertain = true
				return Build{}, fmt.Errorf("candidate DDL outcome could not be confirmed")
			}
		}
		switch {
		case engine == "mysql":
			// With a rejection, mysqlIdentityDelta admits no change at all.
			if err := s.acceptMySQLStatement(ctx, statement, rejection != ""); err != nil {
				s.uncertain = true
				return Build{}, err
			}
		case rejection != "":
			// A rejection is reported only once every lease-created table is
			// confirmed to keep its identity.
			if err := s.confirmTablesUnchanged(ctx); err != nil {
				s.uncertain = true
				return Build{}, err
			}
		case statement.kind == programTable:
			identity, err := s.tableIdentity(ctx, statement.table)
			if err != nil {
				s.uncertain = true
				return Build{}, err
			}
			s.created[statement.table] = identity
		}
		if rejection != "" {
			// The session and its lease lock must have survived the error on
			// every engine, including a first statement with no table yet
			// to re-read.
			if !s.holdsLock(ctx) {
				s.uncertain = true
				return Build{}, fmt.Errorf("lease lock could not be confirmed after a rejected statement")
			}
			logging.Debug("scratch: deterministic statement %d (%s) rejected with code %s", i+1, statement.kind, rejection)
			return Build{Fidelity: BuildRejected, Statement: i + 1,
				Detail: fmt.Sprintf("statement %d (%s), database rejection code %s", i+1, statement.kind, rejection)}, nil
		}
	}
	return Build{}, nil
}

// confirmTablesUnchanged re-reads the identity of every table this lease
// created and requires it to match the record.
func (s *nativeScratchSession) confirmTablesUnchanged(ctx context.Context) error {
	for _, table := range slices.Sorted(maps.Keys(s.created)) {
		identity, err := s.tableIdentity(ctx, table)
		if err != nil || identity != s.created[table] {
			return fmt.Errorf("lease-created tables could not be confirmed after a rejected statement")
		}
	}
	return nil
}

// checkMySQLProjection requires the attested identity projection to equal
// the lease's record before a statement runs.
func (s *nativeScratchSession) checkMySQLProjection(ctx context.Context) error {
	step, cancel := context.WithTimeout(ctx, scratchStatementTimeout)
	defer cancel()
	ids, err := readMySQLIdentities(step, s.builder.Conn, s.slot.trust)
	if err != nil || !maps.Equal(ids, s.created) {
		return fmt.Errorf("InnoDB identities changed outside the lease")
	}
	s.noteMySQLIdentities(ids)
	return nil
}

// acceptMySQLStatement reads the projection after a statement and applies
// mysqlIdentityDelta. A table whose identity changed must still be a plain
// InnoDB base table.
func (s *nativeScratchSession) acceptMySQLStatement(ctx context.Context, statement programStatement, rejected bool) error {
	step, cancel := context.WithTimeout(ctx, scratchStatementTimeout)
	defer cancel()
	trust := s.slot.trust
	ids, err := readMySQLIdentities(step, s.builder.Conn, trust)
	if err != nil {
		return fmt.Errorf("InnoDB identities could not be read after a statement")
	}
	next, err := mysqlIdentityDelta(s.created, ids, statement.table, statement.kind == programTable, rejected, s.seen)
	if err != nil {
		return err
	}
	if id, ok := next[statement.table]; ok && id != s.created[statement.table] && !verifyMySQLPlainTable(step, s.builder.Conn, trust, statement.table) {
		return fmt.Errorf("lease-created InnoDB table could not be identified")
	}
	s.noteMySQLIdentities(ids)
	s.created = next
	return nil
}

// noteMySQLIdentities records every identity this lease has observed,
// including the administrator's sentinel, so a reused identity is never
// mistaken for a fresh one.
func (s *nativeScratchSession) noteMySQLIdentities(ids map[string]string) {
	if s.seen == nil {
		s.seen = map[string]bool{s.slot.trust.MySQLIdentity.SentinelID: true}
	}
	for _, id := range ids {
		s.seen[id] = true
	}
}

// readBack reads the leased namespace's catalog and compares it with the
// source catalog under the request's names.
func (s *nativeScratchSession) readBack(ctx context.Context, req ScratchRequest) (Build, error) {
	readCtx, cancel := s.operationContext(ctx)
	defer cancel()
	metadata := NativeCatalog{Query: s.builder.Conn, Engine: req.Engine, VisibilityAttested: true}
	if req.Engine == "mysql" {
		if _, err := s.builder.ExecContext(readCtx, freshMySQLStats); err != nil {
			return Build{}, fmt.Errorf("could not request current MySQL catalog statistics")
		}
	}
	readback, err := (ScopedCatalog{Metadata: metadata, Schema: s.slot.trust.Namespace, Provenance: "scratch_readback"}).ReadCatalog(readCtx)
	if err != nil {
		return Build{}, fmt.Errorf("scratch catalog read-back failed")
	}
	s.readbackCatalog = readback
	return compareScratchCatalog(req.SourceCatalog, readback, req.Names, req.Side == TargetSide && req.SourceCatalog.Engine != req.Engine, s.admitted)
}

// installProgram executes only spans produced by a complete grammar pass.
// Track each created table immediately so partial builds can be retired safely.
func (s *nativeScratchSession) installProgram(ctx context.Context, script string, parsed parsedDDL) (Build, error) {
	s.program = parsed
	for i, span := range parsed.spans {
		if err := s.executeDDL(ctx, script[span.Start:span.End]); err != nil {
			if code := schemaRejectionCode(s.slot.trust.Resource.Engine, err); ctx.Err() == nil && code != "" {
				return Build{Fidelity: BuildRejected, Detail: fmt.Sprintf("statement %d, byte %d, database rejection code %s", i+1, span.Start, code)}, nil
			}
			s.uncertain = true
			return Build{}, fmt.Errorf("candidate DDL outcome could not be confirmed")
		}
		if table := parsed.createAt[i]; table != "" {
			identity, err := s.tableIdentity(ctx, table)
			if err != nil {
				s.uncertain = true
				return Build{}, err
			}
			s.created[table] = identity
		}
	}
	return Build{}, nil
}

func (s *nativeScratchSession) operationContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithDeadline(ctx, minTime(s.expires, time.Now().Add(scratchStatementTimeout)))
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

func (s *nativeScratchSession) executeDDL(ctx context.Context, statement string) error {
	step, cancel := s.operationContext(ctx)
	defer cancel()
	if !s.holdsLock(step) {
		return fmt.Errorf("scratch advisory lease is no longer held")
	}
	_, err := s.builder.ExecContext(step, statement)
	return err
}

func (s *nativeScratchSession) tableIdentity(ctx context.Context, table string) (string, error) {
	step, cancel := context.WithTimeout(ctx, scratchStatementTimeout)
	defer cancel()
	trust := s.slot.trust
	var q string
	switch trust.Resource.Engine {
	case "mysql":
		ids, err := readMySQLIdentities(step, s.builder.Conn, trust)
		if err != nil || ids[table] == "" || !verifyMySQLPlainTable(step, s.builder.Conn, trust, table) {
			return "", fmt.Errorf("lease-created InnoDB table could not be identified")
		}
		return ids[table], nil
	case "postgres":
		q = `SELECT c.oid::text FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
			WHERE n.nspname=$1 AND c.relname=$2 AND c.relkind='r' AND pg_catalog.pg_get_userbyid(c.relowner)=CURRENT_USER`
	case "mssql":
		q = `SELECT CONVERT(varchar(24),t.object_id) FROM sys.tables t JOIN sys.schemas s ON s.schema_id=t.schema_id WHERE s.name=@p1 AND t.name=@p2 AND COALESCE(t.principal_id,s.principal_id)=USER_ID()`
	default:
		return "", fmt.Errorf("replacement-proof cleanup is unavailable for this engine")
	}
	var answer string
	if err := s.builder.QueryRowContext(step, q, s.slot.trust.Namespace, table).Scan(&answer); err != nil || answer == "" {
		return "", fmt.Errorf("lease-created table could not be identified in scratch catalog")
	}
	return answer, nil
}

func closeScratchConnections(closeFns ...func() error) error {
	var err error
	for _, closeConn := range closeFns {
		err = errors.Join(err, closeConn())
	}
	return err
}

func (s *nativeScratchSession) Close(ctx context.Context) error {
	if s.closed {
		return s.closeErr
	}
	s.closed = true
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), scratchStatementTimeout)
	defer cancel()
	defer func() {
		s.slot.mu.Lock()
		defer s.slot.mu.Unlock()
		s.slot.quarantined = s.slot.quarantined || s.uncertain
		s.slot.inUse = false
	}()
	mysql := s.slot.trust.Resource.Engine == "mysql"
	if !mysql && s.writer != nil && s.writer.close() != nil {
		s.uncertain = true
	}
	if s.builder != nil {
		if s.locked {
			if !s.holdsLock(cleanup) {
				s.uncertain = true
			} else {
				s.releaseObjects(cleanup)
			}
		}
		if s.builder.close() != nil {
			s.uncertain = true
		}
	}
	if mysql && s.writer != nil && s.writer.close() != nil {
		s.uncertain = true
	}
	if s.reservation != nil {
		if err := s.reservation.Complete(cleanup, !s.uncertain); err != nil {
			s.uncertain = true
		}
	}
	if s.uncertain {
		s.closeErr = fmt.Errorf("scratch cleanup unconfirmed; slot quarantined")
	}
	return s.closeErr
}

func (s *nativeScratchSession) releaseObjects(ctx context.Context) {
	trust := s.slot.trust
	if _, err := verifyScratchIdentity(ctx, s.builder.Conn, trust, true, true, s.denied); err != nil {
		s.uncertain = true
		return
	}
	mysql := trust.Resource.Engine == "mysql"
	if mysql && len(s.created) > 0 {
		if s.uncertain || verifyScratchPrivileges(ctx, s.builder.Conn, trust, true) != nil {
			s.uncertain = true
			return
		}
		unlockTables, err := s.lockMySQLTables(ctx)
		if err != nil {
			s.uncertain = true
			return
		}
		defer unlockTables()
		if !s.verifyMySQLLockedTables(ctx) {
			s.uncertain = true
			return
		}
		s.dropLeaseTables(ctx, true)
		unlockTables()
	} else {
		s.dropLeaseTables(ctx, false)
	}
	inventory, err := scratchInventory(ctx, s.builder.Conn, trust)
	if err != nil || len(inventory) != 0 {
		s.uncertain = true
	}
	var unlocked bool
	if err := s.builder.QueryRowContext(ctx, scratchDialectSQL(trust).unlock, s.lockKey()).Scan(&unlocked); err != nil || !unlocked {
		s.uncertain = true
	}
}

func (s *nativeScratchSession) dropLeaseTables(ctx context.Context, mysqlLocked bool) {
	trust := s.slot.trust
	// Drop only objects whose post-CREATE identity was captured by this
	// lease. A different or unknown identity is quarantined, never dropped.
	for i := len(s.program.order) - 1; i >= 0; i-- {
		table := s.program.order[i]
		expected, ok := s.created[table]
		if !ok {
			continue
		}
		verified := s.holdsLock(ctx)
		if verified && !mysqlLocked {
			actual, err := s.tableIdentity(ctx, table)
			verified = err == nil && actual == expected
		}
		if !verified {
			s.uncertain = true
			continue
		}
		ddl := "DROP TABLE " + dialectFor(trust.Resource.Engine).QualifyTable(trust.Namespace, table)
		if _, err := s.builder.ExecContext(ctx, ddl); err != nil {
			s.uncertain = true
		}
	}
}

// requestScope checks a request's catalog against its mode. Outside hybrid
// mode the catalog must hold no findings, as before. In hybrid mode it must
// pass hybridAdmission, whose sites are returned, and a target program
// must be a composed hybrid program; a hybrid program never runs under a
// non-hybrid request.
func requestScope(req ScratchRequest) (map[hybridSite]bool, error) {
	if req.program != nil && req.program.hybrid != req.hybrid {
		return nil, fmt.Errorf("program and request disagree on hybrid mode")
	}
	if !req.hybrid {
		if len(req.SourceCatalog.Gaps) != 0 || len(assessFacts(req.SourceCatalog)) != 0 {
			return nil, fmt.Errorf("scratch role, version, or catalog is outside its attested scope")
		}
		return nil, nil
	}
	if req.Side == TargetSide && req.program == nil {
		return nil, fmt.Errorf("hybrid target rehearsal requires a hybrid program")
	}
	admitted, err := hybridAdmission(req.SourceCatalog)
	if err != nil {
		return nil, fmt.Errorf("catalog is outside the hybrid scope: %w", err)
	}
	return admitted, nil
}

// openHybridSource installs the reference source copy of a hybrid
// rehearsal. The copy places each admitted source expression verbatim
// inside SMT's own DEFAULT (...) or CHECK (...), which the whole-script
// grammar does not parse, so the copy runs as SMT-rendered statements, like
// a deterministic program. Every expression passed the fragment grammar in
// hybridAdmission, and every statement passes the program's lexical scan
// before the lease.
func (f *nativeScratch) openHybridSource(ctx context.Context, slot *scratchSlot, req ScratchRequest, admitted map[hybridSite]bool) (ScratchSession, Build, error) {
	if req.Side != SourceSide || req.Engine != req.SourceCatalog.Engine {
		return nil, Build{}, fmt.Errorf("hybrid source copy runs only on the source side")
	}
	// The admitted expressions sit verbatim in the copy and so use the
	// catalog's own column names: the source names must be the identity
	// map FreezeNames gives without replacements.
	identity, err := FreezeNames(req.SourceCatalog, req.Names.Profile, nil)
	if err != nil || !slices.Equal(identity.Names, req.Names.Names) {
		return nil, Build{}, fmt.Errorf("hybrid source copy requires the catalog's own names")
	}
	statements, order, err := renderSourceStatements(req.SourceCatalog, req.Names, true)
	if err != nil {
		return nil, Build{}, err
	}
	for i, statement := range statements {
		if err := scanProgramText(req.Engine, statement.sql); err != nil {
			return nil, Build{}, fmt.Errorf("source copy statement %d: %w", i+1, err)
		}
		// The first parenthesis opens the statement's body, which must
		// close on its last byte: nothing may follow the body.
		end, err := matchProgramParen(req.Engine, statement.sql, strings.IndexByte(statement.sql, '('))
		if err != nil {
			return nil, Build{}, fmt.Errorf("source copy statement %d: %w", i+1, err)
		}
		if end != len(statement.sql)-1 {
			return nil, Build{}, fmt.Errorf("source copy statement %d: text follows its body", i+1)
		}
	}
	s, err := f.lease(ctx, slot)
	if err != nil {
		return nil, Build{}, err
	}
	s.catalog, s.names, s.side = cloneCatalog(req.SourceCatalog), cloneNames(req.Names), req.Side
	s.admitted = admitted
	s.program = parsedDDL{order: order, createAt: map[int]string{}}
	logging.Debug("scratch: installing hybrid source copy, %d statements, %d gap sites", len(statements), len(admitted))
	if build, err := s.installStatements(ctx, statements); err != nil || build.Fidelity == BuildRejected {
		return s, build, err
	}
	build, err := s.readBack(ctx, req)
	return s, build, err
}
