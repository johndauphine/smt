package migration

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	gomysql "github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
	gomssql "github.com/microsoft/go-mssqldb"
)

type nativeRejection struct {
	code, object, detail string
	category             RejectionCategory
	// SQL Server 547 names a constraint but shares a number across FK/check.
	constraintOnly bool
}

func schemaRejectionCode(engine string, err error) string {
	switch engine {
	case "postgres":
		var native *pgconn.PgError
		if errors.As(err, &native) && slices.Contains([]string{"42601", "42804", "42P16", "42704", "42830", "42P07", "22003"}, native.Code) {
			return native.Code
		}
	case "mysql":
		var native *gomysql.MySQLError
		if errors.As(err, &native) && slices.Contains([]uint16{1005, 1064, 1067, 1068, 1071, 1072, 1075, 1822, 3823}, native.Number) {
			return strconv.Itoa(int(native.Number))
		}
	case "mssql":
		number, _, ok := mssqlError(err)
		if ok && slices.Contains([]int32{102, 156, 1750, 1767, 1776, 1785, 2714, 8115}, number) {
			return strconv.Itoa(int(number))
		}
	}
	return ""
}

// programRejectionCode classifies a server error from one deterministic
// program statement. The renderer's real output can meet any statement-level
// refusal (a duplicate name, an operator the target lacks, a foreign key the
// engine will not build), not only the grammar path's short list. Each of
// these engines applies a single DDL statement atomically in autocommit
// mode, so a statement-level error leaves no partial object; the caller
// still confirms the lease's tables are unchanged before it reports a
// rejection. Errors that can mean the session itself was lost, cancelled
// or shut down return "", and the caller treats the outcome as uncertain.
// So do lock timeouts, deadlocks and serialization failures: the labs use
// short lock waits, and contention is the lab's condition, not a verdict on
// the candidate, so it must not be reported as the renderer's failure.
func programRejectionCode(engine string, err error) string {
	switch engine {
	case "postgres":
		var native *pgconn.PgError
		// Classes 08 connection, 25 transaction state (including the
		// session-ending transaction timeout), 40 rollback (deadlock,
		// serialization), 53 resources, 55 object state (lock not
		// available), 57 operator intervention (cancel, shutdown),
		// 58 system, XX internal and F0 configuration.
		if errors.As(err, &native) && len(native.Code) == 5 &&
			!slices.Contains([]string{"08", "25", "40", "53", "55", "57", "58", "XX", "F0"}, native.Code[:2]) {
			return native.Code
		}
	case "mysql":
		var native *gomysql.MySQLError
		// 1053 server shutdown, 1205 lock wait timeout, 1213 deadlock,
		// 1317 query interrupted, 3024 execution time exceeded; client-side
		// connection failures are not MySQLError.
		if errors.As(err, &native) && !slices.Contains([]uint16{1053, 1205, 1213, 1317, 3024}, native.Number) {
			return strconv.Itoa(int(native.Number))
		}
	case "mssql":
		var value gomssql.Error
		var pointer *gomssql.Error
		if errors.As(err, &pointer) && pointer != nil {
			value = *pointer
		} else if !errors.As(err, &value) {
			return ""
		}
		// Severity 17 and above reports resource or fatal errors that can
		// end the connection; 16 and below are statement-level, except
		// 1205 deadlock victim and 1222 lock request timeout.
		if value.Number != 0 && value.Class <= 16 && value.Number != 1205 && value.Number != 1222 {
			return strconv.Itoa(int(value.Number))
		}
	}
	return ""
}

func mssqlError(err error) (int32, string, bool) {
	var value gomssql.Error
	if errors.As(err, &value) {
		return value.Number, value.Message, true
	}
	var pointer *gomssql.Error
	if errors.As(err, &pointer) {
		return pointer.Number, pointer.Message, true
	}
	return 0, "", false
}

func classifyScratchError(engine string, err error) (nativeRejection, bool) {
	var r nativeRejection
	switch engine {
	case "postgres":
		var native *pgconn.PgError
		if !errors.As(err, &native) {
			return r, false
		}
		r.code = native.Code
		r.object = native.ConstraintName
		if r.object == "" {
			r.object = native.ColumnName
		}
		switch native.Code {
		case "23502":
			r.category = RejectNull
		case "23503":
			r.category = RejectForeignKey
		case "23505":
			r.category = RejectUnique
		case "23514":
			r.category = RejectCheck
		case "22003":
			r.category = RejectRange
		case "428C9":
			r.category = RejectIdentity
		default:
			return r, false
		}
		if native.TableName != "" {
			r.detail = native.TableName
		}
	case "mysql":
		var native *gomysql.MySQLError
		if !errors.As(err, &native) {
			return r, false
		}
		r.code, r.detail = strconv.Itoa(int(native.Number)), native.Message
		switch native.Number {
		case 1048:
			r.category = RejectNull
		case 1062:
			r.category = RejectUnique
		case 1264:
			r.category = RejectRange
		case 1216, 1217:
			if string(native.SQLState[:]) != "23000" {
				return r, false
			}
			r.category = RejectForeignKey
		case 1451, 1452:
			r.category = RejectForeignKey
		case 3819:
			r.category = RejectCheck
		default:
			return r, false
		}
	case "mssql":
		number, message, ok := mssqlError(err)
		if !ok {
			return r, false
		}
		r.code, r.detail = strconv.Itoa(int(number)), message
		switch number {
		case 515:
			r.category = RejectNull
		case 544, 8102:
			r.category = RejectIdentity
		case 547:
			r.constraintOnly = true
		case 2601, 2627:
			r.category = RejectUnique
		case 220, 8115:
			r.category = RejectRange
		default:
			return r, false
		}
	default:
		return r, false
	}
	return r, true
}

func (s *nativeScratchSession) Observe(ctx context.Context, test FrozenCase) ([]StepObservation, error) {
	if s.closed || s.used || s.writer == nil || s.uncertain {
		return nil, fmt.Errorf("scratch session cannot be observed more than once")
	}
	s.used = true
	// Recompile trusted actions and require agreement with frozen evidence.
	// A caller cannot inject SQL by constructing CompiledStep or altering a
	// previously validated candidate.
	scope := []Operation{Insert, Update, Delete}
	if connected(test.Case) && test.Case.ID == connectedInsertID {
		scope = []Operation{Insert}
	}
	if !caseIDPattern.MatchString(test.Case.ID) || !validProgram(test.Case, s.catalog, scope, true) ||
		test.Digest != jsonDigest(test.Case.Steps) || test.Actions.Version != CompilerVersion ||
		pairActions(test.Actions.Source, test.Actions.Target).Digest != test.Actions.Digest {
		return nil, fmt.Errorf("frozen scratch action evidence is invalid")
	}
	expected, err := compileFor(test.Case, s.names, s.catalog)
	if err != nil {
		return nil, err
	}
	steps := test.Actions.Source
	if s.side == TargetSide {
		steps = test.Actions.Target
	}
	if jsonDigest(expected) != jsonDigest(steps) {
		return nil, fmt.Errorf("compiled scratch actions do not match the frozen program")
	}
	checkCtx, cancel := s.operationContext(ctx)
	if !s.holdsLock(checkCtx) {
		cancel()
		return nil, fmt.Errorf("scratch lock is unavailable before test actions")
	}
	if _, err := verifyScratchIdentity(checkCtx, s.writer.Conn, s.slot.trust, false, true, s.denied); err != nil {
		cancel()
		return nil, err
	}
	if err := verifyScratchPrivileges(checkCtx, s.writer.Conn, s.slot.trust, false); err != nil {
		cancel()
		return nil, err
	}
	cancel()
	clocks := connectedClocks(s.catalog, test.Case)
	before, err := s.snapshotFor(ctx, clocks)
	if err != nil {
		return nil, err
	}
	for _, t := range before {
		if len(t.Rows) != 0 {
			s.uncertain = true
			return nil, fmt.Errorf("scratch observations did not begin empty")
		}
	}
	inserted := make(map[int]map[string]Value)
	var out []StepObservation
	for i, step := range expected {
		args, err := scratchArguments(step.Params, inserted)
		if err != nil {
			return out, nil // missing reference evidence cannot score
		}
		stepCtx, cancel := s.operationContext(ctx)
		result, execErr := s.writer.ExecContext(stepCtx, step.SQL, args...)
		var warnings []ScratchWarning
		if s.names.Profile.Engine == "mysql" && stepCtx.Err() == nil {
			warnings, err = s.mysqlWarnings(stepCtx)
		}
		cancel()
		if err != nil {
			return out, err
		}
		ob := StepObservation{Step: i + 1, Kind: Accepted, Warnings: warnings}
		action := test.Case.Steps[i]
		if execErr != nil {
			native, known := classifyScratchError(s.names.Profile.Engine, execErr)
			if ctx.Err() != nil {
				return out, ctx.Err()
			}
			if !known {
				return out, fmt.Errorf("scratch action failed without an attributable semantic outcome")
			}
			amount := int64(0)
			ob.Kind, ob.Affected, ob.NativeCode = Rejected, &amount, native.code
			ob.Reason = s.logicalReason(action, native)
			if ob.Reason == nil && native.category == RejectRange && native.object == "" {
				probeCtx, stop := s.operationContext(ctx)
				ob.Reason, err = s.rangeReason(test.Case.Steps[:i+1], step.Params, args, native, func(q string, params ...any) error {
					var discarded any
					return s.writer.QueryRowContext(probeCtx, q, params...).Scan(&discarded)
				})
				stop()
				if err != nil {
					return out, err
				}
			}
		} else {
			affected, err := result.RowsAffected()
			if err == nil {
				ob.Affected = &affected
			}
		}
		after, err := s.snapshotFor(ctx, clocks)
		if err != nil {
			return out, err
		}
		ob.Tables = after
		out = append(out, ob)
		if ob.Kind == Rejected && !nullProbe(test.Case, i) {
			break
		}
		if action.Op == Insert && ob.Affected != nil && *ob.Affected == 1 {
			if row, ok := oneInserted(before, after, action.Table); ok {
				inserted[i+1] = row
			}
		}
		before = after
	}
	return out, nil
}

func scratchArguments(params []Parameter, inserted map[int]map[string]Value) ([]any, error) {
	args := make([]any, 0, len(params))
	for _, param := range params {
		if param.Value.Kind == Reference {
			row := inserted[param.Producer]
			value, ok := row[param.Value.Column]
			if !ok || value.Kind == Null {
				return nil, fmt.Errorf("reference lacks an exact typed observation")
			}
			if value.Kind == Number {
				value.Kind = Int64
			}
			param.Value = value
		}
		n, err := nativeValue(param.Value)
		if err != nil {
			return nil, err
		}
		args = append(args, n)
	}
	return args, nil
}

func oneInserted(before, after []TableSnapshot, table string) (map[string]Value, bool) {
	rows := func(tables []TableSnapshot) []map[string]Value {
		for _, t := range tables {
			if t.Table == table {
				return t.Rows
			}
		}
		return nil
	}
	prior, next := rows(before), rows(after)
	if len(next) != len(prior)+1 {
		return nil, false
	}
	counts := make(map[string]int)
	for _, row := range prior {
		counts[jsonDigest(row)]++
	}
	var added map[string]Value
	for _, row := range next {
		h := jsonDigest(row)
		if counts[h] > 0 {
			counts[h]--
			continue
		}
		if added != nil {
			return nil, false
		}
		added = row
	}
	return maps.Clone(added), added != nil
}

func (s *nativeScratchSession) snapshot(ctx context.Context) ([]TableSnapshot, error) {
	return s.snapshotFor(ctx, nil)
}

func (s *nativeScratchSession) snapshotFor(ctx context.Context, exact map[[2]string]bool) ([]TableSnapshot, error) {
	out := make([]TableSnapshot, 0, len(s.catalog.Tables))
	d := dialectFor(s.names.Profile.Engine)
	for _, table := range s.catalog.Tables {
		var cols []string
		var kinds []ValueKind
		for _, logical := range table.Columns {
			col, ok := s.names.lookup("column", table.Name, logical)
			if !ok {
				return nil, fmt.Errorf("scratch snapshot column binding is missing")
			}
			fact, _ := columnFact(table, logical)
			shape, _ := columnTypedShape(s.catalog.Engine, fact)
			projection := d.QuoteIdentifier(col)
			if columnClockDefault(s.catalog.Engine, fact) && !exact[[2]string{table.Name, logical}] {
				// A clock default differs between runs and engines: compare
				// only whether a value is present (see clockMask).
				projection = "CASE WHEN " + projection + " IS NULL THEN NULL ELSE " + clockMask(shape.kind) + " END"
				cols = append(cols, projection)
				kinds = append(kinds, shape.kind)
				continue
			}
			switch shape.kind {
			case Number:
				if s.names.Profile.Engine == "mssql" && (shape.special == "money" || shape.special == "smallmoney") {
					// SQL Server style 2 preserves all four decimal places.
					projection = "CONVERT(varchar(32), " + projection + ", 2)"
				}
			case Text:
				if shape.special != "" && s.names.Profile.Engine == "postgres" {
					projection = "CAST(" + projection + " AS pg_catalog.text)"
				} else if shape.special == "uuid" && s.names.Profile.Engine == "mssql" {
					projection = "LOWER(CONVERT(char(36), " + projection + "))"
				}
			case Boolean:
				// Read a boolean by value. Any other integer a MySQL
				// tinyint(1) holds reads as itself and fails the lexical
				// check, so it cannot pass for true.
				switch s.names.Profile.Engine {
				case "postgres":
					projection = "CASE WHEN " + projection + " THEN 'true' WHEN NOT " + projection + " THEN 'false' END"
				case "mssql":
					// bit holds only 0 and 1. A CHAR branch would pad
					// 'true' to the CASE's widest type.
					projection = "CASE " + projection + " WHEN 1 THEN 'true' WHEN 0 THEN 'false' END"
				default:
					projection = "CASE " + projection + " WHEN 1 THEN 'true' WHEN 0 THEN 'false' ELSE CAST(" + projection + " AS CHAR) END"
				}
			case OffsetTimestamp:
				// Read the instant as UTC wall-clock time; typedObservation
				// marks it "Z".
				switch s.names.Profile.Engine {
				case "mysql":
					projection = "CAST(" + projection + " AS CHAR)"
				case "postgres":
					projection = "CAST((" + projection + " AT TIME ZONE 'UTC') AS pg_catalog.text)"
				case "mssql":
					projection = "CONVERT(varchar(33), CAST(SWITCHOFFSET(" + projection + ", '+00:00') AS datetime2(7)), 126)"
				}
			case Date, Time, LocalTimestamp:
				switch s.names.Profile.Engine {
				case "postgres":
					projection = "CAST(" + projection + " AS pg_catalog.text)"
				case "mssql":
					projection = "CONVERT(varchar(33), " + projection + ", 126)"
				case "mysql":
					projection = "CAST(" + projection + " AS CHAR)"
				}
			}
			cols = append(cols, projection)
			kinds = append(kinds, shape.kind)
		}
		name, ok := s.names.lookup("table", table.Name, table.Name)
		if !ok {
			return nil, fmt.Errorf("scratch snapshot table binding is missing")
		}
		projection := strings.Join(cols, ", ")
		base := d.QualifyTable(s.slot.trust.Namespace, name)
		query := "SELECT " + projection + " FROM " + base + " LIMIT 257"
		if s.names.Profile.Engine == "mssql" {
			query = "SELECT TOP (257) " + projection + " FROM " + base
		}
		rows, err := s.snapshotTable(ctx, query, table.Columns, kinds)
		if err != nil {
			return nil, err
		}
		if s.names.Profile.sharedProjection() && s.names.Profile.Engine == "mysql" {
			for _, f := range table.ColumnFacts {
				shape, _ := columnTypedShape(s.catalog.Engine, f)
				if shape.special != "text[]" && shape.special != "bigint[]" {
					continue
				}
				for _, row := range rows {
					v := row[f.Name]
					if v.Kind == Null {
						continue
					}
					text, ok := sharedArrayObservation(shape.special, v.Text)
					if !ok {
						return nil, fmt.Errorf("scratch array evidence outside the shared domain")
					}
					v.Text = text
					row[f.Name] = v
				}
			}
		}
		out = append(out, TableSnapshot{Table: table.Name, Rows: rows})
	}
	return out, nil
}

func (s *nativeScratchSession) snapshotTable(ctx context.Context, query string, columns []string, kinds []ValueKind) ([]map[string]Value, error) {
	ctx, cancel := s.operationContext(ctx)
	defer cancel()
	rows, err := s.writer.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("scratch observation query failed")
	}
	defer rows.Close()
	raw := make([]any, len(columns))
	dest := make([]any, len(raw))
	for i := range raw {
		dest[i] = &raw[i]
	}
	out := make([]map[string]Value, 0)
	for rows.Next() {
		if len(out) >= 256 || rows.Scan(dest...) != nil {
			return nil, fmt.Errorf("scratch row evidence is incomplete or exceeds the bound")
		}
		row := make(map[string]Value, len(columns))
		for i, col := range columns {
			if raw[i] == nil {
				row[col] = Value{Kind: Null}
				continue
			}
			if kinds[i] != "" {
				value, ok := typedObservation(kinds[i], raw[i])
				if !ok {
					return nil, fmt.Errorf("scratch driver returned unverified typed evidence")
				}
				row[col] = value
				continue
			}
			var value string
			switch v := raw[i].(type) {
			case int64:
				value = strconv.FormatInt(v, 10)
			case uint64:
				value = strconv.FormatUint(v, 10)
			case []byte:
				value = string(v)
			case string:
				value = v
			default:
				return nil, fmt.Errorf("scratch driver returned an unverified numeric wire type")
			}
			if !validNumber(value) {
				return nil, fmt.Errorf("scratch driver returned a non-exact numeric value")
			}
			row[col] = Value{Kind: Number, Text: canonicalNumber(value)}
		}
		out = append(out, row)
	}
	if rows.Err() != nil {
		return nil, fmt.Errorf("scratch row stream ended without confirmation")
	}
	return out, nil
}

func (s *nativeScratchSession) mysqlWarnings(ctx context.Context) ([]ScratchWarning, error) {
	rows, err := s.writer.QueryContext(ctx, "SHOW WARNINGS LIMIT 33")
	if err != nil {
		return nil, fmt.Errorf("MySQL warnings could not be observed")
	}
	defer rows.Close()
	var out []ScratchWarning
	for rows.Next() {
		var level, message string
		var code int
		if len(out) >= 32 || rows.Scan(&level, &code, &message) != nil || !slices.Contains([]string{"Note", "Warning", "Error"}, level) {
			return nil, fmt.Errorf("MySQL warning evidence was invalid or exceeded the bound")
		}
		out = append(out, ScratchWarning{level, strconv.Itoa(code)})
	}
	if rows.Err() != nil {
		return nil, fmt.Errorf("MySQL warning evidence was incomplete")
	}
	return out, nil
}

func (s *nativeScratchSession) logicalReason(a Action, r nativeRejection) *Reason {
	if s.names.Profile.Engine == "mysql" && r.category == RejectForeignKey && (r.code == "1216" || r.code == "1217") {
		return s.mySQLRestrictedForeignKey(a, r.code)
	}
	var found []Reason
	columnCategory := r.category == RejectNull || r.category == RejectRange || r.category == RejectIdentity
	for _, table := range s.readbackCatalog.Tables {
		logicalTable, bound := s.logicalTable(table.Name)
		if !bound {
			continue
		}
		if columnCategory {
			if logicalTable != a.Table {
				continue
			}
			for _, col := range table.ColumnFacts {
				logical, ok := s.logicalName("column", logicalTable, col.Name)
				if !ok {
					continue
				}
				hit := matchesNativeObject(table.Name, col.Name, r, true)
				if r.category == RejectIdentity && col.Identity != nil && r.object == "" {
					_, hit = a.Values[logical]
				}
				if hit {
					found = append(found, Reason{r.category, logicalTable, logical})
				}
			}
			continue
		}
		for _, obj := range table.Objects {
			kind := "constraint"
			var category RejectionCategory
			switch obj.Kind {
			case CheckObject:
				category = RejectCheck
			case PrimaryObject, UniqueObject:
				category = RejectUnique
			case UniqueIndexObject:
				category, kind = RejectUnique, "index"
			case ForeignObject:
				category = RejectForeignKey
			default:
				continue
			}
			if !r.constraintOnly && category != r.category || r.constraintOnly && category != RejectCheck && category != RejectForeignKey {
				continue
			}
			if s.names.Profile.Engine == "postgres" && r.detail != "" && r.detail != table.Name {
				continue
			}
			logical, ok := s.logicalName(kind, logicalTable, obj.Name)
			if !ok && (obj.Kind == UniqueObject || obj.Kind == UniqueIndexObject) {
				// The owner's unique equivalence (see comparisonShape): the
				// renderer writes a unique constraint as a unique index of
				// the same name, so its binding may be of the other kind.
				other := map[string]string{"constraint": "index", "index": "constraint"}[kind]
				logical, ok = s.logicalName(other, logicalTable, obj.Name)
			}
			if ok && matchesNativeObject(table.Name, obj.Name, r, false) {
				found = append(found, Reason{category, logicalTable, logical})
			}
		}
	}
	if len(found) == 1 {
		return &found[0]
	}
	return nil
}

// Restricted MySQL writers can receive FK errors with redacted constraint
// names. An INSERT can only violate an outgoing key. For UPDATE also require
// a direct assignment to that key and no incoming relationship, so there is
// no path to a secondary constraint failure. A DELETE with exactly one
// incoming restrictive key cannot cascade.
func (s *nativeScratchSession) mySQLRestrictedForeignKey(a Action, code string) *Reason {
	update := a.Op == Update && len(a.Where) > 0
	child := code == "1216" && (a.Op == Insert || update)
	parent := code == "1217" && a.Op == Delete
	if (!child && !parent) || len(s.readbackCatalog.Gaps) != 0 {
		return nil
	}
	physical, ok := s.names.lookup("table", a.Table, a.Table)
	if !ok {
		return nil
	}
	var found *Reason
	for _, table := range s.readbackCatalog.Tables {
		for _, obj := range table.Objects {
			if obj.Kind != ForeignObject {
				continue
			}
			if update && obj.RefTable == physical {
				return nil
			}
			if !(child && table.Name == physical || parent && obj.RefTable == physical) {
				continue
			}
			if found != nil || !obj.Enabled || !obj.Trusted || obj.Deferrable || obj.RefSchema != s.readbackCatalog.Profile.Namespace ||
				(parent && obj.OnDelete != "RESTRICT" && obj.OnDelete != "NO ACTION") {
				return nil
			}
			logicalTable, tableBound := s.logicalTable(table.Name)
			logicalKey, keyBound := s.logicalName("constraint", logicalTable, obj.Name)
			if !tableBound || !keyBound {
				return nil
			}
			if update && !slices.ContainsFunc(obj.Columns, func(column string) bool {
				logical, ok := s.logicalName("column", logicalTable, column)
				_, written := a.Values[logical]
				return ok && written
			}) {
				return nil
			}
			found = &Reason{RejectForeignKey, logicalTable, logicalKey}
		}
	}
	return found
}

func (s *nativeScratchSession) logicalTable(physical string) (string, bool) {
	for _, binding := range s.names.Names {
		if binding.Kind == "table" && binding.Physical == physical {
			return binding.Logical, true
		}
	}
	return "", false
}

func (s *nativeScratchSession) logicalName(kind, table, physical string) (string, bool) {
	for _, binding := range s.names.Names {
		if binding.Kind == kind && binding.Table == table && binding.Physical == physical {
			return binding.Logical, true
		}
	}
	return "", false
}

func matchesNativeObject(table, name string, r nativeRejection, column bool) bool {
	if name == "" {
		return false
	}
	if r.object != "" {
		return name == r.object
	}
	if len(r.detail) > 4096 {
		return false
	}
	// Drivers without structured names must identify the object in a
	// driver-specific quoted label. Do not search arbitrary quoted values.
	labels := []string{"constraint ", "unique index ", "for key "}
	if column {
		labels = []string{"column "}
	}
	folded := []byte(r.detail)
	for i, c := range folded {
		if c >= 'A' && c <= 'Z' {
			folded[i] = c + 'a' - 'A'
		}
	}
	lower := string(folded)
	for _, label := range labels {
		offset := strings.Index(lower, label)
		if offset < 0 {
			continue
		}
		value := r.detail[offset+len(label):]
		for _, quote := range []string{"'", "`", string(byte(34))} {
			if !strings.Contains(name, quote) && (strings.HasPrefix(value, quote+name+quote) ||
				(label == "for key " && strings.HasPrefix(value, quote+table+"."+name+quote))) {
				return true
			}
		}
	}
	return false
}

func typedObservation(kind ValueKind, raw any) (Value, bool) {
	if kind == Number {
		return observedNativeNumber(raw)
	}
	var text string
	switch v := raw.(type) {
	case []byte:
		if kind == Bytes {
			text = hex.EncodeToString(v)
		} else {
			text = string(v)
		}
	case string:
		if kind == Bytes {
			return Value{}, false
		}
		text = v
	default:
		return Value{}, false
	}
	if (kind == LocalTimestamp || kind == OffsetTimestamp) && len(text) > 10 && text[10] == ' ' {
		text = text[:10] + "T" + text[11:]
	}
	if kind == OffsetTimestamp {
		// Snapshots project the instant as UTC wall-clock time.
		text += "Z"
	}
	return canonicalTyped(Value{Kind: kind, Text: text}), typedLexical(kind, text)
}
