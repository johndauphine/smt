package migration

import (
	"fmt"
	"slices"
)

// SQL Server and PostgreSQL can report a numeric overflow without naming
// the column. Require the same native error on exactly one assigned value
// cast independently to its read-back type. No rows or identifiers enter
// these read-only probes. A failing predicate or ambiguity cannot score.
func (s *nativeScratchSession) rangeReason(steps []Action, params []Parameter, args []any, rejection nativeRejection, probe func(string, ...any) error) (*Reason, error) {
	engine := s.names.Profile.Engine
	if (engine != "mssql" && engine != "postgres") || len(s.readbackCatalog.Gaps) != 0 ||
		len(steps) == 0 || len(params) != len(args) {
		return nil, nil
	}
	action := steps[len(steps)-1]
	if (action.Op != Insert && action.Op != Update) || len(action.Values)+len(action.Where) > 16 {
		return nil, nil
	}
	name, bound := s.names.lookup("table", action.Table, action.Table)
	table, ok := s.readbackCatalog.table(name)
	if !bound || !ok || engine == "postgres" && rejection.detail != "" && rejection.detail != name {
		return nil, nil
	}
	// A later identity allocation can fail independently of the supplied
	// values. Only consider the initial allocation on an empty fresh table.
	if action.Op == Insert && slices.ContainsFunc(table.ColumnFacts, func(c ColumnFact) bool { return c.Identity != nil }) &&
		slices.ContainsFunc(steps[:len(steps)-1], func(a Action) bool { return a.Op == Insert && a.Table == action.Table }) {
		return nil, nil
	}
	var reason *Reason
	for group, fields := range []map[string]Value{action.Values, action.Where} {
		for _, key := range sortedKeys(fields) {
			input := fields[key]
			if input.Kind == Null {
				continue
			}
			physical, bound := s.names.lookup("column", action.Table, key)
			col, ok := columnFact(table, physical)
			// A native number (for example money) can itself overflow.
			// Do not attribute a mixed failure to a different assignment.
			if shape, typed := columnTypedShape(engine, col); bound && ok && typed {
				if shape.kind == Number {
					return nil, nil
				}
				continue
			}
			typ, err := numericTypeSQL(engine, col)
			if !bound || !ok || err != nil || col.Identity != nil && group == 0 {
				return nil, nil
			}
			expr, values, ok := numericProbeValue(engine, input, params, args)
			if !ok {
				return nil, nil
			}
			err = probe("SELECT CAST("+expr+" AS "+typ+")", values...)
			if err == nil {
				continue
			}
			r, known := classifyScratchError(engine, err)
			if !known {
				return nil, fmt.Errorf("scratch range check failed")
			}
			if r.category != RejectRange || r.code != rejection.code || group != 0 || reason != nil {
				return nil, nil
			}
			reason = &Reason{RejectRange, action.Table, key}
		}
	}
	return reason, nil
}

func numericProbeValue(engine string, v Value, params []Parameter, args []any) (string, []any, bool) {
	if v.Kind == Number && validNumber(v.Text) {
		return v.Text, nil, true
	}
	if v.Kind == Int64 || v.Kind == Reference {
		for i, p := range params {
			if arg, ok := args[i].(int64); ok && p.Value == v {
				if engine == "postgres" {
					return "CAST($1 AS BIGINT)", []any{arg}, true
				}
				return "@p1", []any{arg}, true
			}
		}
	}
	return "", nil, false
}
