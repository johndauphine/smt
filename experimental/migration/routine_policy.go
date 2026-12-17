package migration

import (
	"fmt"
	"strconv"
	"strings"
)

type DDLPolicy string

const (
	PlainDDL           DDLPolicy = "plain"
	LocalRowExpression DDLPolicy = "local_row_expression"
)

type RoutineCapability struct {
	StaticInvokerProjection bool
	ScratchExecution        bool
	TriggerExecution        bool
}

// EngineRoutineCapability describes the independent, review-only function
// grammar. Native sandbox execution needs routine ownership and cleanup proof.
func EngineRoutineCapability(engine, version string) RoutineCapability {
	majorText, _, _ := strings.Cut(version, ".")
	major, err := strconv.Atoi(majorText)
	return RoutineCapability{StaticInvokerProjection: engine == "postgres" && err == nil && major >= 14}
}

type InvokerProjection struct {
	Function, Parameter, DataType string
}

// InspectInvokerProjection recognizes a single SQL-standard PostgreSQL
// function body that only returns its one input. It emits no executable SQL.
func InspectInvokerProjection(profile EngineProfile, sql string) (InvokerProjection, error) {
	if !EngineRoutineCapability(profile.Engine, profile.Version).StaticInvokerProjection {
		return InvokerProjection{}, fmt.Errorf("static invoker projection requires PostgreSQL 14 or later")
	}
	tokens, err := lexScratchDDL(profile.Engine, sql)
	if err != nil {
		return InvokerProjection{}, err
	}
	p := scratchParser{engine: profile.Engine, tokens: tokens}
	if err := p.expect("CREATE", "FUNCTION"); err != nil {
		return InvokerProjection{}, err
	}
	name, err := p.identifier()
	if err != nil || !slotName(name) {
		return InvokerProjection{}, p.invalid("function name is outside the reviewed subset")
	}
	if err := p.expect("("); err != nil {
		return InvokerProjection{}, err
	}
	parameter, err := p.identifier()
	if err != nil || !slotName(parameter) {
		return InvokerProjection{}, p.invalid("parameter name is outside the reviewed subset")
	}
	data := ""
	for _, typ := range []string{"bigint", "text"} {
		if p.take(typ) {
			data = typ
			break
		}
	}
	if data == "" {
		return InvokerProjection{}, p.invalid("expected a built-in projection type")
	}
	if err := p.expect(")", "RETURNS", data, "LANGUAGE", "SQL", "IMMUTABLE", "SECURITY", "INVOKER", "RETURN"); err != nil {
		return InvokerProjection{}, err
	}
	expression, err := p.identifier()
	if err != nil || expression != parameter {
		return InvokerProjection{}, p.invalid("projection must return the local input")
	}
	p.take(";")
	if p.i != len(p.tokens) {
		return InvokerProjection{}, p.invalid("projection contains trailing tokens")
	}
	return InvokerProjection{name, parameter, data}, nil
}
