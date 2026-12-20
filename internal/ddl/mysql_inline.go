// MySQL scratch rendering keeps constraints inside CREATE TABLE. This file
// only assembles already checked renderer output. It must never parse or
// rewrite fragments or accept a free-form constraint from a model.
package ddl

import (
	"fmt"
	"strings"
)

const mysqlTableSuffix = " ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"

// InlineMySQLConstraints lays out the renderer's unqualified table and
// constraint statements for a hybrid scratch builder without ALTER. The
// caller validates each generated statement before assembly and the final
// table afterwards. Only the renderer's own fixed wrappers are removed.
func (r Renderer) InlineMySQLConstraints(name, create string, adds []string) (string, error) {
	if r.target != "mysql" || r.schema != "" || r.sites == nil || !r.strict {
		return "", fmt.Errorf("inline constraints require a MySQL hybrid scratch render")
	}
	table := r.quote(name)
	const end = "\n)" + mysqlTableSuffix
	body, ok := strings.CutSuffix(create, end)
	if !ok || !strings.HasPrefix(body, "CREATE TABLE "+table+" (\n") {
		return "", fmt.Errorf("unexpected MySQL table wrapper")
	}
	var b strings.Builder
	b.WriteString(body)
	for _, add := range adds {
		clause, ok := strings.CutPrefix(add, "ALTER TABLE "+table+" ADD ")
		if !ok || !strings.HasPrefix(clause, "CONSTRAINT ") {
			return "", fmt.Errorf("unexpected MySQL constraint wrapper")
		}
		b.WriteString(",\n    ")
		b.WriteString(clause)
	}
	b.WriteString(end)
	return b.String(), nil
}
