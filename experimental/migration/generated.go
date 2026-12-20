package migration

import (
	"fmt"

	"github.com/johndauphine/smt/internal/expr"
)

// generatedExpression binds the closed expression to exact numeric or neutral text inputs.
// A generated column may never depend on itself or another generated column.
func generatedExpression(engine string, t Table, col ColumnFact) (*expr.Generated, error) {
	if col.Computed == "" && !col.StoredComputed {
		return nil, nil
	}
	if col.HasDefault || col.Identity != nil || engine == "postgres" && !col.StoredComputed {
		return nil, fmt.Errorf("unsupported generated column declaration")
	}
	if result, ok := columnTypedShape(engine, col); ok && generatedTextShape(result) {
		return expr.ParseGeneratedText(col.Computed, engine, func(name string) bool {
			input, ok := columnFact(t, name)
			if !ok || input.Nullable || name == col.Name || input.Computed != "" || input.StoredComputed {
				return false
			}
			domain, ok := columnTypedShape(engine, input)
			return ok && generatedTextShape(domain)
		})
	}
	if _, err := numericColumnShape(engine, col); err != nil {
		return nil, err
	}
	return expr.ParseGenerated(col.Computed, engine, func(name string) (bool, bool) {
		input, ok := columnFact(t, name)
		if !ok || name == col.Name || input.Computed != "" || input.StoredComputed || booleanColumn(engine, input) {
			return false, false
		}
		shape, err := numericColumnShape(engine, input)
		return err == nil, err == nil && shape.precision > 0
	})
}

// PostgreSQL reads a neutral source copy back as binary-collated text.
// Both shapes have unambiguous concatenation with one literal space.
func generatedTextShape(s typedShape) bool {
	return s.kind == Text && s.special == ""
}
