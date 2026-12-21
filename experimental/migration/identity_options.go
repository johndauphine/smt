package migration

import (
	"fmt"
	"strconv"

	"github.com/johndauphine/smt/internal/driver"
)

// identityOptions checks the source dialect before projecting the generator
// onto the target. No catalog text is inserted into a target declaration.
func identityOptions(engine string, col ColumnFact) (*driver.IdentityOptions, error) {
	id := col.Identity
	if id == nil {
		return nil, nil
	}
	if _, err := identitySQL(engine, id); err != nil {
		return nil, err
	}
	shape, err := numericColumnShape(engine, col)
	if err != nil || shape.bits == 0 || col.HasDefault || col.Nullable || col.Computed != "" || booleanColumn(engine, col) {
		return nil, fmt.Errorf("identity requires a non-null integer column")
	}
	opts := &driver.IdentityOptions{Always: id.Mode == "always"}
	for _, item := range []struct {
		value string
		dst   *int64
	}{{id.Seed, &opts.Start}, {id.Increment, &opts.Increment}, {id.Min, &opts.Min}, {id.Max, &opts.Max}, {id.Cache, &opts.Cache}} {
		if item.value == "" {
			continue
		}
		n, err := strconv.ParseInt(item.value, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("identity option outside signed integer range")
		}
		*item.dst = n
	}
	if engine == "postgres" {
		if opts.Cache < 1 || opts.Min >= opts.Max || opts.Start < opts.Min || opts.Start > opts.Max {
			return nil, fmt.Errorf("invalid sequence bounds or cache")
		}
	} else if id.Min != "" || id.Max != "" || id.Cache != "" {
		return nil, fmt.Errorf("unexpected identity sequence settings")
	}
	return opts, nil
}
