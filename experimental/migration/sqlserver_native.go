package migration

// SQL Server's older types have different ranges, precision or storage
// from their canonical replacement types. A same-engine scratch program
// keeps the originals. No cross-engine equivalence is inferred from them.

func sqlServerLegacyShape(typ string, col ColumnFact) (typedShape, bool) {
	if col.Length == nil || col.Precision == nil || col.Scale == nil || col.TimeScale != nil {
		return typedShape{}, false
	}
	matches := func(bytes, precision, scale int64) bool {
		return *col.Length == bytes && *col.Precision == precision && *col.Scale == scale
	}
	if typ == "text" || typ == "ntext" {
		// sys.columns reports the pointer width, not a text length.
		if matches(16, 0, 0) && neutralCollationAllowed("mssql", col.Collation) {
			return typedShape{kind: Text, special: typ, neutral: true, length: -1}, true
		}
		return typedShape{}, false
	}
	if col.Collation != "" {
		return typedShape{}, false
	}
	switch {
	case typ == "image" && matches(16, 0, 0):
		return typedShape{kind: Bytes, special: typ}, true
	case typ == "datetime" && matches(8, 23, 3), typ == "smalldatetime" && matches(4, 16, 0):
		return typedShape{kind: LocalTimestamp, special: typ, timeScale: *col.Scale}, true
	case typ == "money" && matches(8, 19, 4), typ == "smallmoney" && matches(4, 10, 4):
		return typedShape{kind: Number, special: typ}, true
	}
	return typedShape{}, false
}

func sqlServerNativeShape(typ string, col ColumnFact) (typedShape, bool) {
	if col.Collation == "" {
		switch typ {
		case "real":
			return nativeFloat(typ, col, 24)
		case "float":
			return nativeFloat(typ, col, 53)
		case "uniqueidentifier":
			if col.Length == nil || *col.Length == 16 {
				return typedShape{kind: Text, special: "uuid"}, true
			}
		case "binary", "varbinary":
			if col.Length != nil && *col.Length >= 1 && *col.Length <= 8000 {
				return typedShape{kind: Bytes, special: typ, length: *col.Length}, true
			}
		}
	}
	if typ == "char" && neutralCollationAllowed("mssql", col.Collation) {
		return fixedShape(col)
	}
	return sqlServerLegacyShape(typ, col)
}
