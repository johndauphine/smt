package driver

import (
	"fmt"
	"strings"
	"time"
	"unsafe"

	"github.com/johndauphine/smt/internal/expr"
	"github.com/johndauphine/smt/schema/canonical"
)

// IdentityOptions carries checked integers only. Cache is positive for
// PostgreSQL sequences with explicit bounds.
type IdentityOptions struct {
	Start, Increment, Min, Max, Cache int64
	Always                            bool
}

// Table represents a database table with its metadata.
type Table struct {
	Schema     string   `json:"schema"`
	Name       string   `json:"name"`
	Columns    []Column `json:"columns"`
	PrimaryKey []string `json:"primary_key"`
	// PrimaryKeyNonClustered is true when a SQL Server primary key is
	// NONCLUSTERED. Other engines leave it false.
	PrimaryKeyNonClustered bool              `json:"primary_key_nonclustered,omitempty"`
	PKColumns              []Column          `json:"pk_columns"` // Full column metadata for PKs
	RowCount               int64             `json:"row_count"`
	EstimatedRowSize       int64             `json:"estimated_row_size"` // Average bytes per row from system stats
	DateColumn             string            `json:"date_column,omitempty"`
	DateColumnType         string            `json:"date_column_type,omitempty"`
	Indexes                []Index           `json:"indexes"`
	ForeignKeys            []ForeignKey      `json:"foreign_keys"`
	CheckConstraints       []CheckConstraint `json:"check_constraints"`
}

// FullName returns the fully qualified table name (schema.table).
func (t *Table) FullName() string {
	return t.Schema + "." + t.Name
}

// HasPK returns true if the table has a primary key.
func (t *Table) HasPK() bool {
	return len(t.PrimaryKey) > 0
}

// HasSinglePK returns true if table has a single-column primary key.
func (t *Table) HasSinglePK() bool {
	return len(t.PrimaryKey) == 1
}

// IsLarge returns true if the table exceeds the large table threshold.
func (t *Table) IsLarge(threshold int64) bool {
	return t.RowCount > threshold
}

// PopulatePKColumns fills PKColumns with full column metadata from Columns.
// Call this after both PrimaryKey and Columns are populated.
func (t *Table) PopulatePKColumns() {
	t.PKColumns = nil // Reset
	for _, pkCol := range t.PrimaryKey {
		for _, col := range t.Columns {
			if col.Name == pkCol {
				t.PKColumns = append(t.PKColumns, col)
				break
			}
		}
	}
}

// SupportsKeysetPagination returns true if the table can use keyset pagination.
// This requires a single-column integer primary key.
func (t *Table) SupportsKeysetPagination() bool {
	if len(t.PKColumns) != 1 {
		return false
	}
	pkType := strings.ToLower(t.PKColumns[0].DataType)
	// SQL Server types
	if pkType == "int" || pkType == "bigint" || pkType == "smallint" || pkType == "tinyint" {
		return true
	}
	// PostgreSQL types (data_type names)
	if pkType == "integer" || pkType == "serial" || pkType == "bigserial" || pkType == "smallserial" {
		return true
	}
	// PostgreSQL internal types (udt_name values)
	if pkType == "int4" || pkType == "int8" || pkType == "int2" {
		return true
	}
	// NUMBER type with scale 0 is integer
	if pkType == "number" && t.PKColumns[0].Scale == 0 {
		return true
	}
	return false
}

// GetPKColumn returns the PK column metadata if single-column PK.
func (t *Table) GetPKColumn() *Column {
	if len(t.PKColumns) == 1 {
		return &t.PKColumns[0]
	}
	return nil
}

// GetName returns the table name (implements target.TableInfo interface).
func (t *Table) GetName() string {
	return t.Name
}

// GetColumnNames returns a slice of column names (implements target.TableInfo interface).
func (t *Table) GetColumnNames() []string {
	names := make([]string, len(t.Columns))
	for i, col := range t.Columns {
		names[i] = col.Name
	}
	return names
}

// Column represents a table column.
type Column struct {
	Name              string `json:"name"`
	DataType          string `json:"data_type"`
	MaxLength         int    `json:"max_length"`
	Precision         int    `json:"precision"`
	Scale             int    `json:"scale"`
	DatetimePrecision *int   `json:"datetime_precision,omitempty"` // fractional-seconds precision for datetime/time-class columns; nil = unknown (pre-v3 snapshots)
	IsNullable        bool   `json:"is_nullable"`
	IsIdentity        bool   `json:"is_identity"`
	// IdentityOptions belongs only to verified scratch programs.
	IdentityOptions   *IdentityOptions `json:"-"`
	Generation        *expr.Generated  `json:"-"`
	CheckCollation    string           `json:"-"`                       // scratch-only, validated by the renderer
	IsUnsigned        bool             `json:"is_unsigned,omitempty"`   // true for MySQL unsigned numeric columns
	DisplayWidth      int              `json:"display_width,omitempty"` // MySQL integer display width, captured only for tinyint(1) (the boolean convention); other widths are deprecated and intentionally not captured
	OrdinalPos        int              `json:"ordinal_position"`
	DefaultExpression string           `json:"default_expression,omitempty"` // raw default clause from source dialect (e.g. "((0))", "getutcdate()", "'pending'") — empty if no default
	HasDefault        bool             `json:"has_default,omitempty"`        // true when the source has a DEFAULT clause, even if DefaultExpression is the empty string
	// DefaultExpressionOverride, when set, is emitted verbatim as the column's
	// DEFAULT instead of translating DefaultExpression. It is a transient,
	// runtime-only splice point (not persisted) used by the AI fix-suggestion
	// path to substitute one AI-translated target-dialect expression into SMT's
	// otherwise-deterministic DDL (#134). It must already be valid target DDL.
	DefaultExpressionOverride string   `json:"-"`
	OnUpdateExpression        string   `json:"on_update_expression,omitempty"` // raw MySQL ON UPDATE expression (e.g. "CURRENT_TIMESTAMP")
	IsComputed                bool     `json:"is_computed,omitempty"`          // true if this column is a generated/computed column
	ComputedExpression        string   `json:"computed_expression,omitempty"`  // generation expression for computed columns
	ComputedPersisted         bool     `json:"computed_persisted,omitempty"`   // true if computed value is persisted/stored (vs virtual)
	EnumValues                []string `json:"enum_values,omitempty"`          // allowed values for MySQL ENUM/SET columns
	SRID                      int      `json:"srid,omitempty"`                 // Spatial Reference ID for geography/geometry columns (0 = default/unset)
	SpatialSubType            string   `json:"spatial_subtype,omitempty"`      // Spatial subtype (point, polygon, etc.) when the catalog exposes it
	SampleValues              []string `json:"sample_values,omitempty"`        // Sample data values for AI type mapping context
}

// ColumnHasDefault reports whether a column has a DEFAULT clause. The
// DefaultExpression fallback keeps pre-HasDefault snapshots compatible.
func ColumnHasDefault(c Column) bool {
	return c.HasDefault || strings.TrimSpace(c.DefaultExpression) != ""
}

// ColumnDefaultsEqual compares default presence and expression text while
// preserving empty and whitespace-only string defaults.
func ColumnDefaultsEqual(a, b Column) bool {
	aHasDefault := ColumnHasDefault(a)
	bHasDefault := ColumnHasDefault(b)
	if aHasDefault != bHasDefault {
		return false
	}
	if !aHasDefault {
		return true
	}
	aDefault := a.DefaultExpression
	bDefault := b.DefaultExpression
	if strings.TrimSpace(aDefault) == "" || strings.TrimSpace(bDefault) == "" {
		return aDefault == bDefault
	}
	return strings.TrimSpace(aDefault) == strings.TrimSpace(bDefault)
}

// ExpressionRenderError is returned by the deterministic renderer when a single
// column/constraint expression can't be translated to the target dialect. It
// carries enough structure for the AI fix-suggestion path to translate just
// that expression and splice it back (#134), rather than guessing from a string.
type ExpressionRenderError struct {
	Column     string // column the expression belongs to
	Kind       string // "default" | "check" | "computed"
	SourceExpr string // the raw source-dialect expression that failed
	Err        error  // underlying renderer error
}

func (e *ExpressionRenderError) Error() string {
	return fmt.Sprintf("unsupported %s expression for column %q: %v", e.Kind, e.Column, e.Err)
}

func (e *ExpressionRenderError) Unwrap() error { return e.Err }

// MetaOf extracts the type-shaping metadata canonical.ToCanonical needs from a
// column. It is the single Column -> canonical.TypeMeta mapping shared by the
// deterministic renderer (both the internal/ddl layer and the postgres driver)
// so the source-dialect-aware type fields are read identically everywhere.
func MetaOf(col Column) canonical.TypeMeta {
	return canonical.TypeMeta{
		MaxLength:         col.MaxLength,
		Precision:         col.Precision,
		Scale:             col.Scale,
		DatetimePrecision: col.DatetimePrecision,
		IsUnsigned:        col.IsUnsigned,
		DisplayWidth:      col.DisplayWidth,
		EnumValues:        col.EnumValues,
		SRID:              col.SRID,
		SpatialSubType:    col.SpatialSubType,
	}
}

// IsIntegerType returns true if the column is an integer type.
func (c *Column) IsIntegerType() bool {
	switch c.DataType {
	case "int", "integer", "bigint", "smallint", "tinyint",
		"int2", "int4", "int8", "serial", "bigserial", "smallserial":
		return true
	}
	return false
}

// GoValueBytes returns the estimated heap cost of the Go value stored inside
// the interface{} for this column type. This does NOT include the 16-byte
// interface header — that is accounted for in GoHeapBytesPerRow as part of
// the []any slice layout. All sizes derive from Go's type system and the
// column's declared MaxLength.
func (c *Column) GoValueBytes() int64 {
	dt := strings.ToLower(c.DataType)

	// sizeof constants derived from Go's type system (not magic numbers)
	const (
		sizeofStringHeader = int64(unsafe.Sizeof(""))          // 16: pointer + length
		sizeofSliceHeader  = int64(unsafe.Sizeof([]byte{}))    // 24: pointer + length + cap
		sizeofTimeStruct   = int64(unsafe.Sizeof(time.Time{})) // time.Time: wall + ext + loc
		sizeofScalar       = 8                                 // int64, float64, etc.
	)

	switch {
	// Fixed-size integer types → int64 (8 bytes)
	case dt == "int" || dt == "integer" || dt == "bigint" || dt == "smallint" ||
		dt == "tinyint" || dt == "int2" || dt == "int4" || dt == "int8" ||
		dt == "serial" || dt == "bigserial" || dt == "smallserial" ||
		dt == "mediumint":
		return sizeofScalar

	// Fixed-size float types → float64 (8 bytes)
	case dt == "float" || dt == "real" || dt == "double" || dt == "float4" ||
		dt == "float8" || dt == "double precision" || dt == "money" ||
		dt == "smallmoney":
		return sizeofScalar

	// Boolean → bool (aligned to word boundary)
	case dt == "bit" || dt == "bool" || dt == "boolean":
		return sizeofScalar

	// Decimal/numeric → Go string from database/sql
	case dt == "decimal" || dt == "numeric" || dt == "number":
		digits := int64(c.Precision) + 2 // precision + sign + decimal point
		if digits < 20 {
			digits = 20
		}
		return sizeofStringHeader + digits

	// Time types → time.Time struct
	case dt == "date" || dt == "time" || dt == "datetime" || dt == "datetime2" ||
		dt == "datetimeoffset" || dt == "smalldatetime" || dt == "timestamp" ||
		dt == "timestamptz" || dt == "timestamp without time zone" ||
		dt == "timestamp with time zone" || dt == "timetz":
		return sizeofTimeStruct

	// UUID → string "xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx"
	case dt == "uniqueidentifier" || dt == "uuid":
		return sizeofStringHeader + 36

	// Large binary types → []byte header + larger estimate for unbounded content
	case dt == "image" || dt == "bytea" || dt == "blob" ||
		dt == "mediumblob" || dt == "longblob":
		dataLen := int64(c.MaxLength)
		if dataLen <= 0 || dataLen > 8000 {
			dataLen = 4096 // 4KB: realistic average for binary content columns
		}
		return sizeofSliceHeader + dataLen

	// Binary types → []byte header + data.
	// Unbounded varbinary(MAX) can hold large content like image/blob types,
	// so it uses the same 4KB estimate to match the large binary branch above.
	case dt == "varbinary" || dt == "binary" || dt == "tinyblob":
		dataLen := int64(c.MaxLength)
		if dataLen <= 0 || dataLen > 8000 {
			dataLen = 4096 // unbounded varbinary(MAX): same as IMAGE/BLOB estimate
		}
		return sizeofSliceHeader + dataLen

	// Unbounded text types → string header + larger estimate for TEXT/NTEXT content.
	// These types commonly hold large content (HTML, JSON documents, etc.) so
	// the estimate must be high enough to prevent pipeline buffer undersizing
	// that causes memory ballooning.
	case dt == "text" || dt == "ntext" || dt == "mediumtext" || dt == "longtext" ||
		dt == "json" || dt == "jsonb" || dt == "xml":
		dataLen := int64(c.MaxLength)
		if dataLen <= 0 || dataLen > 8000 {
			dataLen = 4096 // 4KB: realistic average for text/JSON/XML content columns
		}
		return sizeofStringHeader + dataLen

	// String types → string header + character data.
	// Unbounded types (MAX/-1) like nvarchar(MAX) commonly hold large content
	// identical to TEXT/NTEXT, so they use the same 4KB estimate to avoid
	// underestimating row bytes, which makes bytes-per-chunk look smaller,
	// allows too many buffered chunks, and can balloon memory usage.
	case dt == "varchar" || dt == "nvarchar" || dt == "char" || dt == "nchar" ||
		dt == "tinytext" ||
		dt == "character varying" || dt == "character":
		dataLen := int64(c.MaxLength)
		if dataLen <= 0 || dataLen > 8000 {
			dataLen = 4096 // unbounded varchar(MAX): same as TEXT/NTEXT estimate
		}
		return sizeofStringHeader + dataLen

	// Spatial types → string serialization
	case canonical.IsSpatialTypeName(dt):
		return sizeofStringHeader + 512

	default:
		return sizeofScalar
	}
}

// GoHeapBytesPerRow returns the estimated Go heap cost for one row of this table
// stored as []any. The layout is:
//
//	[]any slice header (24 bytes)
//	+ N interface{} slots (N × 16 bytes: type pointer + data pointer each)
//	+ N heap-allocated values (varies by column type)
//
// All sizes are derived from Go's type system and column metadata.
func (t *Table) GoHeapBytesPerRow() int64 {
	if len(t.Columns) == 0 {
		return 0
	}

	n := int64(len(t.Columns))

	// []any slice: header + backing array of interface{} values
	sliceHeader := int64(unsafe.Sizeof([]any{}))         // 24 bytes
	ifaceSlots := n * int64(2*unsafe.Sizeof(uintptr(0))) // N × 16 bytes

	// Sum of heap-allocated values pointed to by each interface
	var valueBytes int64
	for i := range t.Columns {
		valueBytes += t.Columns[i].GoValueBytes()
	}

	return sliceHeader + ifaceSlots + valueBytes
}

// IsSpatialType returns true if the column is a spatial type.
func (c *Column) IsSpatialType() bool {
	return canonical.IsSpatialTypeName(c.DataType)
}

// Index represents a table index.
type Index struct {
	Name                string   `json:"name"`
	Columns             []string `json:"columns"`
	ColumnExpressions   []bool   `json:"column_expressions,omitempty"`    // true when Columns[i] is an expression key part, not an identifier
	ColumnPrefixLengths []int    `json:"column_prefix_lengths,omitempty"` // MySQL prefix lengths aligned with Columns
	IsUnique            bool     `json:"is_unique"`
	IsClustered         bool     `json:"is_clustered"`
	IncludeCols         []string `json:"include_cols"` // Non-key included columns (covering index)
	Filter              string   `json:"filter"`       // Filter expression (filtered index)
}

// ForeignKey represents a foreign key constraint.
type ForeignKey struct {
	Name       string   `json:"name"`
	Columns    []string `json:"columns"`
	RefTable   string   `json:"ref_table"`
	RefSchema  string   `json:"ref_schema"`
	RefColumns []string `json:"ref_columns"`
	OnDelete   string   `json:"on_delete"` // CASCADE, SET NULL, NO ACTION, etc.
	OnUpdate   string   `json:"on_update"`
}

// CheckConstraint represents a check constraint.
type CheckConstraint struct {
	Name       string `json:"name"`
	Definition string `json:"definition"`
	// Validated records whether the target catalog proves existing rows were
	// checked. Nil means older snapshots or a reader without that evidence.
	// Legacy comparison and rendering do not consume this optional metadata.
	Validated *bool `json:"validated,omitempty"`
	// DefinitionOverride, when set, is emitted verbatim as the CHECK predicate
	// instead of translating Definition. Transient, runtime-only (not
	// persisted) — the AI fix-suggestion splice point for a CHECK (#134),
	// analogous to Column.DefaultExpressionOverride. Must be valid target DDL.
	DefinitionOverride string `json:"-"`
}

// ValidateIdentifier checks if a database identifier (schema, table, column name)
// is safe to use in SQL queries. Returns an error if the identifier contains
// potentially dangerous characters that could enable SQL injection.
//
// Valid identifiers:
// - Start with letter or underscore
// - Contain only letters, digits, underscores, and spaces (spaces allowed for SQL Server)
// - Maximum length of 128 characters (SQL Server limit)
// - Not empty
func ValidateIdentifier(name string) error {
	if name == "" {
		return fmt.Errorf("identifier cannot be empty")
	}

	if len(name) > 128 {
		return fmt.Errorf("identifier too long: %d characters (max 128)", len(name))
	}

	// Check first character: must be letter or underscore
	first := rune(name[0])
	if !isValidIdentifierStart(first) {
		return fmt.Errorf("identifier must start with letter or underscore: %q", name)
	}

	// Check remaining characters
	for i, r := range name {
		if i == 0 {
			continue // Already checked
		}
		if !isValidIdentifierChar(r) {
			return fmt.Errorf("identifier contains invalid character %q at position %d: %q", r, i, name)
		}
	}

	return nil
}

// isValidIdentifierStart returns true if r is a valid first character for an identifier.
func isValidIdentifierStart(r rune) bool {
	return (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || r == '_'
}

// isValidIdentifierChar returns true if r is valid anywhere in an identifier.
func isValidIdentifierChar(r rune) bool {
	return isValidIdentifierStart(r) ||
		(r >= '0' && r <= '9') ||
		r == ' ' || // SQL Server allows spaces in identifiers
		r == '$' || // PostgreSQL allows $ in identifiers
		r == '#' // SQL Server allows # for temp tables
}
