package expr

// Closed reports whether n is entirely inside the IR grammar: it contains no
// Raw node and no call to an unrecognised function (UnknownFn), at any depth.
// A nil node is closed: it means "no expression".
//
// Closed is necessary but not sufficient for rendering: Render still refuses
// some closed trees for some targets with ErrUnsupported (for example a LIKE
// whose pattern is not a literal, a regular expression on SQL Server, AT TIME
// ZONE off PostgreSQL, or a one-argument CONCAT). Callers that must never
// reach a renderer's legacy string-rewrite fallback, such as the
// experimental deterministic verification path, refuse any tree that is not
// closed and also render in strict mode (ddl.Renderer.WithStrictExpressions),
// which turns those refusals into errors.
func Closed(n Node) bool {
	switch v := n.(type) {
	case nil:
		return true
	case Raw:
		return false
	case Lit, Ident:
		return true
	case Call:
		if v.Fn == UnknownFn {
			return false
		}
		for _, arg := range v.Args {
			if !Closed(arg) {
				return false
			}
		}
		return true
	case Unary:
		return Closed(v.X)
	case Binary:
		return Closed(v.L) && Closed(v.R)
	case In:
		if !Closed(v.X) {
			return false
		}
		for _, item := range v.List {
			if !Closed(item) {
				return false
			}
		}
		return true
	case Like:
		return Closed(v.X) && Closed(v.Pattern)
	case Cast:
		return Closed(v.X)
	case AtTimeZone:
		return Closed(v.X)
	case Paren:
		return Closed(v.X)
	default:
		// A node type added later is not closed until this walker knows it.
		return false
	}
}
