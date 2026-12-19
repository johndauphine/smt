package expr

// Closed reports whether n is entirely inside the IR grammar: it contains no
// Raw node and no call to an unrecognised function (UnknownFn), at any depth.
//
// A closed tree renders through Render alone on every target, so callers that
// must never reach a renderer's legacy string-rewrite fallback (such as the
// experimental deterministic verification path) refuse any expression that
// is not closed before rendering. A nil node is closed: it means "no
// expression".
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
