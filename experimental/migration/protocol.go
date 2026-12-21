package migration

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	maxProposalBytes     = 64 << 10
	maxScriptBytes       = 256 << 10
	maxCases             = 40
	maxSteps             = 6
	maxNumberBytes       = 128
	suiteEncodingVersion = 2
)

var (
	runIDPattern  = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)
	caseIDPattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)
	numberPattern = regexp.MustCompile(`^-?(0|[1-9][0-9]*)(\.[0-9]+)?$`)
)

func validNumber(s string) bool {
	return len(s) <= maxNumberBytes && numberPattern.MatchString(s)
}

func sha(data string) string {
	sum := sha256.Sum256([]byte(data))
	return hex.EncodeToString(sum[:])
}

func jsonDigest(value any) string {
	data, err := json.Marshal(value)
	if err != nil {
		panic(err) // this package hashes only its concrete JSON value types
	}
	return sha(string(data))
}

func cloneCatalog(catalog Catalog) Catalog {
	catalog.Settings = slices.Clone(catalog.Settings)
	catalog.Gaps = slices.Clone(catalog.Gaps)
	catalog.Tables = slices.Clone(catalog.Tables)
	for i := range catalog.Tables {
		t := &catalog.Tables[i]
		t.Columns = slices.Clone(t.Columns)
		t.Constraints = slices.Clone(t.Constraints)
		t.ColumnFacts = slices.Clone(t.ColumnFacts)
		for j := range t.ColumnFacts {
			col := &t.ColumnFacts[j]
			for _, ref := range []**int64{&col.Length, &col.Precision, &col.Scale, &col.TimeScale} {
				if *ref != nil {
					value := **ref
					*ref = &value
				}
			}
			if col.Identity != nil {
				identity := *col.Identity
				col.Identity = &identity
			}
		}
		t.Objects = slices.Clone(t.Objects)
		for k := range t.Objects {
			object := &t.Objects[k]
			object.Columns = slices.Clone(object.Columns)
			object.RefColumns = slices.Clone(object.RefColumns)
			object.Desc = slices.Clone(object.Desc)
		}
	}
	return catalog
}

func (c Catalog) table(name string) (Table, bool) {
	for _, table := range c.Tables {
		if table.Name == name {
			return table, true
		}
	}
	return Table{}, false
}

func validCatalog(c Catalog, engine string) bool {
	if c.Profile.sharedProjection() || c.Engine != engine || !validText(engine) || !validText(c.Provenance) || !validText(c.Description) || len(c.Tables) == 0 {
		return false
	}
	if c.Version != 0 && (c.Version != CatalogVersion || c.Profile.Engine != c.Engine ||
		!validText(c.Profile.Namespace) || !validText(c.Profile.Version) ||
		c.Description != describeCatalog(c) || len(c.Description) > maxCatalogBytes) {
		return false
	}
	tables := make(map[string]bool, len(c.Tables))
	for _, table := range c.Tables {
		if !validText(table.Name) || tables[table.Name] || !validNames(table.Columns) || len(table.Columns) == 0 || !validNames(table.Constraints) {
			return false
		}
		tables[table.Name] = true
		if c.Version == CatalogVersion {
			normalized := normalizeTable(table)
			if len(table.ColumnFacts) == 0 || !slices.Equal(table.Columns, normalized.Columns) ||
				!slices.Equal(table.Constraints, normalized.Constraints) || jsonDigest(table) != jsonDigest(normalized) {
				return false
			}
		}
	}
	return true
}

func validText(s string) bool {
	return s != "" && utf8.ValidString(s)
}

func validNames(values []string) bool {
	seen := make(map[string]bool, len(values))
	for _, name := range values {
		if !validText(name) || seen[name] {
			return false
		}
		seen[name] = true
	}
	return true
}

func cloneCase(c Case) Case {
	c.Steps = slices.Clone(c.Steps)
	for i := range c.Steps {
		c.Steps[i].Values = maps.Clone(c.Steps[i].Values)
		c.Steps[i].Where = maps.Clone(c.Steps[i].Where)
	}
	return c
}

func operationKnown(op Operation) bool { return op == Insert || op == Update || op == Delete }

func validScope(ops []Operation) bool {
	if len(ops) == 0 {
		return false
	}
	seen := make(map[Operation]bool)
	for _, op := range ops {
		if !operationKnown(op) || seen[op] {
			return false
		}
		seen[op] = true
	}
	return true
}

func untested(ops []Operation) []Operation {
	var result []Operation
	for _, op := range []Operation{Insert, Update, Delete} {
		if !slices.Contains(ops, op) {
			result = append(result, op)
		}
	}
	return result
}

func freeze(cases, controls []Case, catalog Catalog, scope []Operation) ([]FrozenCase, []string, error) {
	if len(cases) < 1 || len(cases) > maxCases || len(controls) > maxCases {
		return nil, nil, errors.New("case_count")
	}
	var tests []FrozenCase
	var excluded []string
	seenIDs := make(map[string]bool)
	seenActions := make(map[string]bool)
	add := func(c Case, control bool) error {
		if !caseIDPattern.MatchString(c.ID) || seenIDs[c.ID] || !validCase(c, catalog, scope) {
			return errors.New("invalid_case")
		}
		seenIDs[c.ID] = true
		actionDigest := jsonDigest(c.Steps)
		if !control && seenActions[actionDigest] {
			excluded = append(excluded, c.ID)
			return nil
		}
		seenActions[actionDigest] = true
		tests = append(tests, FrozenCase{Case: cloneCase(c), Digest: actionDigest, Control: control})
		return nil
	}
	for _, c := range cases {
		if err := add(c, false); err != nil {
			return nil, nil, err
		}
	}
	for _, c := range controls {
		if err := add(c, true); err != nil {
			return nil, nil, err
		}
	}
	return tests, excluded, nil
}

func proposalIssues(cases []Case, catalog Catalog, required []Operation) []ProposalIssue {
	ids, actions := make(map[string]bool), make(map[string]bool)
	var issues []ProposalIssue
	for i, c := range cases {
		issue := ProposalIssue{Position: i + 1}
		if caseIDPattern.MatchString(c.ID) {
			issue.ID = c.ID
		}
		digest := jsonDigest(c.Steps)
		switch {
		case issue.ID == "":
			issue.Reason = "invalid_case_id"
		case ids[c.ID]:
			issue.Reason = "repeated_case_id"
		case !validCase(c, catalog, required):
			issue.Reason = "invalid_action_or_scope"
		case actions[digest]:
			issue.Reason = "duplicate_actions"
		}
		if issue.Reason != "" {
			issues = append(issues, issue)
		}
		ids[c.ID], actions[digest] = true, true
	}
	return issues
}

func freezeHoldouts(cases []Case, tests []FrozenCase, catalog Catalog, required []Operation) ([]FrozenCase, error) {
	if len(cases) > maxCases {
		return nil, errors.New("holdout_case_count")
	}
	seenIDs, seenActions := make(map[string]bool), make(map[string]bool)
	for _, test := range tests {
		seenIDs[test.Case.ID], seenActions[test.Digest] = true, true
	}
	var frozen []FrozenCase
	for _, c := range cases {
		digest := jsonDigest(c.Steps)
		if !caseIDPattern.MatchString(c.ID) || seenIDs[c.ID] || seenActions[digest] || !validCase(c, catalog, required) {
			return nil, errors.New("invalid_or_overlapping_holdout")
		}
		seenIDs[c.ID], seenActions[digest] = true, true
		frozen = append(frozen, FrozenCase{Case: cloneCase(c), Digest: digest})
	}
	return frozen, nil
}

func suiteDigest(catalog Catalog, scope []Operation, tests []FrozenCase, holdouts ...FrozenCase) string {
	return jsonDigest(struct {
		Version  int
		Catalog  Catalog
		Scope    []Operation
		Cases    []FrozenCase
		Holdouts []FrozenCase `json:",omitempty"`
	}{suiteEncodingVersion, catalog, scope, tests, holdouts})
}

func validCase(c Case, catalog Catalog, scope []Operation) bool {
	return validProgram(c, catalog, scope, false)
}

func validProgram(c Case, catalog Catalog, scope []Operation, allowPrefix bool) bool {
	if len(c.Steps) == 0 || len(c.Steps) > maxSteps && !validConnected(c, connectedLayout(catalog, scope), allowPrefix) {
		return false
	}
	insertCounts := make(map[string]int)
	exactClocks := connectedClocks(catalog, c)
	for i, action := range c.Steps {
		table, ok := catalog.table(action.Table)
		setupInsert := action.Op == Insert && i < len(c.Steps)-1
		if !ok || (!setupInsert && !slices.Contains(scope, action.Op)) {
			return false
		}
		switch action.Op {
		case Insert:
			if action.Values == nil || action.Where != nil {
				return false
			}
		case Update:
			if len(action.Values) == 0 || len(action.Where) == 0 {
				return false
			}
		case Delete:
			if action.Values != nil || len(action.Where) == 0 {
				return false
			}
		}
		// Independent UUID generators choose different values in each
		// database. Bind a concrete UUID rather than hiding it in snapshots.
		if action.Op == Insert {
			for _, col := range table.ColumnFacts {
				if col.HasDefault {
					shape, _ := columnTypedShape(catalog.Engine, col)
					if _, ok := action.Values[col.Name]; (shape.special == "uuid" || shape.special == "uuid_char") && !ok {
						return false
					}
				}
			}
		}
		for name := range action.Values {
			if col, ok := columnFact(table, name); ok && col.Computed != "" {
				return false
			}
		}
		for part, fields := range []map[string]Value{action.Values, action.Where} {
			for column, value := range fields {
				// A presence-only timestamp in the recorded snapshot is a
				// sentinel, never the actual value of the inserted row.
				if value.Kind == Reference && !exactClocks[[2]string{value.From, value.Column}] {
					from, _ := catalog.table(value.From)
					if f, ok := columnFact(from, value.Column); ok && columnClockDefault(catalog.Engine, f) {
						return false
					}
				}
				if !slices.Contains(table.Columns, column) || !validInput(value, catalog, insertCounts) || !actionValueAllowed(catalog.Engine, table, column, value) ||
					!referenceTypeAllowed(catalog, table, column, value) && !(part == 1 && connected(c) && ownGeneratedSelector(catalog.Engine, table, column, value)) {
					return false
				}
			}
		}
		if action.Op == Insert {
			insertCounts[action.Table]++
		}
	}
	return true
}

func validInput(v Value, catalog Catalog, insertCounts map[string]int) bool {
	switch v.Kind {
	case Null:
		return v.Text == "" && v.From == "" && v.Column == ""
	case Number:
		return validNumber(v.Text) && v.From == "" && v.Column == ""
	case Int64:
		_, err := strconv.ParseInt(v.Text, 10, 64)
		return err == nil && validNumber(v.Text) && v.From == "" && v.Column == ""
	case Text, Bytes, Date, Time, LocalTimestamp, Boolean, OffsetTimestamp:
		return v.From == "" && v.Column == "" && typedLexical(v.Kind, v.Text)
	case Reference:
		table, ok := catalog.table(v.From)
		return v.Text == "" && ok && insertCounts[v.From] == 1 && slices.Contains(table.Columns, v.Column)
	default:
		return false
	}
}

func decodeProposal(raw string) ([]Case, error) {
	return decodeTestProposal(raw, false)
}

func decodeTestProposal(raw string, structured bool) ([]Case, error) {
	if len(raw) > maxProposalBytes || !utf8.ValidString(raw) {
		return nil, errors.New("proposal_size_or_encoding")
	}
	// Go's normal JSON decoder accepts duplicate keys. Walk the tokens first
	// with a depth bound, then decode the allowed fields and exact numbers.
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.UseNumber()
	if err := checkJSONValue(decoder, 0); err != nil {
		return nil, errors.New("invalid_json")
	}
	if _, err := decoder.Token(); err != io.EOF {
		return nil, errors.New("invalid_json")
	}

	envelope, err := object([]byte(raw), "cases")
	if err != nil {
		return nil, err
	}
	var cases []json.RawMessage
	if err := json.Unmarshal(envelope["cases"], &cases); err != nil || len(cases) < 1 || len(cases) > maxWireCases {
		return nil, errors.New("case_count_or_shape")
	}
	result := make([]Case, 0, len(cases))
	for _, rawCase := range cases {
		fields, err := object(rawCase, "id", "steps")
		if err != nil {
			return nil, err
		}
		var c Case
		var steps []json.RawMessage
		if json.Unmarshal(fields["id"], &c.ID) != nil || json.Unmarshal(fields["steps"], &steps) != nil || len(steps) < 1 || len(steps) > maxSteps {
			return nil, errors.New("case_shape")
		}
		for _, rawAction := range steps {
			action, err := decodeAction(rawAction, structured)
			if err != nil {
				return nil, err
			}
			c.Steps = append(c.Steps, action)
		}
		result = append(result, c)
	}
	return result, nil
}

func object(raw []byte, names ...string) (map[string]json.RawMessage, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil || fields == nil {
		return nil, errors.New("expected_object")
	}
	for name := range fields {
		if !slices.Contains(names, name) {
			return nil, errors.New("unknown_field")
		}
	}
	return fields, nil
}

func decodeAction(raw []byte, structured bool) (Action, error) {
	fields, err := object(raw, "op", "table", "values", "where")
	if err != nil {
		return Action{}, err
	}
	var a Action
	if json.Unmarshal(fields["op"], &a.Op) != nil || json.Unmarshal(fields["table"], &a.Table) != nil {
		return a, errors.New("action_shape")
	}
	if a.Values, err = decodeValues(fields["values"], structured); err != nil {
		return a, err
	}
	a.Where, err = decodeValues(fields["where"], structured)
	return a, err
}

func decodeValues(raw []byte, structured bool) (map[string]Value, error) {
	if raw == nil {
		return nil, nil
	}
	var fields map[string]json.RawMessage
	if structured {
		var err error
		fields, err = decodeFieldList(raw)
		if err != nil {
			return nil, err
		}
	} else if err := json.Unmarshal(raw, &fields); err != nil || fields == nil {
		return nil, errors.New("expected_values_object")
	}
	result := make(map[string]Value, len(fields))
	for column, rawValue := range fields {
		text := strings.TrimSpace(string(rawValue))
		switch {
		case text == "null":
			result[column] = Value{Kind: Null}
		case validNumber(text):
			result[column] = Value{Kind: Number, Text: text}
		case strings.HasPrefix(text, "{"):
			fields, err := object(rawValue, "from", "column", "bind", "value")
			if err != nil || len(fields) != 2 {
				return nil, errors.New("tagged_value_shape")
			}
			if fields["bind"] != nil {
				var kind string
				value := Value{}
				if json.Unmarshal(fields["bind"], &kind) != nil || !boundKind(ValueKind(kind)) ||
					!decodeBoundText(fields["value"], &value.Text) {
					return nil, errors.New("binding_shape")
				}
				value.Kind = ValueKind(kind)
				result[column] = value
			} else {
				value := Value{Kind: Reference}
				if json.Unmarshal(fields["from"], &value.From) != nil || json.Unmarshal(fields["column"], &value.Column) != nil {
					return nil, errors.New("reference_shape")
				}
				result[column] = value
			}
		default:
			return nil, errors.New("unsupported_value")
		}
	}
	return result, nil
}

func checkJSONValue(decoder *json.Decoder, depth int) error {
	if depth > 12 {
		return errors.New("excessive JSON depth")
	}
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	if token != json.Delim('{') && token != json.Delim('[') {
		return nil
	}

	if token == json.Delim('{') {
		keys := make(map[string]bool)
		for decoder.More() {
			key, err := decoder.Token()
			if err != nil {
				return err
			}
			name, ok := key.(string)
			if !ok || keys[name] {
				return errors.New("duplicate or invalid key")
			}
			keys[name] = true
			if err := checkJSONValue(decoder, depth+1); err != nil {
				return err
			}
		}
	} else {
		for decoder.More() {
			if err := checkJSONValue(decoder, depth+1); err != nil {
				return err
			}
		}
	}
	if _, err := decoder.Token(); err != nil {
		return fmt.Errorf("incomplete container: %w", err)
	}
	return nil
}

// encoding/json replaces unpaired surrogates with U+FFFD. Synthetic text
// evidence must preserve the caller's exact Unicode sequence.
func decodeBoundText(raw []byte, out *string) bool {
	data := strings.TrimSpace(string(raw))
	return strings.HasPrefix(data, `"`) && json.Unmarshal(raw, out) == nil && validJSONUnicode(data)
}

// validJSONUnicode checks syntactically valid JSON before a decoded value
// is used for comparison. A backslash in JSON can occur only in a string,
// so this also covers object keys and nested strings in document bindings.
func validJSONUnicode(data string) bool {
	if !utf8.ValidString(data) {
		return false
	}
	for i := 0; i+1 < len(data); i++ {
		if data[i] != 92 {
			continue
		}
		i++
		if data[i] != 'u' {
			continue
		}
		if i+5 > len(data) {
			return false
		}
		first, _ := strconv.ParseUint(data[i+1:i+5], 16, 16)
		i += 4
		if first < 0xD800 || first > 0xDFFF {
			continue
		}
		if first >= 0xDC00 || i+6 >= len(data) || data[i+1] != 92 || data[i+2] != 'u' {
			return false
		}
		second, _ := strconv.ParseUint(data[i+3:i+7], 16, 16)
		if second < 0xDC00 || second > 0xDFFF {
			return false
		}
		i += 6
	}
	return true
}
