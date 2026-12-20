package migration

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"github.com/johndauphine/smt/internal/logging"
)

// Discard a rejected proposal before asking for another. Only bounded static
// diagnostics from the public catalog and protocol can cross this boundary.
// In particular, the author never sees controls, holdouts or observations.
// The one exception is connectedRepair's feedback, which names only the
// position of a connected step the author chose, never what was observed.
func proposeTests(ctx context.Context, b *Bundle, author Model, repairs int) ([]Case, error) {
	r := &b.Report
	// fallback is the last proposal that failed only advisory checks. A
	// repair spent on advisory findings must never cost the run: if the
	// replacement fails, the run goes on with this proposal instead.
	var fallback []Case
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		req := modelRequest(*b, TestAuthor, nil)
		req.Instructions += mapFields
		if n := len(r.TestRepairs); n != 0 {
			last := r.TestRepairs[n-1]
			req.TestFeedback = &last
		}
		r.TestCalls++
		proposal, err := callModel(ctx, r, author, req)
		if err != nil {
			return nil, providerRunError(ctx, TestAuthor, err)
		}
		cases, err := decodeTestProposal(proposal.Content, proposal.ColumnLists)
		if err == nil && b.TargetNames.Profile.sharedProjection() {
			if issue := reviewSharedCases(cases, b.Catalog, b.TargetNames.Profile); issue.Issue != "" {
				if len(r.TestRepairs) < repairs {
					r.TestRepairs = append(r.TestRepairs, issue)
					continue
				}
				if fallback != nil {
					return fallback, nil
				}
				return nil, &RunError{StageProposal, issue.Issue}
			}
		}
		if layout := proposalLayout(b.Catalog, r.Required); len(layout) > 0 && err == nil {
			// Reply positions of the rejection cases, for feedback.
			var positions []int
			for i, c := range cases {
				if strings.HasPrefix(c.ID, rejectionPrefix) {
					positions = append(positions, i+1)
				}
			}
			connected, finding := connectProposal(cases, layout)
			if finding.Issue == "" {
				for i, test := range connected {
					finding = reviewMutationInputs(b.Catalog, test, b.TargetNames.Profile)
					if finding.Issue != "" {
						if i > 0 {
							finding.CasePosition = positions[i-1]
						}
						break
					}
				}
			}
			if finding.Issue == "" {
				// Only the scenario's findings are fatal, as before.
				finding = reviewProposal(connected[:1], b.Catalog, r.Required)
			}
			if finding.Issue == "" {
				// Rejection cases are reviewed like independent cases: an
				// invalid one is dropped, and any other finding, like gap
				// coverage, is advisory. It spends a repair if one is left.
				cases, positions = keepValidRejections(connected, positions, b.Catalog, r.Required)
				advisory := reviewProposal(cases, b.Catalog, r.Required)
				if advisory.CasePosition > 1 {
					advisory.CasePosition = positions[advisory.CasePosition-2]
				}
				if advisory.Issue == "" {
					advisory = gapCoverageFinding(cases, r.Gaps)
				}
				if advisory.Issue != "" && len(r.TestRepairs) < repairs {
					fallback = cases
					r.TestRepairs = append(r.TestRepairs, advisory)
					continue
				}
				return cases, nil
			}
			if len(r.TestRepairs) >= repairs {
				if fallback != nil {
					logging.Debug("test proposal: replacement failed %s; keeping the previous proposal", finding.Issue)
					return fallback, nil
				}
				return nil, &RunError{StageProposal, finding.Issue}
			}
			r.TestRepairs = append(r.TestRepairs, finding)
			continue
		}
		if err == nil && len(cases) > maxCases {
			// The wire allows rejection cases beyond maxCases only beside a
			// connected scenario.
			err = errors.New("case_count_or_shape")
		}
		if len(r.TestRepairs) < repairs {
			var finding TestFeedback
			if err != nil {
				// The decoder returns only fixed protocol codes.
				finding.Issue = err.Error()
			} else if finding = reviewProposal(cases, b.Catalog, r.Required); finding.Issue == "" {
				if finding = gapCoverageFinding(cases, r.Gaps); finding.Issue != "" {
					fallback = cases
				}
			}
			if finding.Issue != "" {
				r.TestRepairs = append(r.TestRepairs, finding)
				continue
			}
		}
		if err != nil {
			if fallback != nil {
				logging.Debug("test proposal: replacement failed %s; keeping the previous proposal", err.Error())
				return fallback, nil
			}
			return nil, &RunError{StageProposal, err.Error()}
		}
		if fallback != nil && reviewProposal(cases, b.Catalog, r.Required).Issue != "" {
			// The replacement for an advisory repair is worse than the
			// proposal it replaces: keep the earlier one.
			logging.Debug("test proposal: replacement has a static finding; keeping the previous proposal")
			return fallback, nil
		}
		// The final proposal goes through normal freezing and real source
		// observation even if it may still have a coverage gap.
		return cases, nil
	}
}

// This is a pre-freeze planning check, never evidence of a successful write.
func reviewProposal(cases []Case, catalog Catalog, required []Operation) TestFeedback {
	for _, issue := range proposalIssues(cases, catalog, required) {
		if issue.Reason != "duplicate_actions" {
			return TestFeedback{Issue: issue.Reason, CasePosition: issue.Position}
		}
	}
	planned := make(map[[2]string]bool)
	for i, c := range cases {
		for j, step := range c.Steps {
			if nullProbe(c, j) {
				continue
			}
			table, _ := catalog.table(step.Table)
			negative := false
			for _, col := range table.ColumnFacts {
				v, supplied := step.Values[col.Name]
				// An explicit identity probe is useful as a final rejection,
				// but cannot set up dependent writes on a generated-always key.
				identity := col.Identity != nil && (col.Identity.Mode == "always" || col.Identity.Mode == "identity")
				var code string
				switch {
				case identity && supplied:
					code = "generated_identity_in_setup"
				case !col.Nullable && supplied && v.Kind == Null:
					code = "null_in_nonnullable_setup"
				case step.Op == Insert && !supplied && !col.Nullable && !col.HasDefault && col.Identity == nil && col.Computed == "":
					code = "missing_required_column_in_setup"
				default:
					continue
				}
				negative = true
				if j < len(c.Steps)-1 {
					return TestFeedback{Issue: code, CasePosition: i + 1, Step: j + 1, Table: table.Name, Column: col.Name, Operation: step.Op}
				}
			}
			if !negative {
				planned[[2]string{step.Table, string(step.Op)}] = true
			}
		}
	}
	if _, finding := emailControls(catalog, required, cases); finding.Issue != "" {
		return finding
	}
	for _, op := range required {
		for _, table := range catalog.Tables {
			if !planned[[2]string{table.Name, string(op)}] {
				return TestFeedback{Issue: "missing_direct_positive_write", Table: table.Name, Operation: op}
			}
		}
	}
	return TestFeedback{}
}

// Structured Outputs requires closed objects. Encode dynamic column maps as
// lists on the wire so omission, null, exact numbers and tags remain distinct.
func proposalSchema(required []Operation) map[string]any {
	type schema = map[string]any
	object := func(properties schema, keys ...string) schema {
		return schema{"type": "object", "properties": properties, "required": keys, "additionalProperties": false}
	}
	array := func(item schema, min int) schema { return schema{"type": "array", "items": item, "minItems": min} }
	text := schema{"type": "string"}
	reference := object(schema{"from": text, "column": text}, "from", "column")
	binding := object(schema{"bind": schema{"type": "string", "enum": []ValueKind{Int64, Text, Bytes, Date, Time, LocalTimestamp, Boolean, OffsetTimestamp}}, "value": text}, "bind", "value")
	value := schema{"anyOf": []schema{{"type": "number"}, {"type": "null"}, reference, binding}}
	field := object(schema{"column": text, "value": value}, "column", "value")
	var actions []schema
	for _, op := range []Operation{Insert, Update, Delete} {
		if op != Insert && !slices.Contains(required, op) {
			continue
		}
		props := schema{"op": schema{"type": "string", "enum": []Operation{op}}, "table": text}
		keys := []string{"op", "table"}
		if op != Delete {
			minimum := 0
			if op == Update {
				minimum = 1
			}
			props["values"] = array(field, minimum)
			keys = append(keys, "values")
		}
		if op != Insert {
			props["where"] = array(field, 1)
			keys = append(keys, "where")
		}
		actions = append(actions, object(props, keys...))
	}
	steps := array(schema{"anyOf": actions}, 1)
	steps["maxItems"] = maxSteps
	cases := array(object(schema{"id": schema{"type": "string", "pattern": caseIDPattern.String()}, "steps": steps}, "id", "steps"), 1)
	cases["maxItems"] = maxWireCases
	return object(schema{"cases": cases}, "cases")
}

func decodeFieldList(raw []byte) (map[string]json.RawMessage, error) {
	var list []json.RawMessage
	if json.Unmarshal(raw, &list) != nil || list == nil {
		return nil, errors.New("expected_field_array")
	}
	out := make(map[string]json.RawMessage, len(list))
	for _, entry := range list {
		fields, err := object(entry, "column", "value")
		var name string
		if err != nil || len(fields) != 2 || !decodeBoundText(fields["column"], &name) || name == "" || fields["value"] == nil {
			return nil, errors.New("invalid_column_value_pair")
		}
		if _, seen := out[name]; seen {
			return nil, errors.New("duplicate_column")
		}
		out[name] = fields["value"]
	}
	return out, nil
}
