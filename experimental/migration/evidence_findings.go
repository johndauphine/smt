package migration

import (
	"fmt"
	"html"
	"io"
	"slices"
	"strings"
)

// WriteEvidenceFindings exposes concrete observed effects without assuming
// matching physical row order or giving raw driver messages to the operator.
func WriteEvidenceFindings(w io.Writer, b Bundle) {
	i := -1
	if b.Report.Selected != nil && *b.Report.Selected >= 0 && *b.Report.Selected < len(b.Report.Attempts) {
		i = *b.Report.Selected
	} else {
		for j := len(b.Report.Attempts) - 1; j >= 0; j-- {
			if len(b.Report.Attempts[j].Cases) > 0 {
				i = j
				break
			}
		}
	}
	if i >= 0 {
		writeCaseFindings(w, "Case", b.Report.Attempts[i].Cases, b.Source)
	}
	if b.Report.Holdout != nil {
		writeCaseFindings(w, "Held-out case", b.Report.Holdout.Cases, b.HoldoutSource)
	}
}

func writeCaseFindings(w io.Writer, label string, results []CaseResult, references []ReferenceResult) {
	for _, c := range results {
		if matched(c.Verdict) {
			continue
		}
		p := slices.IndexFunc(references, func(r ReferenceResult) bool { return r.ID == c.ID && r.Digest == c.Digest })
		if p < 0 || c.Step < 1 || c.Step > len(c.Target) || c.Step > len(references[p].First) {
			if c.Issue != "" {
				fmt.Fprintf(w, "%s %q evidence %q.\n", label, c.ID, c.Issue)
			}
			continue
		}
		a, z := references[p].First[c.Step-1], c.Target[c.Step-1]
		fmt.Fprintf(w, "%s %q step %d observed source %s and target %s.\n", label, c.ID, c.Step, effectDescription(a), effectDescription(z))
		for _, sourceTable := range a.Tables {
			j := slices.IndexFunc(z.Tables, func(q TableSnapshot) bool { return q.Table == sourceTable.Table })
			if j < 0 {
				continue
			}
			targetTable := z.Tables[j]
			if len(sourceTable.Rows) != len(targetTable.Rows) {
				fmt.Fprintf(w, "  %q rows observed: source %d, target %d.\n", sourceTable.Table, len(sourceTable.Rows), len(targetTable.Rows))
				continue
			}
			left := rowDifference(sourceTable.Rows, targetTable.Rows)
			right := rowDifference(targetTable.Rows, sourceTable.Rows)
			if len(left) == 1 && len(right) == 1 {
				for _, column := range sortedKeys(left[0]) {
					av, zv := left[0][column], right[0][column]
					if av != zv {
						fmt.Fprintf(w, "  %q.%q stored value: source %q, target %q.\n", sourceTable.Table, column, describeValue(av), describeValue(zv))
					}
				}
			} else if len(left) > 0 || len(right) > 0 {
				fmt.Fprintf(w, "  %q row multisets differ (%d source-only rows, %d target-only rows).\n", sourceTable.Table, len(left), len(right))
			}
		}
	}
}

func effectDescription(a StepObservation) string {
	if a.Reason != nil {
		return fmt.Sprintf("%q (%q on %q.%q)", a.Kind, a.Reason.Category, a.Reason.Table, a.Reason.Object)
	}
	return fmt.Sprintf("%q", a.Kind)
}

func describeValue(v Value) string {
	switch v.Kind {
	case Null:
		return "NULL"
	case Text, Bytes, Date, Time, LocalTimestamp, Boolean, OffsetTimestamp:
		return string(v.Kind) + " " + v.Text
	default:
		return v.Text
	}
}

func rowDifference(a, b []map[string]Value) []map[string]Value {
	count := make(map[string]int, len(b))
	for _, row := range b {
		count[jsonDigest(row)]++
	}
	var remaining []map[string]Value
	for _, row := range a {
		h := jsonDigest(row)
		if count[h] > 0 {
			count[h]--
			continue
		}
		remaining = append(remaining, row)
	}
	return remaining
}

func evidenceMarkdown(b Bundle) []byte {
	r := b.Report
	var findings strings.Builder
	WriteEvidenceFindings(&findings, b)
	var out strings.Builder
	out.WriteString("# Experimental migration evidence\n\n")
	legacy := b.Version == legacyBundleVersion
	if legacy {
		// Version 2 reports are retained byte-for-byte for integrity checks.
		fmt.Fprintf(&out, "Run %s from %s to %s recorded **%s**.\n\n",
			html.EscapeString(r.RunID), html.EscapeString(r.SourceEngine), html.EscapeString(r.TargetEngine), html.EscapeString(string(r.Outcome)))
		fmt.Fprintf(&out, "Required operations %s. Untested operations %s.\n\n", html.EscapeString(fmt.Sprint(r.Required)), html.EscapeString(fmt.Sprint(r.Untested)))
	} else {
		writeMarkdownLiteral(&out, fmt.Sprintf("Run %s from %s to %s recorded %s.\nRequired operations %s. Untested operations %s.",
			r.RunID, r.SourceEngine, r.TargetEngine, r.Outcome, r.Required, r.Untested))
		// A Verify run says who wrote its candidate, so its evidence cannot
		// be read as model-authored. Plan reports are unchanged.
		if r.CandidateAuthor != "" {
			writeMarkdownLiteral(&out, fmt.Sprintf("Candidate written by %s; no translator calls.", r.CandidateAuthor))
		}
		// A hybrid run says which sites hold model-written fragments and
		// that no gap is verified yet, so incomplete cannot be misread.
		if b.Hybrid {
			writeMarkdownLiteral(&out, fmt.Sprintf("Hybrid program: SMT wrote every statement; the translator wrote fragments at %d gap sites.", len(r.Gaps)))
		}
	}
	if len(r.Gaps) != 0 {
		out.WriteString("## Gaps\n\n")
		var lines []string
		for _, g := range r.Gaps {
			lines = append(lines, fmt.Sprintf("%s %s on %q.%q (target %q.%q): %s, %s.", g.ID, g.Kind, g.Table, g.Site, g.TargetTable, g.TargetSite, g.Status, g.Reason))
		}
		writeMarkdownLiteral(&out, strings.Join(lines, "\n"))
	}
	fmt.Fprintf(&out, "%d matched, %d different, %d unverified, and %d excluded out of %d proposed cases.\n\n",
		r.Counts.Matched, r.Counts.Different, r.Counts.Unverified, r.Counts.Excluded, r.Counts.Proposed)
	fmt.Fprintf(&out, "%d eligible, %d verified on the source, and %d scored.\n\n",
		r.Counts.Eligible, r.Counts.VerifiedSource, r.Counts.Scored)
	if len(r.SourceCoverage) != 0 {
		out.WriteString("## Source coverage\n\n")
		for _, table := range r.SourceCoverage {
			line := fmt.Sprintf("%q accepted operations %v, with supplied columns %q, observed columns %q and %d attributable rejections. Constraints without a rejection %q.",
				table.Table, table.SuccessfulOperations, table.SuppliedColumns, table.ObservedColumns, len(table.Rejections), table.ConstraintsWithoutRejection)
			if legacy {
				out.WriteString(html.EscapeString(line) + "\n\n")
			} else {
				writeMarkdownLiteral(&out, line)
			}
		}
	}
	if r.Holdout != nil {
		c := r.Holdout.Counts
		fmt.Fprintf(&out, "Held-out cases recorded %d matched, %d different, and %d unverified.\n\n", c.Matched, c.Different, c.Unverified)
	}
	if findings.Len() > 0 {
		out.WriteString("## Exceptions\n\n")
		if legacy {
			out.WriteString(html.EscapeString(findings.String()))
		} else {
			writeMarkdownLiteral(&out, findings.String())
		}
	}
	if r.Stop != "" {
		if legacy {
			fmt.Fprintf(&out, "\nWorkflow stopped with %s.\n", html.EscapeString(r.Stop))
		} else {
			writeMarkdownLiteral(&out, fmt.Sprintf("Workflow stopped with %s.", r.Stop))
		}
	}
	return []byte(out.String())
}

// Indented code blocks keep arbitrary text inert in CommonMark, including
// link and image syntax. Indent every line after normalizing line endings.
func writeMarkdownLiteral(out *strings.Builder, text string) {
	text = strings.ReplaceAll(strings.ReplaceAll(text, "\r\n", "\n"), "\r", "\n")
	for line := range strings.SplitSeq(strings.TrimSuffix(text, "\n"), "\n") {
		out.WriteString("    ")
		out.WriteString(line)
		out.WriteByte('\n')
	}
	out.WriteByte('\n')
}
