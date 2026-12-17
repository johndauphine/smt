//go:build smt_scratch_integration

package migration

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

type crmPin struct{ Path, Digest string }
type crmInput struct {
	Suite, DDL crmPin
}
type crmPlan struct {
	source, script string
	spec           crmSpec
	cases          []Case
	program        parsedDDL
}

func crmRead(t *testing.T, path string, out any) []byte {
	t.Helper()
	info, err := os.Lstat(path)
	if err != nil || !filepath.IsAbs(path) || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() > 1<<20 {
		t.Fatal("missing or unsafe private input")
	}
	raw, err := os.ReadFile(path)
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err != nil || len(raw) > 1<<20 || checkJSONValue(decoder, 0) != nil || strictEvidenceJSON(raw, out) != nil {
		t.Fatal("invalid full CRM input")
	}
	return raw
}
func crmLoad(t *testing.T, c QualificationCell, pin crmPin, role Role, fixture string) string {
	t.Helper()
	var d fullResponse
	raw := crmRead(t, pin.Path, &d)
	r := d.Response
	if sha(string(raw)) != pin.Digest || d.Source != c.Source || d.Target != c.Target || d.Fixture != sha(fixture) || d.Role != role ||
		d.Model != os.Getenv("SMT_AI_OPENAI_ACCEPTANCE_MODEL") || d.Model == "" || r.Call.Model != d.Model || r.Call.Role != role ||
		!confirmedOpenAIModel(d.Model, r.Call.ReportedModel) || r.Call.Finish != "completed" || r.Call.Failure != "" || r.ColumnLists != (role == TestAuthor) {
		t.Fatal("full CRM request digest, fixture or role mismatch")
	}
	return r.Content
}
func crmPlanFor(t *testing.T, c QualificationCell, in crmInput) crmPlan {
	t.Helper()
	src, spec := crmSource(t, c.Source)
	suite := crmLoad(t, c, in.Suite, TestAuthor, src)
	cs, err := decodeTestProposal(suite, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := crmValidateActions(spec, cs); err != nil {
		t.Fatal(err)
	}
	ddl := crmLoad(t, c, in.DDL, Translator, src)
	program, err := parseFullCRM(c.Target, ddl, spec)
	if err != nil {
		t.Fatal(err)
	}
	return crmPlan{src, ddl, spec, cs, program}
}

func crmPK(table string) []string {
	switch strings.ReplaceAll(strings.ToLower(table), "_", "") {
	case "orderitems":
		return []string{"line_no", "order_id"}
	case "customertags":
		return []string{"customer_id", "tag_id"}
	default:
		return []string{"id"}
	}
}
func crmBound(v Value) bool {
	if typedLexical(v.Kind, v.Text) {
		return true
	}
	// SQL Server TIME and DATETIME2 can preserve seven fractional digits.
	if v.Kind != Time && v.Kind != LocalTimestamp {
		return false
	}
	_, frac, ok := strings.Cut(v.Text, ".")
	return ok && len(frac) == 7 && ddlDigit(frac[6]) && typedLexical(v.Kind, v.Text[:len(v.Text)-1])
}
func crmValidateActions(spec crmSpec, cases []Case) error {
	if len(cases) != 15 || len(spec.tables) != 15 {
		return fmt.Errorf("expected all 15 table cases")
	}
	ops := []Operation{Insert, Update, Update, Delete}
	for i, c := range cases {
		table := spec.tables[i]
		if c.ID != strings.ToLower(table.name) || len(c.Steps) != 4 {
			return fmt.Errorf("expected four steps on %s", table.name)
		}
		keys := crmPK(table.name)
		for j, a := range c.Steps {
			if a.Table != table.name || a.Op != ops[j] ||
				j == 0 && len(a.Where) != 0 || j > 0 && !slices.Equal(sortedKeys(a.Where), keys) || j == 3 && len(a.Values) != 0 || j != 3 && len(a.Values) == 0 || j == 2 && len(a.Values) != 1 {
				return fmt.Errorf("invalid %s action %d", table.name, j+1)
			}
			for _, v := range a.Where {
				if v.Kind != Number || v.Text != "1" {
					return fmt.Errorf("invalid selector %s", table.name)
				}
			}
			for col, v := range a.Values {
				if !slices.Contains(table.columns, col) || col == "id" || j != 0 && slices.Contains(keys, col) || j == 2 && v.Kind != Null {
					return fmt.Errorf("invalid assignment on %s.%s", a.Table, col)
				}
				if v.Kind != Null && !(v.Kind == Number && validNumber(v.Text)) && !crmBound(v) {
					return fmt.Errorf("invalid value binding on %s.%s", a.Table, col)
				}
			}
		}
	}
	return nil
}

func crmPlans(t *testing.T, run func(*testing.T, QualificationCell, crmPlan)) {
	t.Helper()
	path := os.Getenv("SMT_AI_FULL_CRM_INPUT")
	if path == "" {
		t.Skip("requires pinned CRM model outputs")
	}
	var inputs map[string]crmInput
	raw := crmRead(t, path, &inputs)
	if sha(string(raw)) != os.Getenv("SMT_AI_FULL_CRM_SHA256") {
		t.Fatal("expected independent full CRM input digest")
	}
	if len(inputs) != 9 {
		t.Fatal("all nine direction pins required")
	}
	for _, c := range QualificationMatrix() {
		id := c.Source + "_to_" + c.Target
		t.Run(id, func(t *testing.T) {
			plan := crmPlanFor(t, c, inputs[id])
			t.Logf("Frozen %s suite=%s script=%s", id, jsonDigest(plan.cases), sha(plan.script))
			if run != nil {
				run(t, c, plan)
			}
		})
	}
}

func TestFullCRMValidate(t *testing.T) { crmPlans(t, nil) }

func TestFullCRMPolicy(t *testing.T) {
	for _, engine := range []string{"postgres", "mysql", "mssql"} {
		t.Run(engine, func(t *testing.T) {
			_, spec := crmSource(t, engine)
			var statements []string
			for _, tbl := range spec.tables {
				var fields []string
				for _, col := range tbl.columns {
					fields = append(fields, col+" INT")
				}
				statements = append(statements, "CREATE TABLE "+strings.ToLower(tbl.name)+" ("+strings.Join(fields, ", ")+");")
			}
			// These are parser probes only. Structural checks are independent.
			s := strings.Join(statements, "\n")
			program, err := parseFullCRM(engine, s, spec)
			if err != nil || len(program.spans) != 15 {
				t.Fatal(err)
			}
			for i, span := range program.spans {
				if s[span.Start:span.End] != statements[i] {
					t.Fatal("statement span changed")
				}
			}
			if engine == "mysql" {
				// PostgreSQL can reproduce the fixture's nonunique MySQL KEYs
				// only as separate, schema-local statements.
				pg := s
				for _, idx := range spec.indexes {
					pg += "\nCREATE INDEX " + idx.name + " ON " + idx.table + " (" + idx.col + ");"
				}
				compiled, err := parseFullCRM("postgres", pg, spec)
				if err != nil || len(compiled.spans) != 30 || len(compiled.createAt) != 15 {
					t.Fatalf("fixture index program: %v", err)
				}
				for _, bad := range []string{s, strings.Replace(pg, "ON departments", "ON companies", 1), strings.Replace(pg, "idx_dept_parent", "idx_other", 1), strings.Replace(pg, "(parent_id)", "(lower(parent_id))", 1), pg + " CREATE INDEX idx_other ON companies (id);"} {
					if _, err := parseFullCRM("postgres", bad, spec); err == nil {
						t.Fatal("admitted an unexpected index program")
					}
				}
			}
			for _, bad := range []string{
				s + " SELECT 1;", s + "--", s + " /* tail */", s[:len(s)-1], s + statements[0],
				strings.Join(statements[:14], "\n"), strings.Replace(s, "companies", "other.companies", 1),
				strings.Replace(s, "id INT", "id INT, extra INT", 1),
				strings.Replace(s, "id INT", "id INT DEFAULT (SELECT 1)", 1),
				strings.Replace(s, "id INT", "id INT DEFAULT untrusted()", 1),
				strings.Replace(s, "id INT", "id INT CHECK (other_field = 1)", 1),
				strings.Replace(s, "id INT", "id INT REFERENCES type_smoke(id)", 1),
				strings.Replace(s, "id INT", "id INT DEFAULT 'x; DROP TABLE t'", 1),
				strings.Replace(s, "id INT", "id INT /*! SELECT 1 */", 1),
				strings.Replace(s, "id INT", "id INT CHECK (id = 1) EXEC bad", 1),
				strings.Replace(s, "id INT", "id INT DEFAULT "+strings.Repeat("(", 40)+"1"+strings.Repeat(")", 40), 1),
			} {
				if _, err := parseFullCRM(engine, bad, spec); err == nil {
					t.Fatalf("unsafe or incomplete script accepted in %s", engine)
				}
			}
		})
	}
}
