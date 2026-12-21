package migration

import (
	"slices"
	"strings"
	"testing"
)

func checkedCatalog(engine, definition string) Catalog {
	c := neutralCommerce(engine, "lab")
	field := c.Tables[0].ColumnFacts[2]
	field.Name, field.Ordinal = "label", 1
	if engine == "mysql" {
		field.Collation = "utf8mb4_unicode_ci"
	}
	other := field
	other.Name, other.Ordinal = "other", 2
	c.Tables = []Table{normalizeTable(Table{Name: "items", ColumnFacts: []ColumnFact{field, other},
		Objects: []CatalogObject{{Name: "ck_label", Kind: CheckObject, Definition: definition, Enabled: true, Trusted: true}}})}
	c.Description = describeCatalog(c)
	return c
}

const emailCheck = `CHECK (((label)::text ~ '^[^@\s]+@[^@\s]+\.[^@\s]+$'::text))`

func TestCheckedTextRenderingAndReadBack(t *testing.T) {
	for _, tc := range []struct{ engine, check, kind, value, clause string }{
		{"mssql", "([label]=upper([label]))", "upper", "AB12", "COLLATE SQL_Latin1_General_CP1_CI_AS"},
		{"mysql", "(label = upper(label))", "upper", "AB12", "CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci"},
		{"postgres", "CHECK (((label)::text = lower((label)::text)))", "lower", "abc-1", "lower"},
		{"postgres", emailCheck, "email", "A.B+1@host.test", emailPOSIX},
	} {
		t.Run(tc.engine+"_"+tc.kind, func(t *testing.T) {
			c := checkedCatalog(tc.engine, tc.check)
			if g := assessFacts(c); len(g) != 0 {
				t.Fatal(g)
			}
			if len(typedDefaultGaps(c)) == 0 {
				t.Fatal("whole script admitted a hybrid domain")
			}
			for _, dst := range []string{"mssql", "mysql", "postgres"} {
				if typedPairAllowed(c, dst) != (dst == tc.engine) {
					t.Fatalf("unexpected pair decision for %s", dst)
				}
			}
			description, err := hybridDescription(c)
			if err != nil || !strings.Contains(description, "checked_"+tc.kind) || !strings.Contains(description, `"Collation":"neutral"`) {
				t.Fatalf("description %v %s", err, description)
			}
			v := Value{Kind: Text, Text: tc.value}
			if !actionValueAllowed(tc.engine, c.Tables[0], "label", v) || actionValueAllowed(tc.engine, c.Tables[0], "other", v) {
				t.Fatal("incorrect scoped value domain")
			}
			if actionValueAllowed(tc.engine, c.Tables[0], "label", Value{Kind: Text, Text: "x' OR 1"}) {
				t.Fatal("unrelated character admitted")
			}
			profile := c.Profile
			profile.Namespace = ""
			names, err := FreezeNames(c, profile, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := renderDeterministicProgram(c, profile); err == nil {
				t.Fatal("deterministic verification bypassed hybrid text rules")
			}
			if _, _, err := renderSourceStatements(c, names, false); err == nil {
				t.Fatal("non-hybrid reference changed collation")
			}
			src, _, err := renderSourceStatements(c, names, true)
			if err != nil || len(src) != 1 || !strings.Contains(strings.ToLower(src[0].sql), strings.ToLower(tc.clause)) {
				t.Fatalf("source %v %v", err, src)
			}
			p, err := renderHybridProgram(c, profile, nil)
			if err != nil || len(p.gaps) != 0 || !strings.Contains(strings.ToLower(p.script()), strings.ToLower(tc.clause)) {
				t.Fatalf("target %v %s", err, p.script())
			}
			seen := cloneCatalog(c)
			if tc.kind == "email" {
				seen.Tables[0].Objects[0].Definition = strings.ReplaceAll(emailCheck, emailRegex, emailPOSIX)
			}
			got, err := compareScratchCatalog(c, seen, names, true, nil)
			if err != nil || got.Fidelity != FidelityPass {
				t.Fatalf("read-back %v %v", got, err)
			}
			if tc.kind == "email" {
				seen.Tables[0].Objects[0].Definition = strings.ReplaceAll(emailCheck, emailRegex, "^.+@.+$")
			} else {
				seen.Tables[0].ColumnFacts[0].Collation = map[string]string{"mssql": sqlServerTextCollation, "mysql": mysqlTextCollation, "postgres": "other:en_US"}[tc.engine]
			}
			got, err = compareScratchCatalog(c, seen, names, true, nil)
			if err != nil || got.Fidelity == FidelityPass {
				t.Fatalf("lossy read-back %v %v", got, err)
			}
		})
	}
}

func TestCheckedCatalogRefusesBroaderPredicates(t *testing.T) {
	for _, def := range []string{
		"label = upper(other)", "upper(label) = 'abc'", "label LIKE '%@%'",
		strings.Replace(emailCheck, "::text", "::varchar(4)", 1),
		strings.Replace(emailCheck, emailRegex, "^.+@.+$", 1),
		strings.Replace(emailCheck, " ~ ", " !~ ", 1),
		emailCheck + " OR true",
	} {
		c := checkedCatalog("postgres", def)
		_, err := hybridDescription(c)
		if len(assessFacts(c)) == 0 && err == nil {
			t.Errorf("unrecognized predicate admitted %q", def)
		}
	}
	c := checkedCatalog("mssql", "label = upper(label)")
	c.Tables[0].ColumnFacts[0].Collation = "Latin1_General_CI_AS DROP"
	if len(assessFacts(c)) == 0 {
		t.Fatal("unsafe collation")
	}
	if _, err := renderHybridProgram(c, c.Profile, nil); err == nil {
		t.Fatal("unchecked collation reached renderer")
	}
	c = checkedCatalog("mssql", "label = upper(label)")
	c.Tables[0].Objects[0].Predicate = "label = upper(label)"
	if len(assessFacts(c)) == 0 {
		t.Fatal("case exception leaked into filters")
	}
}

func TestNativeIntroducersAndHexChecks(t *testing.T) {
	mysql := checkedCatalog("mysql", `(label = _latin1\'individual\' or (label in (_latin1\'company\',_latin1\'government\') and other is not null))`)
	if g := assessFacts(mysql); len(g) > 0 {
		t.Fatal(g)
	}
	text, ok := irCheckDescription("mysql", mysql.Tables[0], mysql.Tables[0].Objects[0].Definition)
	if !ok || strings.Contains(text, "_latin1") || !strings.Contains(text, "'government'") {
		t.Fatalf("identity %q", text)
	}
	for _, invalid := range []string{`_latin1\'A B\'`, `_other\'x\'`, `_utf8mb4\'a;select\'`} {
		if nativeCheckBody("mysql", invalid) != invalid {
			t.Fatalf("unexpected decode %q", invalid)
		}
	}
	for engine, def := range map[string]string{
		"mysql":    `((label is null) or regexp_like(label,_latin1\'^#[0-9A-Fa-f]{6}$\'))`,
		"mssql":    "([label] IS NULL OR [label] like '" + colorLike + "')",
		"postgres": "CHECK (((label IS NULL) OR (label ~ '" + colorRegex + "'::text)))",
	} {
		c := checkedCatalog(engine, def)
		col := &c.Tables[0].ColumnFacts[0]
		col.NativeType = map[string]string{"mysql": "char(7)", "mssql": "char", "postgres": "character(7)"}[engine]
		col.Length = pointer(7)
		tab := c.Tables[0]
		if g := assessFacts(c); len(g) > 0 {
			t.Fatalf("%s %v", engine, g)
		}
		if _, ok := irCheckDescription(engine, tab, def); !ok {
			t.Errorf("%s color could not render", engine)
		}
		if !actionValueAllowed(engine, tab, "label", Value{Kind: Text, Text: "#Aa90FF"}) || actionValueAllowed(engine, tab, "label", Value{Kind: Text, Text: "#fff"}) {
			t.Errorf("%s fixed color domain", engine)
		}
		if _, ok := irCheckDescription(engine, tab, strings.Replace(def, "label", "other", 1)); ok {
			t.Errorf("%s wrong NULL guard", engine)
		}
	}
}

func TestEmailControlsRequireNamedRejection(t *testing.T) {
	c := checkedCatalog("postgres", emailCheck)
	subject := Case{ID: "valid", Steps: []Action{{Table: "items", Op: Insert, Values: map[string]Value{"label": {Kind: Text, Text: "a@b.co"}, "other": {Kind: Text, Text: "abc"}}}}}
	cases := []Case{subject}
	scope := []Operation{Insert}
	probes, finding := emailControls(c, scope, cases)
	if finding.Issue != "" || len(probes) != 3 {
		t.Fatalf("%v %v", probes, finding)
	}
	if _, finding := emailControls(c, scope, nil); finding.Issue == "" {
		t.Fatal("missing positive insert")
	}
	var controls []Case
	for i, bad := range []string{"a@@b.co", "a@bxc", "a@b c.d"} {
		if probes[i].test.Steps[0].Values["label"].Text != bad || subject.Steps[0].Values["label"].Text != "a@b.co" {
			t.Fatal("incorrect mutation")
		}
		controls = append(controls, probes[i].test)
	}
	tests, _, err := freeze(cases, controls, c, scope)
	if err != nil {
		t.Fatal(err)
	}
	b := Bundle{Hybrid: true, Catalog: c, Tests: tests, Report: Report{Required: scope}}
	for _, test := range tests {
		step := StepObservation{Step: 1, Kind: Accepted}
		if test.Control {
			step.Kind = Rejected
			step.Reason = &Reason{RejectCheck, "items", "ck_label"}
		}
		b.Source = append(b.Source, ReferenceResult{First: []StepObservation{step}, Second: []StepObservation{step}})
	}
	if !emailEvidence(b) || countCases(b.Tests, b.Source, nil, 0).Eligible != 1 {
		t.Fatal("control evidence or score")
	}
	b.Source[1].First[0].Reason = &Reason{RejectCheck, "items", "other"}
	if emailEvidence(b) {
		t.Fatal("wrong reason passed")
	}
	b.Source[1].First[0] = b.Source[1].Second[0]
	b.Source[2].Second[0].Kind = Accepted
	if emailEvidence(b) {
		t.Fatal("accepted malformed email passed")
	}
	b.Source[2].Second[0].Kind = Rejected
	b.Tests = b.Tests[:len(tests)-1]
	b.Source = b.Source[:len(b.Source)-1]
	if emailEvidence(b) {
		t.Fatal("missing frozen control passed")
	}
}

func TestEmailSetupKeepsOnlyParents(t *testing.T) {
	test := Case{ID: connectedInsertID}
	for _, table := range []string{"region", "other", "companies", "tags", "records", "categories", "staff"} {
		action := Action{Op: Insert, Table: table, Values: map[string]Value{}}
		if table == "staff" {
			action.Values["email"] = Value{Kind: Text, Text: "a@b.co"}
			action.Values["parent"] = Value{Kind: Reference, From: "companies", Column: "id"}
		}
		if table == "companies" {
			action.Values["region"] = Value{Kind: Reference, From: "region", Column: "id"}
		}
		test.Steps = append(test.Steps, action)
	}
	base, step, ok := emailSetup([]Case{test}, "staff", "email")
	var tables []string
	for _, s := range base.Steps {
		tables = append(tables, s.Table)
	}
	if !ok || step != 7 || !slices.Equal(tables, []string{"region", "companies", "staff"}) {
		t.Fatal(tables, step)
	}
}

func TestCheckedEmailStaticRepair(t *testing.T) {
	c := checkedCatalog("postgres", emailCheck)
	b := Bundle{Catalog: c, Hybrid: true, Report: Report{Required: []Operation{Insert}, SourceEngine: c.Engine, TargetEngine: c.Engine}}
	const raw = `{"cases":[{"id":"good","steps":[{"op":"insert","table":"items","values":{"label":{"bind":"text","value":"user@example.org"},"other":{"bind":"text","value":"name"}}}]}]}`
	cases, err := proposeTests(t.Context(), &b, scratchFixtureModel(func(req ModelRequest) (string, error) {
		if req.Role != TestAuthor || req.Correction != nil || strings.Contains(req.Instructions, "a@@b.co") {
			t.Fatal("control leaked")
		}
		if req.TestFeedback == nil {
			return strings.Replace(raw, "user@example.org", "user", 1), nil
		}
		if f := req.TestFeedback; f.Issue != "email_control_setup_missing" || f.Table != "items" || f.Column != "label" {
			t.Fatalf("wrong feedback %+v", f)
		}
		return raw, nil
	}), 1)
	if err != nil || len(cases) != 1 || b.Report.TestCalls != 2 || cases[0].Steps[0].Values["label"].Text != "user@example.org" {
		t.Fatalf("repair %v %v", cases, err)
	}
}

func TestDefaultCheckLocaleMismatch(t *testing.T) {
	c := checkedCatalog("postgres", emailCheck)
	names, err := FreezeNames(c, c.Profile, nil)
	if err != nil {
		t.Fatal(err)
	}
	other := cloneCatalog(c)
	for i, setting := range other.Settings {
		if setting.Name == "lc_collate" {
			other.Settings[i].Value = "different"
		}
	}
	got, err := compareScratchCatalog(c, other, names, true, nil)
	if err != nil || got.Fidelity != FidelityDifference || !strings.Contains(got.Detail, "collation differs") {
		t.Fatalf("mismatched default locale: %v %v", got, err)
	}
}

func TestHybridWideDefaultVarchar(t *testing.T) {
	c := neutralCommerce("postgres", "lab")
	col := &c.Tables[0].ColumnFacts[2]
	col.NativeType, col.Length = "character varying(8000)", pointer(8000)
	names, err := FreezeNames(c, c.Profile, nil)
	if err != nil {
		t.Fatal(err)
	}
	src, _, err := renderSourceStatements(c, names, true)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(src, func(s programStatement) bool {
		return strings.Contains(s.sql, "VARCHAR(8000)") && !strings.Contains(s.sql, "VARCHAR(8000) COLLATE")
	}) {
		t.Fatal("lost wide neutral domain")
	}
}
