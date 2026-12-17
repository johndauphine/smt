package migration

import (
	"context"
	"encoding/json"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
)

const matrixProbes = `{"cases":[
 {"id":"generated_default","steps":[{"op":"insert","table":"route","values":{}}]},
 {"id":"identity_rejection","steps":[{"op":"insert","table":"route","values":{"routeid":{"bind":"int64","value":"100"}}}]},
 {"id":"cascade_update","steps":[{"op":"insert","table":"route","values":{}},
    {"op":"insert","table":"stop","values":{"routeid":{"from":"route","column":"routeid"},"stopno":1,"routeactive":1,"cost":999999.99}},
    {"op":"update","table":"route","values":{"isactive":2},"where":{"routeid":{"from":"route","column":"routeid"}}}]},
 {"id":"cascade_delete","steps":[{"op":"insert","table":"route","values":{}},
    {"op":"insert","table":"stop","values":{"routeid":{"from":"route","column":"routeid"},"stopno":1,"routeactive":1,"cost":null}},
    {"op":"delete","table":"route","where":{"routeid":{"from":"route","column":"routeid"}}}]},
 {"id":"direct_update","steps":[{"op":"insert","table":"route","values":{}},
    {"op":"insert","table":"stop","values":{"routeid":{"from":"route","column":"routeid"},"stopno":1,"routeactive":1}},
    {"op":"update","table":"stop","values":{"cost":-999999.99},"where":{"stopno":1}}]},
 {"id":"direct_delete","steps":[{"op":"insert","table":"route","values":{}},
    {"op":"insert","table":"stop","values":{"routeid":{"from":"route","column":"routeid"},"stopno":1,"routeactive":1}},
    {"op":"delete","table":"stop","where":{"stopno":1}}]},
 {"id":"duplicate","steps":[{"op":"insert","table":"route","values":{}},
    {"op":"insert","table":"stop","values":{"routeid":{"from":"route","column":"routeid"},"stopno":1,"routeactive":1}},
    {"op":"insert","table":"stop","values":{"routeid":{"from":"route","column":"routeid"},"stopno":1,"routeactive":1}}]},
 {"id":"null_rejection","steps":[{"op":"insert","table":"route","values":{"isactive":null}}]},
 {"id":"composite_orphan","steps":[{"op":"insert","table":"route","values":{}},
    {"op":"insert","table":"stop","values":{"routeid":{"from":"route","column":"routeid"},"stopno":1,"routeactive":2}}]}
]}`

func matrixCatalog(engine, namespace string, identity bool) Catalog {
	c := syntheticRoutes(engine, namespace, identity)
	c.Provenance = "synthetic_qualification_routes"
	route, stop := &c.Tables[0], &c.Tables[1]
	key := CatalogObject{Name: "uq_route_active", Kind: UniqueObject, Columns: []string{"routeid", "isactive"}, Enabled: true, Trusted: true}
	if engine == "mssql" {
		key.Definition = "NONCLUSTERED"
	}
	route.Objects = append(route.Objects, key)
	active := route.ColumnFacts[1]
	active.Name, active.Ordinal, active.HasDefault, active.Default = "routeactive", 4, false, ""
	stop.ColumnFacts = append(stop.ColumnFacts, active)
	for i, obj := range stop.Objects {
		if obj.Kind == PrimaryObject {
			obj.Columns = []string{"routeid", "routeactive", "stopno"}
			stop.Objects[i] = obj
		}
		if obj.Kind == ForeignObject {
			obj.Columns, obj.RefColumns = []string{"routeid", "routeactive"}, []string{"routeid", "isactive"}
			obj.OnUpdate, obj.OnDelete = "CASCADE", "CASCADE"
			stop.Objects[i] = obj
		}
	}
	*route, *stop = normalizeTable(*route), normalizeTable(*stop)
	c.Description = describeCatalog(c)
	return c
}

type matrixObservation struct {
	Scenario string
	Outcome  Outcome
	Attempt  []Attempt
	Counts   CaseCounts
	Selected *int
	Replay   *Attempt
}

type matrixRecord struct {
	Version int
	Mode    string
	QualificationCell
	PrivilegeDenied bool
	Observations    []matrixObservation
}

func (r *matrixRecord) capture(scenario string, result Result) {
	report := result.Bundle.Report
	r.Observations = append(r.Observations, matrixObservation{scenario, report.Outcome, report.Attempts, report.Counts, report.Selected, report.Replay})
}

func (r matrixRecord) log(t *testing.T) {
	t.Helper()
	data, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("qualification evidence %s", data)
}

// matrixFixture uses an independent engine-native definition for the target.
// Changes to individual candidates exercise the parser and evaluator.
func matrixFixture(t *testing.T, source, target Catalog, profile EngineProfile) (string, string, string, string) {
	t.Helper()
	names, err := FreezeNames(target, profile, nil)
	if err != nil {
		t.Fatal(err)
	}
	good, err := renderSourceCopy(target, names)
	if err != nil {
		t.Fatal(err)
	}
	unsafe := good + "\nDROP TABLE route;"
	wrong := strings.Replace(good, "DEFAULT 1", "DEFAULT 2", 1)
	regression := strings.Replace(good, "ON DELETE CASCADE", "ON DELETE NO ACTION", 1)
	targetBinding, err := FreezeNames(source, profile, matrixOverrides(source.Engine, target.Engine))
	if err != nil {
		t.Fatal(err)
	}
	for _, candidate := range []string{good, wrong, regression} {
		if _, err := ParseScratchDDL(ValidationRequest{Catalog: source, Names: targetBinding, Script: candidate}); err != nil {
			t.Fatalf("positive matrix candidate never reaches rehearsal: %v", err)
		}
	}
	if _, err := ParseScratchDDL(ValidationRequest{Catalog: source, Names: targetBinding, Script: unsafe}); err == nil ||
		good == wrong || good == regression {
		t.Fatal("invalid matrix mutations")
	}
	return good, unsafe, wrong, regression
}

func matrixOverrides(source, target string) []NameBinding {
	if (source == "mysql") == (target == "mysql") {
		return nil
	}
	var overrides []NameBinding
	for _, table := range []string{"route", "stop"} {
		logical, physical := "pk_"+table, "PRIMARY"
		if source == "mysql" {
			logical, physical = physical, logical
		}
		overrides = append(overrides, NameBinding{"constraint", table, logical, physical})
	}
	return overrides
}

func matrixRequest(c QualificationCell, version string) Request {
	control := map[string]Value{"isactive": {Kind: Number, Text: "32767"}}
	if c.RequiresMySQLIdentity {
		control["routeid"] = Value{Kind: Int64, Text: "41"}
	}
	return Request{RunID: c.Source + "_" + c.Target, SourceEngine: c.Source, TargetEngine: c.Target,
		TargetProfile: EngineProfile{Engine: c.Target, Version: version},
		Scope:         Scope{Required: []Operation{Insert, Update, Delete}}, MaxAttempts: 4,
		TargetOverrides: matrixOverrides(c.Source, c.Target),
		Controls:        []Case{{ID: "max_smallint", Steps: []Action{{Op: Insert, Table: "route", Values: control}}}},
	}
}

func exerciseMatrix(t *testing.T, req Request, deps Dependencies, good, unsafe, wrong, regression string, replay ReplayDependencies, record *matrixRecord) {
	t.Helper()
	deps.Artifacts = &MemoryArtifacts{}
	replay.Artifacts = &MemoryArtifacts{}
	probes := matrixProbes
	if record.RequiresMySQLIdentity {
		lines := strings.Split(probes, "\n")
		lines = slices.DeleteFunc(lines, func(line string) bool { return strings.Contains(line, `"id":"identity_rejection"`) })
		probes = strings.ReplaceAll(strings.Join(lines, "\n"), `"table":"route","values":{}`, `"table":"route","values":{"routeid":{"bind":"int64","value":"41"}}`)
		probes = strings.ReplaceAll(probes, `"values":{"isactive":null}`, `"values":{"routeid":{"bind":"int64","value":"41"},"isactive":null}`)
	}
	deps.TestAuthor = scratchFixtureModel(func(ModelRequest) (string, error) { return probes, nil })
	run := func(scenario string, responses ...string) Result {
		t.Helper()
		req.RunID = record.Source + "_" + record.Target + "_" + scenario
		calls := 0
		deps.Translator = scratchFixtureModel(func(r ModelRequest) (string, error) {
			if calls >= len(responses) || (calls > 0 && r.Correction == nil) {
				t.Fatal("unexpected translation call or missing correction evidence")
			}
			out := responses[calls]
			calls++
			return out, nil
		})
		result, err := Plan(t.Context(), req, deps)
		record.capture(scenario, result)
		if err != nil {
			t.Fatalf("%s: %v", scenario, err)
		}
		return result
	}
	result := run("corrected", unsafe, wrong, regression, good)
	report := result.Bundle.Report
	if report.Outcome != VerifiedForSuite || report.Selected == nil || *report.Selected != 3 || len(report.Attempts) != 4 ||
		report.Attempts[0].Stage != StagePolicy || report.Attempts[0].Build != (Build{}) ||
		!slices.ContainsFunc(report.Attempts[1].Cases, func(c CaseResult) bool { return c.Verdict == EffectMismatch }) ||
		!slices.ContainsFunc(report.Attempts[2].Cases, func(c CaseResult) bool { return c.ID == "cascade_delete" && c.Verdict == LostValidWrite }) ||
		len(report.Untested) != 0 || len(report.CoverageGaps) != 0 {
		t.Fatalf("unexpected qualification outcomes: %s, selected %v, counts %+v, coverage %v, stop %s", report.Outcome, report.Selected, report.Counts, report.CoverageGaps, report.Stop)
	}
	assertMatrixEffects(t, report.Attempts[*report.Selected].Cases, !record.RequiresMySQLIdentity)
	replayed, err := Replay(t.Context(), req.RunID+"_replay", result.Bundle, result.Digest, replay)
	record.capture("offline_replay", replayed)
	if err != nil || replayed.Bundle.Report.Outcome != VerifiedForSuite ||
		!reflect.DeepEqual(replayed.Bundle.Report.Replay.Cases, report.Replay.Cases) {
		t.Fatalf("model-free replay did not reproduce observed outcomes: %s / %v", replayed.Bundle.Report.Outcome, err)
	}
}

func assertMatrixEffects(t *testing.T, cases []CaseResult, identity bool) {
	t.Helper()
	byID := make(map[string]CaseResult)
	for _, c := range cases {
		byID[c.ID] = c
	}
	rejections := []string{"duplicate", "null_rejection", "composite_orphan"}
	if identity {
		rejections = append(rejections, "identity_rejection")
	}
	for _, id := range rejections {
		if byID[id].Verdict != MatchedRejection {
			t.Fatalf("%s lacks equivalent rejection evidence: %+v", id, byID[id])
		}
	}
	for _, id := range []string{"generated_default", "cascade_update", "cascade_delete", "direct_update", "direct_delete", "max_smallint"} {
		c := byID[id]
		if c.Verdict != MatchedAcceptance || len(c.Target) == 0 {
			t.Fatalf("%s lacks successful observations: %+v", id, c)
		}
		last := c.Target[len(c.Target)-1]
		if last.Affected == nil || *last.Affected != 1 {
			t.Fatalf("%s has incorrect affected-row evidence: %+v", id, last)
		}
		for _, table := range last.Tables {
			switch {
			case id == "cascade_delete" && len(table.Rows) != 0, id == "direct_delete" && table.Table == "stop" && len(table.Rows) != 0:
				t.Fatalf("%s left unexpected rows in %s", id, table.Table)
			case id == "cascade_update" && table.Table == "stop":
				if len(table.Rows) != 1 || table.Rows[0]["routeactive"].Text != "2" || table.Rows[0]["cost"].Text != "999999.99" {
					t.Fatalf("missing cascade or exact decimal boundary: %+v", table)
				}
			case id == "generated_default" && table.Table == "route":
				if len(table.Rows) != 1 || table.Rows[0]["routeid"].Text != "41" || table.Rows[0]["isactive"].Text != "1" {
					t.Fatalf("missing generated identity or default: %+v", table)
				}
			}
		}
	}
}

func TestOrderedScratchQualificationMatrix(t *testing.T) {
	for _, cell := range QualificationMatrix() {
		t.Run(cell.Source+"_to_"+cell.Target, func(t *testing.T) {
			record := matrixRecord{Version: QualificationMatrixVersion, Mode: "hermetic", QualificationCell: cell}
			defer func() { record.log(t) }()
			for _, engine := range []string{cell.Source, cell.Target} {
				if _, ok := EngineCapabilities(engine); !ok {
					t.Fatalf("preparation capability lost for %s", engine)
				}
			}
			src, dst := matrixCatalog(cell.Source, "source", !cell.RequiresMySQLIdentity),
				matrixCatalog(cell.Target, "target", !cell.RequiresMySQLIdentity)
			req := matrixRequest(cell, dst.Profile.Version)
			good, unsafe, wrong, regression := matrixFixture(t, src, dst, req.TargetProfile)
			factory := matrixHarness{good: good, wrong: wrong, regression: regression, source: cell.Source, target: cell.Target}
			exerciseMatrix(t, req, Dependencies{Source: scratchFixtureCatalog{src}, Scratch: factory}, good, unsafe, wrong, regression,
				ReplayDependencies{Scratch: factory}, &record)
		})
	}
}

type matrixHarness struct{ good, wrong, regression, source, target string }

func (matrixHarness) Validate(ctx context.Context, req ValidationRequest) (bool, error) {
	return (DraftValidator{}).Validate(ctx, req)
}
func (m matrixHarness) Open(_ context.Context, r ScratchRequest) (ScratchSession, Build, error) {
	b := Build{Fidelity: FidelityPass, CatalogKey: "synthetic"}
	switch r.Script {
	case "", m.good:
	case m.wrong, m.regression:
		b.Fidelity = FidelityDifference
	default:
		return nil, Build{}, os.ErrInvalid
	}
	pk := "pk_stop"
	if m.source == "mysql" {
		pk = "PRIMARY"
	}
	return matrixSession{wrongDefault: r.Script == m.wrong, lostCascade: r.Script == m.regression, pk: pk}, b, nil
}

type matrixSession struct {
	wrongDefault, lostCascade bool
	pk                        string
}

func (matrixSession) Close(context.Context) error { return nil }

func (s matrixSession) Observe(_ context.Context, frozen FrozenCase) ([]StepObservation, error) {
	steps := frozen.Case.Steps
	var observations []StepObservation
	n := func(v string) Value { return Value{Kind: Number, Text: v} }
	var route, stop map[string]Value
	for i, step := range steps {
		affected := int64(1)
		o := StepObservation{Step: i + 1, Kind: Accepted, Affected: &affected}
		reject := func(category RejectionCategory, object string) {
			o.Kind, o.Reason, affected = Rejected, &Reason{category, step.Table, object}, 0
		}
		switch {
		case step.Op == Insert && step.Table == "route":
			switch {
			case step.Values["routeid"].Text == "100":
				reject(RejectIdentity, "routeid")
			case step.Values["isactive"].Kind == Null:
				reject(RejectNull, "isactive")
			default:
				active := n("1")
				if s.wrongDefault {
					active = n("2")
				}
				if explicit, exists := step.Values["isactive"]; exists {
					active = explicit
				}
				route = map[string]Value{"routeid": n("41"), "isactive": active}
			}
		case step.Op == Insert:
			switch {
			case route["isactive"] != step.Values["routeactive"]:
				reject(RejectForeignKey, "fk_stop_routeid")
			case stop != nil:
				reject(RejectUnique, s.pk)
			default:
				cost := step.Values["cost"]
				if cost.Kind == "" {
					cost = Value{Kind: Null}
				}
				stop = map[string]Value{"routeid": n("41"), "stopno": n("1"), "routeactive": n("1"), "cost": cost}
			}
		case step.Op == Update && step.Table == "route":
			route["isactive"], stop["routeactive"] = n("2"), n("2")
		case step.Op == Update:
			stop["cost"] = step.Values["cost"]
		case step.Op == Delete && step.Table == "route":
			if s.lostCascade && stop != nil {
				reject(RejectForeignKey, "fk_stop_routeid")
				o.Reason.Table = "stop"
			} else {
				route, stop = nil, nil
			}
		case step.Op == Delete:
			if stop == nil {
				affected = 0
			}
			stop = nil
		}
		rows := func(row map[string]Value) []map[string]Value {
			if row == nil {
				return []map[string]Value{}
			}
			copy := make(map[string]Value, len(row))
			for k, v := range row {
				copy[k] = v
			}
			return []map[string]Value{copy}
		}
		o.Tables = []TableSnapshot{{"route", rows(route)}, {"stop", rows(stop)}}
		observations = append(observations, o)
		if o.Kind == Rejected {
			break
		}
	}
	return observations, nil
}
