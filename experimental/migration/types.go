// Package migration provides the experimental, dependency-injected workflow for
// evaluating a schema migration proposal. This milestone supports simulated
// rehearsals, a metadata-only reader and an experimental scratch adapter.
// Native use requires independently provisioned trust and a durable lease journal.
package migration

import (
	"context"
	"errors"
	"sync"
)

const (
	// BundleVersion 5 adds hybrid evidence: Bundle.Hybrid, Report.Gaps,
	// and each attempt's fills, provenance and refusals. Version 4 added
	// Bundle.Renderer for deterministic candidates. Versions 3 and 4 have
	// the same shape without the fields added after them.
	BundleVersion         = 5
	previousBundleVersion = 4
	olderBundleVersion    = 3
	legacyBundleVersion   = 2
	modelProtocolVersion  = 3
)

type Operation string

const (
	Insert Operation = "insert"
	Update Operation = "update"
	Delete Operation = "delete"
)

// Scope lists required operations. Every required operation must have a
// successful source case on every catalog table. Other operations are untested.
type Scope struct {
	Required []Operation
}

type Request struct {
	// SourceDDL replaces a live catalog reader with a source-dialect script.
	// Only an attested native rehearsal may materialize it in source scratch.
	SourceDDL       string
	RunID           string
	SourceEngine    string
	TargetEngine    string
	TargetProfile   EngineProfile
	TargetOverrides []NameBinding
	Draft           bool
	DDLPolicy       DDLPolicy
	Preflight       *Preflight
	Scope           Scope
	// Controls are supplied by the caller, stay separate from the model
	// proposal, and are never disclosed to either model.
	Controls []Case
	// Holdouts are frozen with the suite and rehearsed only after selection.
	// Their evidence can lower the final outcome.
	Holdouts        []Case
	MaxAttempts     int // zero defaults to 3, including the first response
	MaxTestRepairs  int // additional format or catalog repairs before freeze, default zero
	MaxOutputTokens int // zero defaults to 8192 per response

	// hybrid is set by PlanHybrid: SMT renders the program and the
	// translator writes only the fragments at its gap sites.
	hybrid bool
}

type Catalog struct {
	Version     int
	Settings    []Setting
	Gaps        []CatalogGap
	Profile     EngineProfile
	Engine      string
	Provenance  string
	Description string // immutable source-native description for both roles
	Tables      []Table
}

type Table struct {
	Name        string
	Columns     []string
	Constraints []string
	ColumnFacts []ColumnFact
	Objects     []CatalogObject
}

type CatalogReader interface {
	ReadCatalog(context.Context) (Catalog, error)
}

type Role string

const (
	Translator Role = "translator"
	TestAuthor Role = "test_author"
)

// ModelRequest is a standalone call. TargetEngine is the only target
// environment information shared with the test author.
type ModelRequest struct {
	Role              Role
	ProtocolVersion   int
	MaxOutputTokens   int
	Instructions      string
	SourceDescription string
	TargetEngine      string
	TargetNames       []NameBinding
	TargetProfile     EngineProfile
	RequiredActions   []Operation
	Correction        *Correction
	TestFeedback      *TestFeedback
	// Gaps is set only for a hybrid translator request: the gaps whose
	// fragments the reply must hold, one each and no others.
	Gaps []FragmentGap
	// TestGaps is set only for a hybrid test author request: the gaps the
	// suite must cover, by source name.
	TestGaps []TestGap
}

// DiscardedSuite is a frozen suite that failed its source reference and
// was replaced by the test author's one connected repair (decision 7).
type DiscardedSuite struct {
	SuiteSHA string
	Issue    string
}

// TestFeedback contains only static format and catalog findings, plus the
// one connected_source_step_failed repair, which names a step the author
// chose and nothing the source observed. No scratch observations, control
// cases, target names or candidate text enter this role.
type TestFeedback struct {
	Issue        string
	CasePosition int       `json:",omitempty"`
	Step         int       `json:",omitempty"`
	Table        string    `json:",omitempty"`
	Column       string    `json:",omitempty"`
	Operation    Operation `json:",omitempty"`
	// Gaps names gap IDs the proposal leaves uncovered, and nothing else.
	Gaps []string `json:",omitempty"`
}

type Correction struct {
	// PreviousScript is empty in a hybrid correction, which names gaps
	// instead: Gaps lists the gaps to replace, PreviousFills their last
	// fragments, and Refusals the grammar's code for each refused one.
	PreviousScript string
	Gaps           []string          `json:",omitempty"`
	PreviousFills  map[string]string `json:",omitempty"`
	Refusals       []GapRefusal      `json:",omitempty"`
	Issue          string
	Detail         string `json:",omitempty"`
	Action         *Action
	Stage          Stage
	CaseID         string
	Step           int // one-based when a specific step is available
	Verdict        Verdict
	Source         *StepObservation
	Target         *StepObservation
}

type ModelResponse struct {
	// Call is optional. An explicit failure or incomplete finish rejects the response.
	Call ModelCall
	// Content holds the complete response, as SQL text or a JSON proposal.
	Content string
	// ColumnLists identifies a proposal using arrays of column/value pairs
	// instead of the default column maps. Preserve it when wrapping a Model.
	ColumnLists bool
}

type Model interface {
	Generate(context.Context, ModelRequest) (ModelResponse, error)
}

type ValueKind string

const (
	Number         ValueKind = "number"
	Int64          ValueKind = "int64"
	Text           ValueKind = "text"
	Bytes          ValueKind = "bytes" // lowercase hexadecimal
	Date           ValueKind = "date"
	Time           ValueKind = "time"
	LocalTimestamp ValueKind = "local_timestamp"
	Boolean        ValueKind = "boolean" // "true" or "false"
	// OffsetTimestamp is ISO 8601 with "Z" or an explicit ±HH:MM offset,
	// compared as an instant (see canonicalTyped).
	OffsetTimestamp ValueKind = "offset_timestamp"
	Null            ValueKind = "null"
	Reference       ValueKind = "reference"
)

// Value preserves exact numeric input spelling. A reference resolves against
// exactly one earlier inserted row of From and reads Column from that row.
type Value struct {
	Kind   ValueKind
	Text   string `json:",omitempty"`
	From   string `json:",omitempty"`
	Column string `json:",omitempty"`
}

type Action struct {
	Op     Operation
	Table  string
	Values map[string]Value
	Where  map[string]Value
}

type Case struct {
	ID    string
	Steps []Action
}

type FrozenCase struct {
	Actions PairedActions
	Case    Case
	Digest  string
	Control bool
}

type Side string

const (
	SourceSide Side = "source"
	TargetSide Side = "target"
)

// ScratchFactory supplies independent, pristine simulated sessions. Validate
// screens the complete candidate before any target session receives its bytes.
// Open for a target must apply the exact script and report the build and
// catalog read-back. Each Open is a new case or prefix, including on replay.
//
// A deterministic candidate (DeterministicAuthor) is never sent to a
// caller-implemented factory: it skips Validate, so the workflow refuses it
// unless the factory is this package's native scratch, which re-renders and
// checks the program itself. Every other script passes Validate first.
type ScratchFactory interface {
	Validate(context.Context, ValidationRequest) (bool, error)
	Open(context.Context, ScratchRequest) (ScratchSession, Build, error)
}

type ValidationRequest struct {
	Catalog Catalog
	Names   NameMap
	Script  string
}

type ScratchRequest struct {
	Names         NameMap
	Side          Side
	Engine        string
	SourceCatalog Catalog
	Script        string // empty on the source side
	// program is set only by this package, for a deterministic candidate
	// (deterministic_program.go). The native factory then skips the
	// whole-script grammar, renders the program again from SourceCatalog
	// and Names, and runs it only if both renders and Script agree byte
	// for byte. Other factories see only Script.
	program *deterministicProgram
	// hybrid is set only by this package, for both sides of a hybrid
	// rehearsal. The catalog must then pass hybridAdmission instead of
	// holding no findings: the source copy places admitted source
	// expressions verbatim, a target program must be a composed hybrid
	// program, and read-back exempts the expressions at gap sites.
	hybrid bool
}

type Build struct {
	Fidelity   Fidelity
	CatalogKey string // fingerprint of the logical catalog read back from scratch
	Detail     string `json:",omitempty"` // bounded difference or statement position from native scratch
	// Statement is the one-based position of the program statement the
	// database rejected, when a program ran. Hybrid corrections use it to
	// name the gaps whose fills sit in that statement.
	Statement int `json:",omitempty"`
}

type Fidelity string

const (
	FidelityPass       Fidelity = "pass"
	FidelityDifference Fidelity = "difference"
	BuildRejected      Fidelity = "build_rejected"
)

type ScratchSession interface {
	// Observe returns the sequential outcome of each attempted step and stops
	// at the first rejection. Each step must include a complete snapshot of
	// the scoped tables. The workflow also observes prefixes on fresh sessions.
	Observe(context.Context, FrozenCase) ([]StepObservation, error)
	// Close confirms cleanup. It must tolerate cancellation of the run.
	Close(context.Context) error
}

type ObservationKind string

const (
	Accepted ObservationKind = "accepted"
	Rejected ObservationKind = "rejected"
)

type RejectionCategory string

const (
	RejectIdentity   RejectionCategory = "identity"
	RejectForeignKey RejectionCategory = "foreign_key"
	RejectUnique     RejectionCategory = "unique"
	RejectNull       RejectionCategory = "null"
	RejectRange      RejectionCategory = "range"
	RejectCheck      RejectionCategory = "check"
)

type Reason struct {
	Category RejectionCategory
	Table    string
	Object   string // logical column or constraint, according to the category
}

type ScratchWarning struct {
	Level, Code string
}

type StepObservation struct {
	NativeCode string           `json:",omitempty"`
	Warnings   []ScratchWarning `json:",omitempty"`
	Step       int
	Kind       ObservationKind
	Affected   *int64
	Reason     *Reason `json:",omitempty"`
	Tables     []TableSnapshot
}

type TableSnapshot struct {
	Table string
	Rows  []map[string]Value // an empty slice represents an observed empty table
}

type Verdict string

const (
	MatchedAcceptance Verdict = "matched_acceptance"
	MatchedRejection  Verdict = "matched_rejection"
	LostValidWrite    Verdict = "lost_valid_write"
	InvalidWrite      Verdict = "invalid_write_admitted"
	EffectMismatch    Verdict = "effect_mismatch"
	ReasonMismatch    Verdict = "rejection_mismatch"
	Unverified        Verdict = "unverified"
)

type Stage string

const (
	StagePreflight Stage = "preflight"
	StageProposal  Stage = "proposal"
	StagePolicy    Stage = "policy"
	StageReference Stage = "reference"
	StageBuild     Stage = "build"
	StageStructure Stage = "structure"
	StageBehavior  Stage = "behavior"
	StageProvider  Stage = "provider"
	StageCleanup   Stage = "cleanup"
	StageReplay    Stage = "replay"
	StageArtifact  Stage = "artifact"
)

type Outcome string

const (
	VerifiedForSuite Outcome = "verified_for_suite"
	Differences      Outcome = "differences"
	Incomplete       Outcome = "incomplete"
	Blocked          Outcome = "blocked"
	DraftOnly        Outcome = "draft_only"
	Cancelled        Outcome = "cancelled"
)

type CaseResult struct {
	ID      string
	Digest  string
	Control bool
	Verdict Verdict
	Step    int
	Issue   string
	Target  []StepObservation
}

type ReferenceResult struct {
	ID     string
	Digest string
	First  []StepObservation
	Second []StepObservation
	Issue  string
	// repairStep is the one-based position of a connected step that both
	// source runs rejected for a reason SMT could not attribute, or zero.
	// It lives only for the run that observed it and is never saved.
	repairStep int
}

type CaseCounts struct {
	Proposed, Excluded, Eligible, VerifiedSource, Scored, Matched, Different, Unverified int
}

// TableCoverage summarizes the stable source observations from eligible cases.
type TableCoverage struct {
	Table                       string
	SuccessfulOperations        []Operation
	SuppliedColumns             []string
	ObservedColumns             []string
	Rejections                  []Reason
	ConstraintsWithoutRejection []string
}

type ProposalIssue struct {
	Position int
	ID       string `json:",omitempty"`
	Reason   string
}

type Attempt struct {
	Counts    CaseCounts
	Script    string
	ScriptSHA string
	Stage     Stage
	Issue     string
	Build     Build
	Cases     []CaseResult
	// Hybrid attempts record every fill by gap ID, where each fill landed
	// in the script, and the gaps whose fills the grammar refused.
	Fills      map[string]string `json:",omitempty"`
	Provenance []FillProvenance  `json:",omitempty"`
	Refusals   []GapRefusal      `json:",omitempty"`
}

type Report struct {
	// Limitations describes the cross-engine verification domain, when used.
	Limitations []string       `json:",omitempty"`
	ModelCalls  []ModelCall    `json:",omitempty"`
	TestRepairs []TestFeedback `json:",omitempty"`
	// DiscardedSuites records each suite the run's one source-based repair
	// set aside: its digest (empty if it never froze) and why. That is the
	// reference issue of a failed connected suite, gap_coverage_unconfirmed
	// for a suite a gap repair replaced, or gap_repair_failed or
	// gap_repair_not_better for a replacement dropped in favour of the
	// earlier suite. An identical resent suite has the live suite's digest.
	DiscardedSuites []DiscardedSuite `json:",omitempty"`
	Counts          CaseCounts
	CatalogGaps     []CatalogGap
	RunID           string
	SourceEngine    string
	TargetEngine    string
	Tables          []string
	Outcome         Outcome
	Required        []Operation
	Untested        []Operation
	CoverageGaps    []string
	SourceCoverage  []TableCoverage `json:",omitempty"`
	Excluded        []string
	ProposalIssues  []ProposalIssue `json:",omitempty"`
	SuiteSHA        string
	Attempts        []Attempt
	Selected        *int // zero-based
	Replay          *Attempt
	Holdout         *Attempt `json:",omitempty"`
	Stop            string
	MaxOutputTokens int
	DDLCalls        int // translator calls; always zero for Verify
	TestCalls       int
	// CandidateAuthor names who wrote the rehearsed candidate in a Verify
	// run, such as "deterministic". It is empty for Plan, where the
	// translator writes every candidate.
	CandidateAuthor string `json:",omitempty"`
	// Gaps lists every gap of a hybrid run with its verification status
	// from the three gap gates (gap_gates.go). A gap that is not verified
	// caps the run at incomplete.
	Gaps []GapReport `json:",omitempty"`
}

type Bundle struct {
	ProtectionDigest      string `json:",omitempty"`
	RequireAttestedReplay bool
	ScratchLeaseDigests   [2]string
	SourceNames           NameMap
	TargetNames           NameMap
	ParentDigest          string `json:",omitempty"`
	SourceBuild           Build
	ReplayBuild           Build
	DraftScript           string            `json:",omitempty"`
	ReplaySource          []ReferenceResult `json:",omitempty"`
	Version               int
	Catalog               Catalog
	Tests                 []FrozenCase
	Holdouts              []FrozenCase      `json:",omitempty"`
	HoldoutSource         []ReferenceResult `json:",omitempty"`
	Source                []ReferenceResult
	Report                Report
	// Renderer is set only for a deterministic candidate (Verify with
	// DeterministicAuthor). Replay re-renders from Catalog with exactly
	// these options and requires the saved script byte for byte.
	Renderer *RendererRecord `json:",omitempty"`
	// Hybrid marks a PlanHybrid run. Replay re-renders the selected
	// attempt from Catalog and its fills, re-checking every fill.
	Hybrid bool `json:",omitempty"`
}

type Result struct {
	Bundle Bundle
	Digest string // SHA-256 of the bundle's JSON representation
}

// ArtifactStore stores a whole immutable JSON bundle under a caller-owned run
// ID. An existing ID must never be overwritten.
type ArtifactStore interface {
	Save(context.Context, string, string) error
}

type Dependencies struct {
	Translator Model
	TestAuthor Model
	Source     CatalogReader
	Scratch    ScratchFactory
	Artifacts  ArtifactStore
}

// ReplayDependencies has no model or provider requirements.
type ReplayDependencies struct {
	Labs      *ScratchPair
	Scratch   ScratchFactory
	Artifacts ArtifactStore
}

type RunError struct {
	Stage Stage
	Code  string
}

func (e *RunError) Error() string { return string(e.Stage) + ": " + e.Code }

// MemoryArtifacts is an in-memory ArtifactStore for scripted and offline tests.
// Its zero value is usable.
type MemoryArtifacts struct {
	mu      sync.Mutex
	bundles map[string]string
}

func (m *MemoryArtifacts) Save(ctx context.Context, id, bundle string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.bundles[id]; exists {
		return errors.New("run artifact already exists")
	}
	if m.bundles == nil {
		m.bundles = make(map[string]string)
	}
	m.bundles[id] = bundle
	return nil
}

func (m *MemoryArtifacts) Get(id string) (string, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	bundle, ok := m.bundles[id]
	return bundle, ok
}
