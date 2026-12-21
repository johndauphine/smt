//go:build smt_scratch_integration

package migration

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// This acceptance path is restricted to three immutable, synthetic fixtures.
// It has no production connection, input SQL flag or arbitrary schema option.
var crmFixturePins = map[string]string{
	"mssql":    "5e6ceae3ec362be0bdfe501264ffb3a85fdfc15a1d1feb26468b435d5b51fa3a",
	"mysql":    "3934cc3eb1956f258c1afcc309936656d5aa3cda2ab120050fe1f70c0464bb0f",
	"postgres": "2c597fdcba1f2a01c0a48083be32723826691062f5264b760da4fcdd210d2880",
}

func fullCRMFixture(t *testing.T, engine string) string {
	t.Helper()
	if crmFixturePins[engine] == "" {
		t.Fatal("unsupported CRM engine")
	}
	raw, err := os.ReadFile(filepath.Join("..", "..", "testdata", "crm", "crm_"+engine+".sql"))
	if err != nil || sha(string(raw)) != crmFixturePins[engine] {
		t.Fatal("CRM fixture changed, review before disclosing or executing it")
	}
	return string(raw)
}

const fullAuthor = `Generate a synthetic integration test for the entire source CRM fixture as JSON. Use only source table/column names with their exact spelling. One connected database scenario, 15 cases, one per table in source order including the type smoke table. Each case id is the lowercase table name. Each case must have exactly FOUR steps on its table. The harness transposes these into phases: all inserts in dependency order, then all positive updates, then all invalid updates, then all deletes in reverse order. Each table will have exactly one row. Do NOT create prerequisite rows in other cases. Identities all start at 1. Use numeric 1 for every foreign key supplied, and for line_no. Omit identity, computed and generated expression columns, set self-references to null or omit. WHERE must always be the full primary key with value 1 per column. No from references.
1. One valid insert. Satisfy every non-null field, constraint and business rule including individual customer names, upper case codes, valid emails, realistic invoice totals and dates. Provide explicit fixed values for EVERY nondeterministic default including UUID and current date/time fields (created_at, updated_at, hire_date, order_date, paid_at, tagged_at etc). Let deterministic defaults run. Include product cost >0 with simple exact margin, decimal line values, Unicode in a name that can store it, JSON where present. On type smoke include an actual binary value (variable length field), nonzero precise decimal and nonzero fractional time where available.
2. Valid update of a non-key column to a DIFFERENT value. Avoid changing foreign keys, volatile fields or constrained totals. For customer tags change tagged_by_employee_id from NULL to 1. On every table with updated_at also explicitly assign a different constant updated_at during this update to avoid ON UPDATE clock effects.
3. Rejected update assigning only SQL null to ONE non-nullable non-generated non-key column. Use a plain required field such as name, code, email, quantity, amount, line1, invoice_no, order_no, s_min, or tagged_at. Never use id or a foreign key.
4. Delete by primary key.
Values: use ordinary JSON numbers for numerics, null for SQL null, {"bind":"text","value":"..."} for strings including UUIDs, JSON documents (encoded string), arrays (JSON text array) and enums. bytes is lowercase even hex. date YYYY-MM-DD, time HH:MM:SS, local_timestamp YYYY-MM-DDTHH:MM:SS also for UTC and timezone-aware columns. No timezone suffix. Respect column precision. Use years 2020–2026. No SQL in values. Return concise JSON.`

const fullTranslate = `Translate the complete synthetic source schema to the requested target in one executable SQL script. Return exactly 15 CREATE TABLE statements, in original dependency order, each terminated by ;. No preamble, comments, GO, SET, ALTER, standalone indexes, triggers, schema qualifiers, partitioning, extra statements or markdown. Use ONLY plain unqualified identifiers. Preserve source identifiers including underscores, but lowercase them (OrderItems becomes orderitems). QUOTE every table and column identifier in the target convention including in all expressions. No renamed, missing or extra columns. Preserve column order, logical keys, composite keys, 22 FKs with actions, self references, uniqueness, checks, literal and volatile defaults, identity start 1 step 1, computed columns, precision and nullability. Keep all constraints inside the CREATE TABLE. Where necessary move column REFERENCES to an explicit table FOREIGN KEY. Preserve constraint names where possible. Use names from the input or simple pk_, fk_, uq_, ck_, df_ names composed from table and column identifiers. Use standard single quoted literal values. No user functions, subqueries or custom types. Use only simple built-in defaults or row expressions like the source. Same-engine: faithfully preserve all native definitions. Cross-engine: closest safe native translation. Preserve Unicode, decimal scales and timestamp semantics. All clocks UTC. Keep computed numeric values exact. Map arrays to JSON on other engines. Translate enum/set domains where supported. No SQL statements other than the 15 creates.`

var fullDialect = map[string]string{
	"mysql":    " MySQL 8.0.46, quote with backticks. Use InnoDB and utf8mb4. CHAR(36) DEFAULT (UUID()) for UUID defaults, JSON or LONGTEXT for documents, DATETIME(6) for high precision (maximum 6), TIMESTAMP for compatible UTC values. Use AUTO_INCREMENT on integer keys with matching foreign key type. Only table level FK declarations. If the source is SQL Server, avoid CHAR or BINARY lengths above 255. No engine support for a CHECK that reads an AUTO_INCREMENT column. Avoid CHECKs that reference columns involved in referential actions. No bare TEXT default, use parenthesized expressions.",
	"mssql":    " SQL Server 2022, quote identifiers with square brackets. Use IDENTITY(1,1), UNIQUEIDENTIFIER, NEWID(), SYSUTCDATETIME(), SYSDATETIMEOFFSET(), DATETIME2 and DATETIMEOFFSET. Use NVARCHAR(MAX) for JSON/arrays/unbounded Unicode and BIT for booleans. NVARCHAR length at most 4000. Computed columns as col AS (expr) PERSISTED without type. Use LIKE instead of regex. Render named default constraints only if their names are unique. Map unsigned integers to safe wider types. Avoid multiple cascade paths. The only allowed explicit collation is Latin1_General_100_BIN2. For JSON constraints use only ISJSON, JSON_VALUE and JSON_PATH_EXISTS, with plain single-index paths 0 through 6. Avoid REPLACE, JSON_QUERY, TRIM and other unlisted functions. Keep ASCII defaults as ordinary single-quoted literals.",
	"postgres": " PostgreSQL 16, double-quote identifiers. Use GENERATED BY DEFAULT AS IDENTITY or ALWAYS for SQL Server, UUID DEFAULT gen_random_uuid(), BYTEA, JSONB, BOOLEAN, timestamp without or with time zone with maximum 6 fractional digits. Use GENERATED ALWAYS AS (...) STORED and immutable concatenation using ||. Map unsigned types to safe wider integers and preserve named checks. Omit only unsupported ON UPDATE timestamp clauses. Do not use SERIAL, functions or extensions.",
}

type fullResponse struct {
	Source, Target, Fixture, Model string
	Role                           Role
	Response                       ModelResponse
}

func fullSave(t *testing.T, path string, data any) string {
	t.Helper()
	digest, err := saveCRM(path, data)
	if err != nil {
		t.Fatal(err)
	}
	return digest
}
func saveCRM(path string, data any) (string, error) {
	raw, err := json.Marshal(data)
	if err != nil {
		return "", err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return "", err
	}
	_, err = f.Write(raw)
	if closeErr := f.Close(); err != nil || closeErr != nil {
		return "", fmt.Errorf("saving private CRM evidence failed")
	}
	return sha(string(raw)), nil
}

func newCRMClient(model, key string) (*HTTPModel, error) {
	const origin = "https://api.openai.com"
	return NewHTTPModel(HTTPModelOptions{Kind: OpenAIResponses, Route: ProviderRoute{Kind: OpenAIResponses, Model: model, Endpoint: origin}, Consent: Disclosure{AllowedOrigins: []string{origin}, AllowedEndpoints: []string{origin + "/v1/responses"}}, Key: key, Reasoning: "low", Timeout: 3 * time.Minute})
}

func crmModelRequest(cell QualificationCell, fixture string, role Role) ModelRequest {
	req := ModelRequest{Role: role, ProtocolVersion: modelProtocolVersion, SourceDescription: fixture, TargetEngine: cell.Target, MaxOutputTokens: 16384}
	if role == TestAuthor {
		req.Instructions = fullAuthor
		req.RequiredActions = []Operation{Insert, Update, Delete}
	} else {
		req.Instructions = fullTranslate + fullDialect[cell.Target]
		if cell.Source == "postgres" && cell.Target == "mssql" {
			req.Instructions += " Preserve both named email predicates, including the whitespace exclusions and single @. For control characters the grammar admits CHARINDEX and NCHAR(9) through NCHAR(13). Do not use CHAR() or raw control characters."
		}
		if cell.Source == "mysql" && cell.Target == "postgres" {
			req.Instructions = strings.NewReplacer("standalone indexes, ", "", "No SQL statements other than the 15 creates.", "After the 15 tables, reproduce all 15 standalone nonunique KEY idx_ definitions as CREATE INDEX statements, one per KEY in original order, retaining exact names, table and column names. Use the plain form CREATE INDEX name ON table (column) with double quoted identifiers and a final semicolon. No additional statements or options.").Replace(req.Instructions)
		}
		if cell.Source == "mysql" && cell.Target == "mssql" {
			req.Instructions += " Keep all named nonunique indexes as inline INDEX declarations. Map TIMESTAMP to DATETIMEOFFSET and DATETIME to DATETIME2 at the original precision. Use exact longest label widths for ENUM, NVARCHAR(MAX) JSON arrays for SET and NVARCHAR(255) for TINYTEXT. Preserve nullable computed metadata even for expressions over required inputs. Use persisted computed columns and retain declared decimal precision and scale. Use DECIMAL(20,0) for unsigned BIGINT."
		}
		if cell.Source == "postgres" && cell.Target == "mysql" {
			req.Instructions += " Preserve instants: translate EVERY PostgreSQL TIMESTAMPTZ or TIMESTAMP WITH TIME ZONE as MySQL TIMESTAMP(p), including unqualified TIMESTAMPTZ as TIMESTAMP(6) and corresponding CURRENT_TIMESTAMP(6) defaults. Use DATETIME only for local timestamps. Use TIMESTAMP(p) NULL for nullable instants. The test dates are within MySQL TIMESTAMP range. Use LONGTEXT for unbounded text, JSON for arrays and JSONB, and utf8mb4_0900_as_cs. Preserve customer and employee email checks using REGEXP_LIKE with [^@[:space:]] and [.] in place of backslash escapes. Prefer case-sensitive collation to the BINARY operator."
		}
		if cell.Source == "mssql" {
			if cell.Target == "mssql" {
				req.Instructions += " Keep all original SQL Server defaults exactly, including GETUTCDATE(). Do not substitute SYSUTCDATETIME() for it. Keep computed expressions unchanged."
			} else {
				req.Instructions += " The SQL Server catalog reports OrderItems.line_total as DECIMAL(34,11). Preserve that precision and scale on the target. Preserve all CHECKs, binary widths, identity types and the four fractional digits in both money types. Where SQL Server uses seven fractional digits for time values use six on the target."
			}
		}
	}
	return req
}

func TestGenerateFullCRM(t *testing.T) {
	dir := os.Getenv("SMT_AI_FULL_CRM_GENERATE")
	if dir == "" {
		t.Skip("requires explicit live full CRM generation")
	}
	model := os.Getenv("SMT_AI_OPENAI_ACCEPTANCE_MODEL")
	key := os.Getenv("SMT_AI_OPENAI_ACCEPTANCE_KEY")
	role := Role(os.Getenv("SMT_AI_FULL_CRM_ROLE"))
	if model == "" || key == "" || (role != Translator && role != TestAuthor) || !filepath.IsAbs(dir) {
		t.Fatal("explicit credential, role, model and new absolute directory required")
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	for _, cell := range QualificationMatrix() {
		id := cell.Source + "_to_" + cell.Target
		t.Run(id, func(t *testing.T) {
			t.Parallel()
			fixture, spec := crmSource(t, cell.Source)
			client, err := newCRMClient(model, key)
			if err != nil {
				t.Fatal(err)
			}
			defer client.CloseIdleConnections()
			req := crmModelRequest(cell, fixture, role)
			resp, err := client.Generate(t.Context(), req)
			resp.Call.Role = role
			digest := fullSave(t, filepath.Join(dir, id+".json"), fullResponse{cell.Source, cell.Target, sha(fixture), model, role, resp})
			t.Logf("CRM %s %s requested=%s reported=%s finish=%s tokens=%+v digest=%s", id, role, model, resp.Call.ReportedModel, resp.Call.Finish, resp.Call.Usage, digest)
			if err != nil || resp.Call.Failure != "" || resp.Call.Finish != "completed" || !confirmedOpenAIModel(model, resp.Call.ReportedModel) {
				t.Fatalf("incomplete live response: %v", err)
			}
			if role == TestAuthor {
				cases, err := decodeTestProposal(resp.Content, true)
				if err != nil || len(cases) != 15 {
					t.Fatalf("test protocol: %v, got %d cases", err, len(cases))
				}
				if err := crmValidateActions(spec, cases); err != nil {
					t.Fatal(err)
				}
			} else if _, err := parseFullCRM(cell.Target, resp.Content, spec); err != nil {
				t.Fatal(err)
			}
		})
	}
}
