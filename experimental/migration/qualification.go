package migration

const QualificationMatrixVersion = 1

const mySQLScratchCapabilityGap = "MySQL scratch requires replacement-proof InnoDB table identity and cleanup under the lease"

// QualificationCell describes adapter admission. Native outcome evidence is
// generated separately for a specific ordered direction and lab environment.
type QualificationCell struct {
	Source, Target        string
	NativeAdmitted        bool
	UnsupportedReason     string
	RequiresMySQLIdentity bool
}

// QualificationMatrix returns every ordered direction in stable order. Native
// support means an adapter can be tested in independently provisioned labs.
func QualificationMatrix() []QualificationCell {
	engines := [...]string{"mssql", "postgres", "mysql"}
	cells := make([]QualificationCell, 0, len(engines)*len(engines))
	for _, source := range engines {
		for _, target := range engines {
			cell := QualificationCell{Source: source, Target: target, NativeAdmitted: true}
			if source == "mysql" || target == "mysql" {
				cell.RequiresMySQLIdentity = true
			}
			cells = append(cells, cell)
		}
	}
	return cells
}
