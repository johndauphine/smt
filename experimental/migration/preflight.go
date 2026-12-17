package migration

// Preflight records the host's routes and safety evidence for an explicitly
// configured run. Scripted unit tests can supply a simulated workflow directly.
// The package ships no production adapters or permission to execute DDL.
type Preflight struct {
	Translator, TestAuthor       ProviderRoute
	Disclosure                   Disclosure
	SourceScratch, TargetScratch LabIdentity
}

func (p Preflight) Check(source, target string, draft bool) error {
	if err := p.Disclosure.Check(p.Translator); err != nil {
		return err
	}
	if err := p.Disclosure.Check(p.TestAuthor); err != nil {
		return err
	}
	if draft {
		return nil
	}
	return CheckLabPair(p.SourceScratch, p.TargetScratch, source, target)
}

// ScratchPair carries fresh independently attested replay leases. It contains
// no model route or credential settings.
type ScratchPair struct {
	Source, Target LabIdentity
}
