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

func (p Preflight) matchesModels(translator, testAuthor Model) bool {
	return p.Disclosure.matchesHTTPModel(p.Translator, translator) &&
		p.Disclosure.matchesHTTPModel(p.TestAuthor, testAuthor)
}

func (d Disclosure) matchesHTTPModel(route ProviderRoute, model Model) bool {
	builtIn, ok := model.(*HTTPModel)
	if !ok {
		return true
	}
	if builtIn == nil || (route.Kind != "" && route.Kind != builtIn.options.Kind) {
		return false
	}
	endpoint, local, err := ModelEndpoint(builtIn.options.Kind, route)
	return err == nil && route.Model == builtIn.options.Route.Model && endpoint == builtIn.endpoint &&
		(local || (!d.LocalOnly && containsEndpoint(d.AllowedEndpoints, endpoint)))
}

// ScratchPair carries fresh independently attested replay leases. It contains
// no model route or credential settings.
type ScratchPair struct {
	Source, Target LabIdentity
}
