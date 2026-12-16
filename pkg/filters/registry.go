package filters

import "fmt"

type FilterFactory func(map[string]any) (any, error)

type registration struct {
	phase   Phase
	factory FilterFactory
}

var registry = map[string]registration{}

func Register(name string, phase Phase, f FilterFactory) {
	registry[name] = registration{phase: phase, factory: f}
}

func Create(name string, cfg map[string]any) (any, Phase, error) {
	r, ok := registry[name]
	if !ok {
		return nil, 0, fmt.Errorf("unknown filter %q", name)
	}
	out, err := r.factory(cfg)
	return out, r.phase, err
}
