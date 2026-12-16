package filters

type FilterFactory func(map[string]any) (any, error)

var registry = map[string]FilterFactory{}

func Register(name string, f FilterFactory) {
	registry[name] = f
}

func Create(name string, cfg map[string]any) (any, bool) {
	f, ok := registry[name]
	if !ok {
		return nil, false
	}
	out, err := f(cfg)
	return out, err == nil
}
