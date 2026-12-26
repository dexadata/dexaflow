package config

// ExperimentalSection holds the switches of features that may change without
// a deprecation period and sit outside the compatibility promises. Every
// switch is off by default.
type ExperimentalSection struct {
	// Engine admits the task kinds of the engine runtime, Dexa Engine (ADR
	// 0126 item 10): a DAG version with a stream task is refused at register
	// and when made current while it is off.
	Engine bool `mapstructure:"engine"`
}
