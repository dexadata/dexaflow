package domain

// DbtManifestInfo describes a dbt manifest.json stored with a DAG version
// (ADR 0112, #570): the manifest a dbt project of that version was compiled
// from.
type DbtManifestInfo struct {
	// Group is the dbt_group name, empty for a dbt-only DAG.
	Group string `json:"group"`
	// SHA256 is the hex sha256 of the uncompressed manifest.
	SHA256 string `json:"sha256"`
	// SizeBytes is the size of the uncompressed manifest.
	SizeBytes int64 `json:"size_bytes"`
	// Version is the DAG version the manifest belongs to.
	Version string `json:"version"`
}
