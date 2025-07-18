package enty

// DebugInfo holds debug information about mapping
// (unmapped columns, unused struct tags, etc.)
type DebugInfo struct {
	UnmappedColumns  []string
	UnusedStructTags []string
	StructType       string
}
