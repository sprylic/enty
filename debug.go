package enty

import (
	"context"
)

// DebugInfo holds debug information about mapping
// (unmapped columns, unused struct tags, etc.)
type DebugInfo struct {
	UnmappedColumns  []string
	UnusedStructTags []string
	StructType       string
}

type debugKeyType struct{}

// debugFromContext extracts DebugInfo from context if present
func debugFromContext(ctx context.Context) *DebugInfo {
	if ctx == nil {
		return nil
	}
	if v := ctx.Value(debugKeyType{}); v != nil {
		if dbg, ok := v.(*DebugInfo); ok {
			return dbg
		}
	}
	return nil
}
