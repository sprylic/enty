package enty

import (
	"context"
	"fmt"
	"reflect"
	"sync"
)

// ScanFromDB is the interface for custom field types to unmarshal from a DB value.
type ScanFromDB interface {
	ScanFromDB(interface{}) error
}

// fieldMapCache caches field index paths for the struct type and columns.
var fieldMapCache sync.Map // map[string][][]int
var dummy interface{}      // single dummy for unmatched columns

// applyNestedCustomTypes applies ScanFromDB to custom types in nested structs.
func applyNestedCustomTypes(val reflect.Value, columns []string, scanVals []interface{}) {
	if val.Kind() == reflect.Ptr {
		val = val.Elem()
	}
	t := val.Type()
	for i := 0; i < t.NumField(); i++ {
		field := t.Field(i)
		fieldVal := val.Field(i)
		if !fieldVal.CanAddr() {
			continue
		}
		joinTag := field.Tag.Get("join")
		if joinTag != "" {
			// Initialize nested struct if needed
			if fieldVal.Kind() == reflect.Ptr {
				if fieldVal.IsNil() {
					fieldVal.Set(reflect.New(field.Type.Elem()))
				}
				fieldVal = fieldVal.Elem()
			} else if fieldVal.IsZero() {
				fieldVal.Set(reflect.New(field.Type).Elem())
			}
			// Apply custom types in this nested struct
			applyNestedCustomTypesForStruct(fieldVal, columns, scanVals, joinTag)
		}
	}
}

// applyNestedCustomTypesForStruct applies ScanFromDB to custom types in a specific nested struct.
func applyNestedCustomTypesForStruct(val reflect.Value, columns []string, scanVals []interface{}, prefix string) {
	if val.Kind() == reflect.Ptr {
		val = val.Elem()
	}
	t := val.Type()
	for i := 0; i < t.NumField(); i++ {
		field := t.Field(i)
		fieldVal := val.Field(i)
		if !fieldVal.CanAddr() {
			continue
		}
		// Check for recursive nested deep structs
		deepTag := field.Tag.Get("enty")
		if deepTag == "deep" {
			if fieldVal.Kind() == reflect.Ptr {
				if fieldVal.IsNil() {
					fieldVal.Set(reflect.New(field.Type.Elem()))
				}
				fieldVal = fieldVal.Elem()
			} else if fieldVal.IsZero() {
				fieldVal.Set(reflect.New(field.Type).Elem())
			}
			applyNestedCustomTypesForStruct(fieldVal, columns, scanVals, prefix)
			continue
		}
		// Check if this field implements ScanFromDB
		iface := fieldVal.Addr().Interface()
		custom, ok := iface.(ScanFromDB)
		if !ok {
			continue
		}
		aliasTag := field.Tag.Get("alias")
		dbTag := field.Tag.Get("db")
		var colName string
		if aliasTag != "" {
			colName = prefix + aliasTag
		} else if dbTag != "" {
			colName = prefix + dbTag
		} else {
			colName = prefix + field.Name
		}
		// Find column index
		colIdx := -1
		for j, col := range columns {
			if col == colName {
				colIdx = j
				break
			}
		}
		if colIdx == -1 {
			continue
		}
		// Apply ScanFromDB with the scanned value
		custom.ScanFromDB(derefPtr(scanVals[colIdx]))
	}
}

// mapFields maps database columns to struct fields and returns pointers to those fields for scanning.
// It also returns post-scan hooks for ScanFromDB fields.
func mapFields(ctx context.Context, structVal reflect.Value, columns []string) ([]interface{}, []func(), error) {
	// Check for context cancellation
	if err := checkContextCancellation(ctx); err != nil {
		return nil, nil, err
	}

	// Get cached field index paths
	indexPaths, fieldIndexMap := getCachedFieldIndexPaths(structVal, columns)

	// Build pointers and post-scan hooks
	ptrs, postScanHooks, _ := buildFieldPointers(structVal, columns, indexPaths, fieldIndexMap)

	return ptrs, postScanHooks, nil
}

// analyzeFieldMapping analyzes the field mapping to identify unmapped columns and unused fields.
// This function should be called after mapFields to get debug information.
func analyzeFieldMapping(structVal reflect.Value, columns []string, indexPaths [][]int, fieldIndexMap map[string][]int, usedFields map[string]bool) ([]string, []string) {
	// Identify unmapped columns
	unmapped := identifyUnmappedColumns(columns, indexPaths)

	// Identify unused fields
	unused := identifyUnusedFields(structVal, fieldIndexMap, usedFields)

	return unmapped, unused
}

// checkContextCancellation checks if the context has been cancelled.
func checkContextCancellation(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
		return nil
	}
}

// getCachedFieldIndexPaths retrieves or builds the field index paths, using cache when possible.
func getCachedFieldIndexPaths(structVal reflect.Value, columns []string) ([][]int, map[string][]int) {
	typ := structVal.Type()
	key := cacheKey(typ, columns)
	cached, ok := fieldMapCache.Load(key)
	var indexPaths [][]int
	var fieldIndexMap map[string][]int

	if !ok {
		fieldIndexMap = getFieldIndexMap(structVal, "")
		indexPaths = buildIndexPaths(columns, fieldIndexMap)
		fieldMapCache.Store(key, indexPaths)
	} else {
		indexPaths = cached.([][]int)
		fieldIndexMap = getFieldIndexMap(structVal, "")
	}

	return indexPaths, fieldIndexMap
}

// buildIndexPaths creates index paths for each column based on the field index map.
func buildIndexPaths(columns []string, fieldIndexMap map[string][]int) [][]int {
	indexPaths := make([][]int, len(columns))
	for i, col := range columns {
		if path, ok := fieldIndexMap[col]; ok {
			indexPaths[i] = path
		} else {
			indexPaths[i] = nil
		}
	}
	return indexPaths
}

// buildFieldPointers creates pointers to struct fields and post-scan hooks for ScanFromDB fields.
func buildFieldPointers(structVal reflect.Value, columns []string, indexPaths [][]int, fieldIndexMap map[string][]int) ([]interface{}, []func(), map[string]bool) {
	ptrs := make([]interface{}, len(columns))
	usedFields := make(map[string]bool)
	var postScanHooks []func()

	for i, path := range indexPaths {
		if path != nil {
			fieldPtr := getFieldAddr(structVal, path)
			if implementsScanFromDB(fieldPtr) {
				tmp := new(interface{})
				ptrs[i] = tmp
				postScanHooks = append(postScanHooks, func(fieldPtr interface{}, tmp *interface{}) func() {
					return func() {
						fieldPtr.(ScanFromDB).ScanFromDB(*tmp)
					}
				}(fieldPtr, tmp))
			} else {
				ptrs[i] = fieldPtr
			}
			markFieldAsUsed(fieldIndexMap, path, usedFields)
		} else {
			ptrs[i] = &dummy
		}
	}

	return ptrs, postScanHooks, usedFields
}

// markFieldAsUsed marks a field as used in the usedFields map.
func markFieldAsUsed(fieldIndexMap map[string][]int, path []int, usedFields map[string]bool) {
	for k, v := range fieldIndexMap {
		if reflect.DeepEqual(v, path) {
			usedFields[k] = true
		}
	}
}

// identifyUnmappedColumns finds columns that don't have corresponding struct fields.
func identifyUnmappedColumns(columns []string, indexPaths [][]int) []string {
	unmapped := make([]string, 0)
	for i, path := range indexPaths {
		if path == nil {
			unmapped = append(unmapped, columns[i])
		}
	}
	return unmapped
}

// identifyUnusedFields finds struct fields that don't have corresponding database columns.
func identifyUnusedFields(structVal reflect.Value, fieldIndexMap map[string][]int, usedFields map[string]bool) []string {
	unused := make([]string, 0)
	for k, v := range fieldIndexMap {
		if !usedFields[k] && !isDeepField(structVal, v) {
			unused = append(unused, k)
		}
	}
	return unused
}

// implementsScanFromDB returns true if the value implements ScanFromDB.
func implementsScanFromDB(ptr interface{}) bool {
	_, ok := ptr.(ScanFromDB)
	return ok
}

// derefPtr dereferences a pointer if needed.
func derefPtr(v interface{}) interface{} {
	if rv, ok := v.(*interface{}); ok {
		return *rv
	}
	return v
}

// getFieldAddr returns the address of the field in val at the given index path.
func getFieldAddr(val reflect.Value, indexPath []int) interface{} {
	for _, idx := range indexPath {
		if val.Kind() == reflect.Ptr {
			if val.IsNil() {
				val.Set(reflect.New(val.Type().Elem()))
			}
			val = val.Elem()
		}
		val = val.Field(idx)
	}
	return val.Addr().Interface()
}

// getFieldIndexMap builds a map of column name to field index path for struct fields.
func getFieldIndexMap(val reflect.Value, prefix string) map[string][]int {
	if val.Kind() == reflect.Ptr {
		val = val.Elem()
	}
	fieldMap := make(map[string][]int)
	valType := val.Type()
	for i := 0; i < val.NumField(); i++ {
		field := valType.Field(i)
		fieldVal := val.Field(i)
		if !fieldVal.CanAddr() {
			continue
		}

		deepTag := field.Tag.Get("enty")
		if deepTag == "join" {
			// Only initialize a nested struct if it is zero (uninitialized) and never after scanning
			if fieldVal.Kind() == reflect.Ptr {
				if fieldVal.IsNil() {
					fieldVal.Set(reflect.New(field.Type.Elem()))
				}
				fieldVal = fieldVal.Elem()
			} else if fieldVal.IsZero() {
				fieldVal.Set(reflect.New(field.Type).Elem())
			}
			nestedMap := getFieldIndexMap(fieldVal, prefix)
			for k, v := range nestedMap {
				fieldMap[k] = append([]int{i}, v...)
			}
			continue
		}

		aliasTag := field.Tag.Get("alias")
		dbTag := field.Tag.Get("db")
		var colName string
		if aliasTag != "" {
			colName = prefix + aliasTag
		} else if dbTag != "" {
			colName = prefix + dbTag
		} else {
			colName = prefix + field.Name
		}
		fieldMap[colName] = []int{i}
	}
	return fieldMap
}

// isDeepField returns true if the field at the given index path has an 'enty:join' tag (i.e., is a parent for nested struct mapping).
func isDeepField(val reflect.Value, indexPath []int) bool {
	if len(indexPath) != 1 {
		return false
	}
	t := val.Type()
	if t.Kind() == reflect.Ptr {
		t = t.Elem()
	}
	if indexPath[0] < 0 || indexPath[0] >= t.NumField() {
		return false
	}
	field := t.Field(indexPath[0])
	return field.Tag.Get("enty") == "join"
}

// cacheKey is a helper function to generate a unique key for caching field index maps.
func cacheKey(typ reflect.Type, columns []string) string {
	return fmt.Sprintf("%s|%v", typ.PkgPath()+"."+typ.Name(), columns)
}
