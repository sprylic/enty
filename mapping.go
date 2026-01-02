package enty

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"sync"
)

// fieldMapCache caches field index paths for the struct type and columns.
var fieldMapCache sync.Map // map[string][][]int
var dummy interface{}      // single dummy for unmatched columns

// mapFields maps database columns to struct fields and returns pointers to those fields for scanning.
// sql.Scanner types are handled automatically by the database driver during rows.Scan().
func mapFields(ctx context.Context, structVal reflect.Value, columns []string) ([]interface{}, error) {
	// Check for context cancellation
	if err := checkContextCancellation(ctx); err != nil {
		return nil, err
	}

	// Get cached field index paths
	indexPaths, fieldIndexMap := getCachedFieldIndexPaths(structVal, columns)

	// Build pointers
	ptrs, _, _ := buildFieldPointers(structVal, columns, indexPaths, fieldIndexMap)

	return ptrs, nil
}

// analyzeFieldMapping analyzes the field mapping to identify unmapped columns and unused fields.
// This function should be called after mapFields to get debug information.
func analyzeFieldMapping(structVal reflect.Value, columns []string, indexPaths [][][]int, fieldIndexMap map[string][][]int, usedFields map[string]bool) ([]string, []string) {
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
func getCachedFieldIndexPaths(structVal reflect.Value, columns []string) ([][][]int, map[string][][]int) {
	typ := structVal.Type()
	key := cacheKey(typ, columns)
	cached, ok := fieldMapCache.Load(key)
	var indexPaths [][][]int
	var fieldIndexMap map[string][][]int

	if !ok {
		fieldIndexMap = getFieldIndexMap(structVal, "")
		indexPaths = buildIndexPaths(columns, fieldIndexMap)
		fieldMapCache.Store(key, indexPaths)
	} else {
		indexPaths = cached.([][][]int)
		fieldIndexMap = getFieldIndexMap(structVal, "")
	}

	return indexPaths, fieldIndexMap
}

// normalizeColumnName strips table prefixes from column names.
func normalizeColumnName(col string) string {
	if dotPos := strings.LastIndex(col, "."); dotPos != -1 {
		return col[dotPos+1:]
	}
	return col
}

// buildIndexPaths creates index paths for each column based on the field index map.
func buildIndexPaths(columns []string, fieldIndexMap map[string][][]int) [][][]int {
	indexPaths := make([][][]int, len(columns))
	for i, col := range columns {
		// First try exact match
		if path, ok := fieldIndexMap[col]; ok {
			indexPaths[i] = path
		} else {
			// If exact match fails and column contains a dot, try normalized match
			normalized := normalizeColumnName(col)
			if normalized != col {
				if path, ok := fieldIndexMap[normalized]; ok {
					indexPaths[i] = path
				} else {
					indexPaths[i] = nil
				}
			} else {
				indexPaths[i] = nil
			}
		}
	}
	return indexPaths
}

// buildFieldPointers creates pointers to struct fields for scanning.
// sql.Scanner types are handled automatically by the database driver during rows.Scan().
func buildFieldPointers(structVal reflect.Value, columns []string, indexPaths [][][]int, fieldIndexMap map[string][][]int) ([]interface{}, map[string]bool, map[int][]reflect.Value) {
	ptrs := make([]interface{}, len(columns))
	usedFields := make(map[string]bool)
	columnToFields := make(map[int][]reflect.Value)

	for i, path := range indexPaths {
		if len(path) > 0 {
			// Use the first field for scanning
			firstPath := path[0]
			fieldPtr := getFieldAddr(structVal, firstPath)
			ptrs[i] = fieldPtr
			markFieldAsUsed(fieldIndexMap, firstPath, usedFields)

			// Track all fields that need this column's value
			if len(path) > 1 {
				fieldVals := make([]reflect.Value, len(path))
				// First field is already scanned into via ptrs[i]
				firstFieldVal := reflect.ValueOf(fieldPtr).Elem()
				fieldVals[0] = firstFieldVal

				// Get other fields that need the same value
				for j := 1; j < len(path); j++ {
					fieldVals[j] = getFieldValue(structVal, path[j])
				}
				columnToFields[i] = fieldVals
			}
		} else {
			ptrs[i] = &dummy
		}
	}

	return ptrs, usedFields, columnToFields
}

// getFieldValue returns the reflect.Value of a field
func getFieldValue(val reflect.Value, indexPath []int) reflect.Value {
	for _, idx := range indexPath {
		if val.Kind() == reflect.Ptr {
			if val.IsNil() {
				val.Set(reflect.New(val.Type().Elem()))
			}
			val = val.Elem()
		}
		val = val.Field(idx)
	}
	return val
}

// copyColumnValues copies values from scanned fields to other fields with the same column name
func copyColumnValues(columnToFields map[int][]reflect.Value) {
	for _, fields := range columnToFields {
		if len(fields) > 1 {
			sourceVal := fields[0]
			for i := 1; i < len(fields); i++ {
				targetVal := fields[i]
				if targetVal.CanSet() {
					if sourceVal.Type().AssignableTo(targetVal.Type()) {
						targetVal.Set(sourceVal)
					} else if sourceVal.Type().ConvertibleTo(targetVal.Type()) {
						targetVal.Set(sourceVal.Convert(targetVal.Type()))
					}
				}
			}
		}
	}
}

// markFieldAsUsed marks a field as used in the usedFields map.
func markFieldAsUsed(fieldIndexMap map[string][][]int, path []int, usedFields map[string]bool) {
	for k, paths := range fieldIndexMap {
		for _, p := range paths {
			if reflect.DeepEqual(p, path) {
				usedFields[k] = true
			}
		}
	}
}

// identifyUnmappedColumns finds columns that don't have corresponding struct fields.
func identifyUnmappedColumns(columns []string, indexPaths [][][]int) []string {
	unmapped := make([]string, 0)
	for i, path := range indexPaths {
		if len(path) == 0 {
			unmapped = append(unmapped, columns[i])
		}
	}
	return unmapped
}

// identifyUnusedFields finds struct fields that don't have corresponding database columns.
func identifyUnusedFields(structVal reflect.Value, fieldIndexMap map[string][][]int, usedFields map[string]bool) []string {
	unused := make([]string, 0)
	for k, paths := range fieldIndexMap {
		if !usedFields[k] {
			isDeep := false
			for _, path := range paths {
				if isDeepField(structVal, path) {
					isDeep = true
					break
				}
			}
			if !isDeep {
				unused = append(unused, k)
			}
		}
	}
	return unused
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
func getFieldIndexMap(val reflect.Value, prefix string) map[string][][]int {
	if val.Kind() == reflect.Ptr {
		val = val.Elem()
	}
	fieldMap := make(map[string][][]int)
	valType := val.Type()
	for i := 0; i < val.NumField(); i++ {
		field := valType.Field(i)
		fieldVal := val.Field(i)
		if !fieldVal.CanAddr() {
			continue
		}

		deepTag := field.Tag.Get("enty")
		if deepTag == "join" {
			// Only initialize a nested struct if it is zero and never after scanning
			if fieldVal.Kind() == reflect.Ptr {
				if fieldVal.IsNil() {
					fieldVal.Set(reflect.New(field.Type.Elem()))
				}
				fieldVal = fieldVal.Elem()
			} else if fieldVal.IsZero() {
				fieldVal.Set(reflect.New(field.Type).Elem())
			}
			nestedMap := getFieldIndexMap(fieldVal, prefix)
			for k, paths := range nestedMap {
				for _, path := range paths {
					fieldMap[k] = append(fieldMap[k], append([]int{i}, path...))
				}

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
		fieldMap[colName] = append(fieldMap[colName], []int{i})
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
