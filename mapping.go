package enty

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
)

// ScanFromDB is the interface for custom field types to unmarshal from a DB value.
type ScanFromDB interface {
	ScanFromDB(interface{}) error
}

// fieldMapCache caches field index paths for struct type, columns, and deep flag.
var fieldMapCache sync.Map // map[string][][]int
var dummy interface{}      // single dummy for unmatched columns

// fillAllInternalCtx is like fillAllInternal but supports context-based debug info.
func fillAllInternalCtx[T any](ctx context.Context, rows *sql.Rows, deep bool) ([]T, error) {
	if rows == nil {
		return nil, errors.New("rows is nil")
	}
	defer rows.Close()

	columns, err := rows.Columns()
	if err != nil {
		return nil, err
	}

	var results []T
	for rows.Next() {
		var t T
		structVal := reflect.ValueOf(&t).Elem()
		fieldPtrs, unmapped, unused, postScanHooks, err := mapFieldsCtx(ctx, structVal, columns, deep)
		if err != nil {
			return nil, err
		}
		// Create a slice to hold the scanned values
		scanVals := make([]interface{}, len(fieldPtrs))
		for i := range fieldPtrs {
			scanVals[i] = fieldPtrs[i]
		}
		if err := rows.Scan(scanVals...); err != nil {
			return nil, err
		}
		// Execute post-scan hooks with access to scanned values
		for _, hook := range postScanHooks {
			hook()
		}
		// Handle nested custom types with access to scanned values
		if deep {
			applyNestedCustomTypes(structVal, columns, scanVals, deep)
		}
		results = append(results, t)
		if debug := debugFromContext(ctx); debug != nil && len(results) == 1 {
			debug.UnmappedColumns = unmapped
			debug.UnusedStructTags = unused
			debug.StructType = structVal.Type().String()
		}
	}
	return results, rows.Err()
}

// applyNestedCustomTypes applies ScanFromDB to custom types in nested structs.
func applyNestedCustomTypes(val reflect.Value, columns []string, scanVals []interface{}, deep bool) {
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
		if deep && joinTag != "" {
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
			applyNestedCustomTypesForStruct(fieldVal, columns, scanVals, joinTag, deep)
		}
	}
}

// applyNestedCustomTypesForStruct applies ScanFromDB to custom types in a specific nested struct.
func applyNestedCustomTypesForStruct(val reflect.Value, columns []string, scanVals []interface{}, joinTag string, deep bool) {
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
		// Check for recursive nested joins
		nestedJoinTag := field.Tag.Get("join")
		if deep && nestedJoinTag != "" {
			if fieldVal.Kind() == reflect.Ptr {
				if fieldVal.IsNil() {
					fieldVal.Set(reflect.New(field.Type.Elem()))
				}
				fieldVal = fieldVal.Elem()
			} else if fieldVal.IsZero() {
				fieldVal.Set(reflect.New(field.Type).Elem())
			}
			// Recursively apply to deeper nested structs
			applyNestedCustomTypesForStruct(fieldVal, columns, scanVals, nestedJoinTag, deep)
			continue
		}
		// Check if this field implements ScanFromDB
		iface := fieldVal.Addr().Interface()
		custom, ok := iface.(ScanFromDB)
		if !ok {
			continue
		}
		// Find the column for this field
		jcolTag := field.Tag.Get("jcol")
		dbTag := field.Tag.Get("db")
		var colName string
		if jcolTag != "" {
			colName = jcolTag
		} else if dbTag != "" {
			if strings.HasPrefix(dbTag, joinTag+"_") {
				colName = dbTag
			} else {
				colName = joinTag + "_" + dbTag
			}
		} else {
			colName = joinTag + "_" + field.Name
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

// mapFieldsCtx is like mapFields but also returns unmapped columns and unused struct tags for context-based debug info.
// It also returns a slice of post-scan hooks for ScanFromDB fields.
func mapFieldsCtx(ctx context.Context, structVal reflect.Value, columns []string, deep bool) ([]interface{}, []string, []string, []func(), error) {
	// Check for context cancellation
	select {
	case <-ctx.Done():
		return nil, nil, nil, nil, ctx.Err()
	default:
	}

	typ := structVal.Type()
	key := cacheKey(typ, columns, deep)
	cached, ok := fieldMapCache.Load(key)
	var indexPaths [][]int
	var fieldIndexMap map[string][]int
	if !ok {
		fieldIndexMap = getFieldIndexMap(structVal, deep, "")
		indexPaths = make([][]int, len(columns))
		for i, col := range columns {
			if path, ok := fieldIndexMap[col]; ok {
				indexPaths[i] = path
			} else {
				indexPaths[i] = nil
			}
		}
		fieldMapCache.Store(key, indexPaths)
	} else {
		indexPaths = cached.([][]int)
		fieldIndexMap = getFieldIndexMap(structVal, deep, "")
	}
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
			for k, v := range fieldIndexMap {
				if reflect.DeepEqual(v, path) {
					usedFields[k] = true
				}
			}
		} else {
			ptrs[i] = &dummy
		}
	}
	unmapped := make([]string, 0)
	for i, path := range indexPaths {
		if path == nil {
			unmapped = append(unmapped, columns[i])
		}
	}
	unused := make([]string, 0)
	for k, v := range fieldIndexMap {
		if !usedFields[k] && !isJoinField(structVal, v) {
			unused = append(unused, k)
		}
	}
	return ptrs, unmapped, unused, postScanHooks, nil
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
func getFieldIndexMap(val reflect.Value, deep bool, prefix string) map[string][]int {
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

		joinTag := field.Tag.Get("join")
		if deep && joinTag != "" {
			// Only initialize nested struct if it is zero (uninitialized), and never after scanning
			if fieldVal.Kind() == reflect.Ptr {
				if fieldVal.IsNil() {
					fieldVal.Set(reflect.New(field.Type.Elem()))
				}
				fieldVal = fieldVal.Elem()
			} else if fieldVal.IsZero() {
				fieldVal.Set(reflect.New(field.Type).Elem())
			}
			nestedMap := getFieldIndexMapWithJcol(fieldVal, deep, joinTag)
			for k, v := range nestedMap {
				fieldMap[k] = append([]int{i}, v...)
			}
			continue
		}

		dbTag := field.Tag.Get("db")
		if dbTag == "-" {
			continue
		}
		if dbTag == "" {
			dbTag = field.Name
		}
		colName := prefix + dbTag
		fieldMap[colName] = []int{i}
	}
	return fieldMap
}

// getFieldIndexMapWithJcol is used for nested structs with join tag, supporting jcol for join-specific column names.
func getFieldIndexMapWithJcol(val reflect.Value, deep bool, joinTag string) map[string][]int {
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
		// Support recursive nested joins
		nestedJoinTag := field.Tag.Get("join")
		if deep && nestedJoinTag != "" {
			if fieldVal.Kind() == reflect.Ptr {
				if fieldVal.IsNil() {
					fieldVal.Set(reflect.New(field.Type.Elem()))
				}
				fieldVal = fieldVal.Elem()
			} else if fieldVal.IsZero() {
				fieldVal.Set(reflect.New(field.Type).Elem())
			}
			nestedMap := getFieldIndexMapWithJcol(fieldVal, deep, nestedJoinTag)
			for k, v := range nestedMap {
				fieldMap[k] = append([]int{i}, v...)
			}
			continue
		}
		jcolTag := field.Tag.Get("jcol")
		dbTag := field.Tag.Get("db")
		var colName string
		if jcolTag != "" {
			colName = jcolTag
		} else if dbTag != "" {
			if strings.HasPrefix(dbTag, joinTag+"_") {
				colName = dbTag
			} else {
				colName = joinTag + "_" + dbTag
			}
		} else {
			colName = joinTag + "_" + field.Name
		}
		fieldMap[colName] = []int{i}
	}
	return fieldMap
}

// mapFields returns a slice of pointers to the struct fields matching the columns.
// If deep is true, it recursively matches nested structs using db tags.
// It also returns a slice of post-scan hooks for ScanFromDB fields.
func mapFields(structVal reflect.Value, columns []string, deep bool) ([]interface{}, []func(), error) {
	typ := structVal.Type()
	key := cacheKey(typ, columns, deep)
	cached, ok := fieldMapCache.Load(key)
	var indexPaths [][]int
	if !ok {
		// Build the index paths for each column
		fieldIndexMap := getFieldIndexMap(structVal, deep, "")
		indexPaths = make([][]int, len(columns))
		for i, col := range columns {
			if path, ok := fieldIndexMap[col]; ok {
				indexPaths[i] = path
			} else {
				indexPaths[i] = nil // unmatched
			}
		}
		fieldMapCache.Store(key, indexPaths)
	} else {
		indexPaths = cached.([][]int)
	}
	ptrs := make([]interface{}, len(columns))
	var postScanHooks []func()
	for i, path := range indexPaths {
		if path != nil {
			fieldPtr := getFieldAddr(structVal, path)
			if implementsScanFromDB(fieldPtr) {
				tmp := new(interface{})
				ptrs[i] = tmp
				// Capture fieldPtr and tmp for post-scan
				postScanHooks = append(postScanHooks, func(fieldPtr interface{}, tmp *interface{}) func() {
					return func() {
						fieldPtr.(ScanFromDB).ScanFromDB(*tmp)
					}
				}(fieldPtr, tmp))
			} else {
				ptrs[i] = fieldPtr
			}
		} else {
			ptrs[i] = &dummy
		}
	}
	return ptrs, postScanHooks, nil
}

// isJoinField returns true if the field at the given index path has a 'join' tag (i.e., is a parent for nested struct mapping).
func isJoinField(val reflect.Value, indexPath []int) bool {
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
	return field.Tag.Get("join") != ""
}

func fillAllInternal[T any](rows *sql.Rows, deep bool) ([]T, error) {
	if rows == nil {
		return nil, errors.New("rows is nil")
	}
	defer rows.Close()

	columns, err := rows.Columns()
	if err != nil {
		return nil, err
	}

	var results []T
	for rows.Next() {
		var t T
		structVal := reflect.ValueOf(&t).Elem()
		fieldPtrs, postScanHooks, err := mapFields(structVal, columns, deep)
		if err != nil {
			return nil, err
		}
		if err := rows.Scan(fieldPtrs...); err != nil {
			return nil, err
		}
		for _, hook := range postScanHooks {
			hook()
		}
		results = append(results, t)
	}
	return results, rows.Err()
}

// cacheKey is a helper function to generate a unique key for caching field index maps.
func cacheKey(typ reflect.Type, columns []string, deep bool) string {
	return fmt.Sprintf("%s|%v|%v", typ.PkgPath()+"."+typ.Name(), columns, deep)
}
