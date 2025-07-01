package enty

import (
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
)

// fieldMapCache caches field index paths for struct type, columns, and deep flag.
var fieldMapCache sync.Map // map[string][][]int
var dummy interface{}      // single dummy for unmatched columns

// cacheKey returns a unique key for the struct type, columns, and deep flag.
func cacheKey(typ reflect.Type, columns []string, deep bool) string {
	return fmt.Sprintf("%s|%v|%v", typ.PkgPath()+"."+typ.Name(), columns, deep)
}

// Fill maps all rows to a slice of T using struct tags for mapping.
func Fill[T any](rows *sql.Rows) ([]T, error) {
	return fillAllInternal[T](rows, false)
}

// FillDeep maps all rows to a slice of T using struct tags and join tags for nested mapping.
func FillDeep[T any](rows *sql.Rows) ([]T, error) {
	return fillAllInternal[T](rows, true)
}

// fillInternal is the core implementation for Fill and FillDeep.
func fillInternal(rows *sql.Rows, dest interface{}, deep bool) error {
	if rows == nil {
		return errors.New("rows is nil")
	}
	defer rows.Close()

	destVal := reflect.ValueOf(dest)
	if destVal.Kind() != reflect.Ptr || destVal.IsNil() {
		return errors.New("dest must be a non-nil pointer to a struct or slice")
	}
	destElem := destVal.Elem()
	isSlice := destElem.Kind() == reflect.Slice

	columns, err := rows.Columns()
	if err != nil {
		return err
	}

	rowCount := 0
	for rows.Next() {
		var structVal reflect.Value
		if isSlice {
			structVal = reflect.New(destElem.Type().Elem()).Elem()
		} else {
			structVal = destElem
		}

		fieldPtrs, err := mapFields(structVal, columns, deep)
		if err != nil {
			return err
		}
		if err := rows.Scan(fieldPtrs...); err != nil {
			return err
		}

		if isSlice {
			destElem.Set(reflect.Append(destElem, structVal))
		} else {
			// For a single struct, only scan the first row
			break
		}
		rowCount++
	}
	return rows.Err()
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
func mapFields(structVal reflect.Value, columns []string, deep bool) ([]interface{}, error) {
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
	for i, path := range indexPaths {
		if path != nil {
			ptrs[i] = getFieldAddr(structVal, path)
		} else {
			ptrs[i] = &dummy
		}
	}
	return ptrs, nil
}

// MappingConfig defines how columns map to nested structs for advanced mapping.
type MappingConfig struct {
	// TODO: Define mapping configuration fields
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
		fieldPtrs, err := mapFields(structVal, columns, deep)
		if err != nil {
			return nil, err
		}
		if err := rows.Scan(fieldPtrs...); err != nil {
			return nil, err
		}
		results = append(results, t)
	}
	return results, rows.Err()
}

// RowIter provides an iterator for mapping sql.Rows to T using struct tags.
type RowIter[T any] struct {
	rows    *sql.Rows
	deep    bool
	columns []string
	val     T
	err     error
}

// NewRowIter creates a new RowIter for simple mapping.
func NewRowIter[T any](rows *sql.Rows) (*RowIter[T], error) {
	return newRowIter[T](rows, false)
}

// NewDeepRowIter creates a new RowIter for deep (join) mapping.
func NewDeepRowIter[T any](rows *sql.Rows) (*RowIter[T], error) {
	return newRowIter[T](rows, true)
}

func newRowIter[T any](rows *sql.Rows, deep bool) (*RowIter[T], error) {
	if rows == nil {
		return nil, errors.New("rows is nil")
	}
	columns, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	return &RowIter[T]{rows: rows, deep: deep, columns: columns}, nil
}

// Next advances the iterator and prepares the next value. Returns false if no more rows or error.
func (it *RowIter[T]) Next() bool {
	if it.rows == nil {
		return false
	}
	if !it.rows.Next() {
		return false
	}
	var t T
	structVal := reflect.ValueOf(&t).Elem()
	fieldPtrs, err := mapFields(structVal, it.columns, it.deep)
	if err != nil {
		it.err = err
		return false
	}
	if err := it.rows.Scan(fieldPtrs...); err != nil {
		it.err = err
		return false
	}
	it.val = t
	return true
}

// Value returns the current value. Call after Next() returns true.
func (it *RowIter[T]) Value() T {
	return it.val
}

// Err returns the first error encountered by the iterator.
func (it *RowIter[T]) Err() error {
	return it.err
}
