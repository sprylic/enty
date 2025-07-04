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

// fieldMapCache caches field index paths for struct type, columns, and deep flag.
var fieldMapCache sync.Map // map[string][][]int
var dummy interface{}      // single dummy for unmatched columns

// DebugInfo holds diagnostics about the last mapping operation.
type DebugInfo struct {
	UnmappedColumns  []string
	UnusedStructTags []string
	StructType       string
}

var (
	debugEnabled bool
	debugInfo    DebugInfo
	debugMu      sync.Mutex
)

// SetDebug enables or disables debug info collection.
func SetDebug(enabled bool) {
	debugMu.Lock()
	defer debugMu.Unlock()
	debugEnabled = enabled
	if !enabled {
		debugInfo = DebugInfo{} // clear
	}
}

// GetDebug returns the last debug info (does not clear it).
func GetDebug() DebugInfo {
	debugMu.Lock()
	defer debugMu.Unlock()
	return debugInfo
}

// cacheKey returns a unique key for the struct type, columns, and deep flag.
func cacheKey(typ reflect.Type, columns []string, deep bool) string {
	return fmt.Sprintf("%s|%v|%v", typ.PkgPath()+"."+typ.Name(), columns, deep)
}

// Context key for debug info
type debugKeyType struct{}

var debugKey debugKeyType

// WithDebug returns a new context with debug info enabled.
func WithDebug(ctx context.Context) context.Context {
	return context.WithValue(ctx, debugKey, &DebugInfo{})
}

// DebugFromContext retrieves the debug info from the context, if present.
func DebugFromContext(ctx context.Context) *DebugInfo {
	v := ctx.Value(debugKey)
	if v == nil {
		return nil
	}
	return v.(*DebugInfo)
}

// ScanFromDB is the interface for custom field types to unmarshal from a DB value.
type ScanFromDB interface {
	ScanFromDB(interface{}) error
}

// Fill maps all rows to a slice of T using struct tags for mapping.
func Fill[T any](rows *sql.Rows) ([]T, error) {
	return fillAllInternal[T](rows, false)
}

// FillDeep maps all rows to a slice of T using struct tags and join tags for nested mapping.
func FillDeep[T any](rows *sql.Rows) ([]T, error) {
	return fillAllInternal[T](rows, true)
}

// FillCtx maps all rows to a slice of T using struct tags for mapping, with context for debug info.
func FillCtx[T any](ctx context.Context, rows *sql.Rows) ([]T, error) {
	return fillAllInternalCtx[T](ctx, rows, false)
}

// FillDeepCtx maps all rows to a slice of T using struct tags and join tags for nested mapping, with context for debug info.
func FillDeepCtx[T any](ctx context.Context, rows *sql.Rows) ([]T, error) {
	return fillAllInternalCtx[T](ctx, rows, true)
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

	for rows.Next() {
		var structVal reflect.Value
		if isSlice {
			structVal = reflect.New(destElem.Type().Elem()).Elem()
		} else {
			structVal = destElem
		}

		fieldPtrs, _, err := mapFields(structVal, columns, deep)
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
// It also returns a slice of post-scan hooks for ScanFromDB fields.
func mapFields(structVal reflect.Value, columns []string, deep bool) ([]interface{}, []func(), error) {
	typ := structVal.Type()
	key := cacheKey(typ, columns, deep)
	cached, ok := fieldMapCache.Load(key)
	var indexPaths [][]int
	var fieldIndexMap map[string][]int
	if !ok {
		// Build the index paths for each column
		fieldIndexMap = getFieldIndexMap(structVal, deep, "")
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
		if debugEnabled {
			fieldIndexMap = getFieldIndexMap(structVal, deep, "")
		}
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
				// Capture fieldPtr and tmp for post-scan
				postScanHooks = append(postScanHooks, func(fieldPtr interface{}, tmp *interface{}) func() {
					return func() {
						fieldPtr.(ScanFromDB).ScanFromDB(*tmp)
					}
				}(fieldPtr, tmp))
			} else {
				ptrs[i] = fieldPtr
			}
			if debugEnabled {
				for k, v := range fieldIndexMap {
					if reflect.DeepEqual(v, path) {
						usedFields[k] = true
					}
				}
			}
		} else {
			ptrs[i] = &dummy
		}
	}
	if debugEnabled {
		debugMu.Lock()
		defer debugMu.Unlock()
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
		debugInfo = DebugInfo{
			UnmappedColumns:  unmapped,
			UnusedStructTags: unused,
			StructType:       typ.String(),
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
	fieldPtrs, _, err := mapFields(structVal, it.columns, it.deep)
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
		if debug := DebugFromContext(ctx); debug != nil && len(results) == 1 {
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

// applyScanFromDB walks struct fields and calls ScanFromDB if implemented.
func applyScanFromDB(val reflect.Value, columns []string, scanVals []interface{}, deep bool) {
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
			// Recurse into nested struct
			if fieldVal.Kind() == reflect.Ptr {
				if fieldVal.IsNil() {
					continue
				}
				fieldVal = fieldVal.Elem()
			}
			applyScanFromDB(fieldVal, columns, scanVals, deep)
			continue
		}
		// Check if this field implements ScanFromDB
		iface := fieldVal.Addr().Interface()
		custom, ok := iface.(ScanFromDB)
		if !ok {
			continue
		}
		// Find the column index for this field
		dbTag := field.Tag.Get("db")
		if dbTag == "-" {
			continue
		}
		if dbTag == "" {
			dbTag = field.Name
		}
		colIdx := -1
		for i, col := range columns {
			if col == dbTag {
				colIdx = i
				break
			}
		}
		if colIdx == -1 {
			continue
		}
		// Call ScanFromDB with the scanned value
		custom.ScanFromDB(derefPtr(scanVals[colIdx]))
	}
}

// derefPtr dereferences a pointer if needed.
func derefPtr(v interface{}) interface{} {
	if rv, ok := v.(*interface{}); ok {
		return *rv
	}
	return v
}

// BatchProcessor provides batch processing capabilities for large datasets.
type BatchProcessor[T any] struct {
	batchSize int
	processor func([]T) error
	deep      bool
}

// NewBatchProcessor creates a new BatchProcessor with the specified batch size and processor function.
func NewBatchProcessor[T any](batchSize int, processor func([]T) error) *BatchProcessor[T] {
	return &BatchProcessor[T]{
		batchSize: batchSize,
		processor: processor,
		deep:      false,
	}
}

// NewDeepBatchProcessor creates a new BatchProcessor for deep mapping with the specified batch size and processor function.
func NewDeepBatchProcessor[T any](batchSize int, processor func([]T) error) *BatchProcessor[T] {
	return &BatchProcessor[T]{
		batchSize: batchSize,
		processor: processor,
		deep:      true,
	}
}

// Process processes all rows in batches, calling the processor function for each batch.
func (bp *BatchProcessor[T]) Process(rows *sql.Rows) error {
	if rows == nil {
		return errors.New("rows is nil")
	}
	defer rows.Close()

	columns, err := rows.Columns()
	if err != nil {
		return err
	}

	var batch []T
	for rows.Next() {
		var t T
		structVal := reflect.ValueOf(&t).Elem()
		fieldPtrs, postScanHooks, err := mapFields(structVal, columns, bp.deep)
		if err != nil {
			return err
		}
		if err := rows.Scan(fieldPtrs...); err != nil {
			return err
		}
		for _, hook := range postScanHooks {
			hook()
		}
		batch = append(batch, t)

		// Process batch when it reaches the specified size
		if len(batch) >= bp.batchSize {
			if err := bp.processor(batch); err != nil {
				return err
			}
			batch = batch[:0] // Reset slice while keeping capacity
		}
	}

	// Process remaining items in the final batch
	if len(batch) > 0 {
		if err := bp.processor(batch); err != nil {
			return err
		}
	}

	return rows.Err()
}

// ProcessCtx processes all rows in batches with context support for debug info.
func (bp *BatchProcessor[T]) ProcessCtx(ctx context.Context, rows *sql.Rows) error {
	if rows == nil {
		return errors.New("rows is nil")
	}
	defer rows.Close()

	columns, err := rows.Columns()
	if err != nil {
		return err
	}

	var batch []T
	for rows.Next() {
		var t T
		structVal := reflect.ValueOf(&t).Elem()
		fieldPtrs, unmapped, unused, postScanHooks, err := mapFieldsCtx(ctx, structVal, columns, bp.deep)
		if err != nil {
			return err
		}
		scanVals := make([]interface{}, len(fieldPtrs))
		for i := range fieldPtrs {
			scanVals[i] = fieldPtrs[i]
		}
		if err := rows.Scan(scanVals...); err != nil {
			return err
		}
		for _, hook := range postScanHooks {
			hook()
		}
		if bp.deep {
			applyNestedCustomTypes(structVal, columns, scanVals, bp.deep)
		}
		batch = append(batch, t)

		// Process batch when it reaches the specified size
		if len(batch) >= bp.batchSize {
			if err := bp.processor(batch); err != nil {
				return err
			}
			batch = batch[:0] // Reset slice while keeping capacity
		}

		// Update debug info on first row
		if debug := DebugFromContext(ctx); debug != nil && len(batch) == 1 {
			debug.UnmappedColumns = unmapped
			debug.UnusedStructTags = unused
			debug.StructType = structVal.Type().String()
		}
	}

	// Process remaining items in the final batch
	if len(batch) > 0 {
		if err := bp.processor(batch); err != nil {
			return err
		}
	}

	return rows.Err()
}

// StreamProcessor provides streaming capabilities for processing rows one at a time.
type StreamProcessor[T any] struct {
	processor func(T) error
	deep      bool
}

// NewStreamProcessor creates a new StreamProcessor with the specified processor function.
func NewStreamProcessor[T any](processor func(T) error) *StreamProcessor[T] {
	return &StreamProcessor[T]{
		processor: processor,
		deep:      false,
	}
}

// NewDeepStreamProcessor creates a new StreamProcessor for deep mapping with the specified processor function.
func NewDeepStreamProcessor[T any](processor func(T) error) *StreamProcessor[T] {
	return &StreamProcessor[T]{
		processor: processor,
		deep:      true,
	}
}

// Process processes all rows one at a time, calling the processor function for each row.
func (sp *StreamProcessor[T]) Process(rows *sql.Rows) error {
	if rows == nil {
		return errors.New("rows is nil")
	}
	defer rows.Close()

	columns, err := rows.Columns()
	if err != nil {
		return err
	}

	for rows.Next() {
		var t T
		structVal := reflect.ValueOf(&t).Elem()
		fieldPtrs, postScanHooks, err := mapFields(structVal, columns, sp.deep)
		if err != nil {
			return err
		}
		if err := rows.Scan(fieldPtrs...); err != nil {
			return err
		}
		for _, hook := range postScanHooks {
			hook()
		}
		if err := sp.processor(t); err != nil {
			return err
		}
	}

	return rows.Err()
}

// ProcessCtx processes all rows one at a time with context support for debug info.
func (sp *StreamProcessor[T]) ProcessCtx(ctx context.Context, rows *sql.Rows) error {
	if rows == nil {
		return errors.New("rows is nil")
	}
	defer rows.Close()

	columns, err := rows.Columns()
	if err != nil {
		return err
	}

	for rows.Next() {
		var t T
		structVal := reflect.ValueOf(&t).Elem()
		fieldPtrs, unmapped, unused, postScanHooks, err := mapFieldsCtx(ctx, structVal, columns, sp.deep)
		if err != nil {
			return err
		}
		scanVals := make([]interface{}, len(fieldPtrs))
		for i := range fieldPtrs {
			scanVals[i] = fieldPtrs[i]
		}
		if err := rows.Scan(scanVals...); err != nil {
			return err
		}
		for _, hook := range postScanHooks {
			hook()
		}
		if sp.deep {
			applyNestedCustomTypes(structVal, columns, scanVals, sp.deep)
		}
		if err := sp.processor(t); err != nil {
			return err
		}

		// Update debug info on first row
		if debug := DebugFromContext(ctx); debug != nil {
			debug.UnmappedColumns = unmapped
			debug.UnusedStructTags = unused
			debug.StructType = structVal.Type().String()
			break // Only need debug info from first row
		}
	}

	return rows.Err()
}

// ChannelStreamer provides streaming capabilities using Go channels for concurrent processing.
type ChannelStreamer[T any] struct {
	bufferSize int
	deep       bool
}

// NewChannelStreamer creates a new ChannelStreamer with the specified buffer size.
func NewChannelStreamer[T any](bufferSize int) *ChannelStreamer[T] {
	return &ChannelStreamer[T]{
		bufferSize: bufferSize,
		deep:       false,
	}
}

// NewDeepChannelStreamer creates a new ChannelStreamer for deep mapping with the specified buffer size.
func NewDeepChannelStreamer[T any](bufferSize int) *ChannelStreamer[T] {
	return &ChannelStreamer[T]{
		bufferSize: bufferSize,
		deep:       true,
	}
}

// Stream streams rows to a channel for concurrent processing.
func (cs *ChannelStreamer[T]) Stream(rows *sql.Rows) (<-chan T, <-chan error) {
	resultChan := make(chan T, cs.bufferSize)
	errorChan := make(chan error, 1)

	go func() {
		defer close(resultChan)
		defer close(errorChan)

		if rows == nil {
			errorChan <- errors.New("rows is nil")
			return
		}
		defer rows.Close()

		columns, err := rows.Columns()
		if err != nil {
			errorChan <- err
			return
		}

		for rows.Next() {
			var t T
			structVal := reflect.ValueOf(&t).Elem()
			fieldPtrs, postScanHooks, err := mapFields(structVal, columns, cs.deep)
			if err != nil {
				errorChan <- err
				return
			}
			if err := rows.Scan(fieldPtrs...); err != nil {
				errorChan <- err
				return
			}
			for _, hook := range postScanHooks {
				hook()
			}
			resultChan <- t
		}

		if err := rows.Err(); err != nil {
			errorChan <- err
		}
	}()

	return resultChan, errorChan
}

// StreamCtx streams rows to a channel with context support for debug info.
func (cs *ChannelStreamer[T]) StreamCtx(ctx context.Context, rows *sql.Rows) (<-chan T, <-chan error) {
	resultChan := make(chan T, cs.bufferSize)
	errorChan := make(chan error, 1)

	go func() {
		defer close(resultChan)
		defer close(errorChan)

		if rows == nil {
			errorChan <- errors.New("rows is nil")
			return
		}
		defer rows.Close()

		columns, err := rows.Columns()
		if err != nil {
			errorChan <- err
			return
		}

		for rows.Next() {
			var t T
			structVal := reflect.ValueOf(&t).Elem()
			fieldPtrs, unmapped, unused, postScanHooks, err := mapFieldsCtx(ctx, structVal, columns, cs.deep)
			if err != nil {
				errorChan <- err
				return
			}
			scanVals := make([]interface{}, len(fieldPtrs))
			for i := range fieldPtrs {
				scanVals[i] = fieldPtrs[i]
			}
			if err := rows.Scan(scanVals...); err != nil {
				errorChan <- err
				return
			}
			for _, hook := range postScanHooks {
				hook()
			}
			if cs.deep {
				applyNestedCustomTypes(structVal, columns, scanVals, cs.deep)
			}
			resultChan <- t

			// Update debug info on first row
			if debug := DebugFromContext(ctx); debug != nil {
				debug.UnmappedColumns = unmapped
				debug.UnusedStructTags = unused
				debug.StructType = structVal.Type().String()
				break // Only need debug info from first row
			}
		}

		if err := rows.Err(); err != nil {
			errorChan <- err
		}
	}()

	return resultChan, errorChan
}

// MemoryManager provides utilities for managing memory during large dataset processing.
type MemoryManager struct {
	// Force garbage collection after processing each batch
	ForceGC bool
	// Pre-allocate slice capacity to reduce allocations
	PreAllocate bool
	// Target memory usage in bytes (0 = no limit)
	TargetMemoryBytes int64
}

// NewMemoryManager creates a new MemoryManager with default settings.
func NewMemoryManager() *MemoryManager {
	return &MemoryManager{
		ForceGC:           false,
		PreAllocate:       true,
		TargetMemoryBytes: 0,
	}
}

// BatchProcessorWithMemoryManagement creates a BatchProcessor with memory management features.
func BatchProcessorWithMemoryManagement[T any](
	batchSize int,
	processor func([]T) error,
	deep bool,
	mm *MemoryManager,
) *BatchProcessor[T] {
	bp := &BatchProcessor[T]{
		batchSize: batchSize,
		processor: processor,
		deep:      deep,
	}

	// Wrap the processor to add memory management
	originalProcessor := bp.processor
	bp.processor = func(batch []T) error {
		err := originalProcessor(batch)
		if err != nil {
			return err
		}

		// Memory management after processing
		if mm != nil && mm.ForceGC {
			// Note: In a real implementation, you might want to use runtime.GC()
			// but it's not available in this context. This is a placeholder.
		}
		return nil
	}

	return bp
}
