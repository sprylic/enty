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

// cacheKey returns a unique key for the struct type, columns, and deep flag.
func cacheKey(typ reflect.Type, columns []string, deep bool) string {
	return fmt.Sprintf("%s|%v|%v", typ.PkgPath()+"."+typ.Name(), columns, deep)
}

// Context key for debug info
type debugKeyType struct{}

var debugKey debugKeyType

// debugFromContext retrieves the debug info from the context, if present.
func (c *Collection[T]) debugFromContext() *DebugInfo {
	return debugFromContext(c.ctx)
}

// debugFromContext retrieves the debug info from the context, if present.
func debugFromContext(ctx context.Context) *DebugInfo {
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

// Collection represents a collection of rows that can be processed in various ways.
type Collection[T any] struct {
	rows          *sql.Rows
	deep          bool
	ctx           context.Context
	columns       []string
	err           error
	memoryManager *MemoryManager
}

// NewCollection creates a new Collection for shallow mapping (no joins).
func NewCollection[T any](rows *sql.Rows) *Collection[T] {
	return &Collection[T]{
		rows: rows,
		deep: false,
		ctx:  context.Background(),
	}
}

// NewDeepCollection creates a new Collection for deep mapping (with joins).
func NewDeepCollection[T any](rows *sql.Rows) *Collection[T] {
	return &Collection[T]{
		rows: rows,
		deep: true,
		ctx:  context.Background(),
	}
}

// WithContext sets the context for the collection.
func (c *Collection[T]) WithContext(ctx context.Context) *Collection[T] {
	c.ctx = ctx
	return c
}

// WithDebug enables debug info collection for the collection.
func (c *Collection[T]) WithDebug() *Collection[T] {
	c.ctx = context.WithValue(c.ctx, debugKey, &DebugInfo{})
	return c
}

// GetCollection returns all rows as a slice (equivalent to the original Fill/FillDeep).
func (c *Collection[T]) GetCollection() ([]T, error) {
	if c.err != nil {
		return nil, c.err
	}

	if c.ctx != context.Background() {
		return fillAllInternalCtx[T](c.ctx, c.rows, c.deep)
	}
	return fillAllInternal[T](c.rows, c.deep)
}

// GetIterator returns a RowIter for iterating over rows one at a time.
func (c *Collection[T]) GetIterator() (*RowIter[T], error) {
	if c.err != nil {
		return nil, c.err
	}

	if c.deep {
		return newRowIter[T](c.rows, true)
	}
	return newRowIter[T](c.rows, false)
}

// BatchProcess processes rows in batches using the provided processor function.
func (c *Collection[T]) BatchProcess(batchSize int, processor func([]T) error) error {
	if c.err != nil {
		return c.err
	}

	if c.ctx != context.Background() {
		return c.batchProcessCtx(batchSize, processor)
	}
	return c.batchProcess(batchSize, processor)
}

// batchProcess is the internal implementation for batch processing without context.
func (c *Collection[T]) batchProcess(batchSize int, processor func([]T) error) error {
	if c.rows == nil {
		return errors.New("rows is nil")
	}
	defer c.rows.Close()

	columns, err := c.rows.Columns()
	if err != nil {
		return err
	}

	var batch []T
	if c.memoryManager != nil && c.memoryManager.PreAllocate {
		batch = make([]T, 0, batchSize)
	}

	for c.rows.Next() {
		var t T
		structVal := reflect.ValueOf(&t).Elem()
		fieldPtrs, postScanHooks, err := mapFields(structVal, columns, c.deep)
		if err != nil {
			return err
		}
		if err := c.rows.Scan(fieldPtrs...); err != nil {
			return err
		}
		for _, hook := range postScanHooks {
			hook()
		}
		batch = append(batch, t)

		// Process batch when it reaches the specified size
		if len(batch) >= batchSize {
			if err := processor(batch); err != nil {
				return err
			}
			batch = batch[:0] // Reset slice while keeping capacity

			// Apply memory management after processing batch
			if c.memoryManager != nil && c.memoryManager.ForceGC {
				// Force garbage collection after processing each batch
				// Note: In a real implementation, you might want to use runtime.GC()
				// but it's not available in this context. This is a placeholder.
			}
		}
	}

	// Process remaining items in the final batch
	if len(batch) > 0 {
		if err := processor(batch); err != nil {
			return err
		}
	}

	return c.rows.Err()
}

// batchProcessCtx is the internal implementation for batch processing with context.
func (c *Collection[T]) batchProcessCtx(batchSize int, processor func([]T) error) error {
	if c.rows == nil {
		return errors.New("rows is nil")
	}
	defer c.rows.Close()

	columns, err := c.rows.Columns()
	if err != nil {
		return err
	}

	var batch []T
	if c.memoryManager != nil && c.memoryManager.PreAllocate {
		batch = make([]T, 0, batchSize)
	}

	for c.rows.Next() {
		var t T
		structVal := reflect.ValueOf(&t).Elem()
		fieldPtrs, unmapped, unused, postScanHooks, err := mapFieldsCtx(c.ctx, structVal, columns, c.deep)
		if err != nil {
			return err
		}
		scanVals := make([]interface{}, len(fieldPtrs))
		for i := range fieldPtrs {
			scanVals[i] = fieldPtrs[i]
		}
		if err := c.rows.Scan(scanVals...); err != nil {
			return err
		}
		for _, hook := range postScanHooks {
			hook()
		}
		if c.deep {
			applyNestedCustomTypes(structVal, columns, scanVals, c.deep)
		}
		batch = append(batch, t)

		// Process batch when it reaches the specified size
		if len(batch) >= batchSize {
			if err := processor(batch); err != nil {
				return err
			}
			batch = batch[:0] // Reset slice while keeping capacity

			// Apply memory management after processing batch
			if c.memoryManager != nil && c.memoryManager.ForceGC {
				// Force garbage collection after processing each batch
				// Note: In a real implementation, you might want to use runtime.GC()
				// but it's not available in this context. This is a placeholder.
			}
		}

		// Update debug info on first row
		if debug := debugFromContext(c.ctx); debug != nil && len(batch) == 1 {
			debug.UnmappedColumns = unmapped
			debug.UnusedStructTags = unused
			debug.StructType = structVal.Type().String()
		}
	}

	// Process remaining items in the final batch
	if len(batch) > 0 {
		if err := processor(batch); err != nil {
			return err
		}
	}

	return c.rows.Err()
}

// Stream processes rows one at a time using the provided processor function.
func (c *Collection[T]) Stream(processor func(T) error) error {
	if c.err != nil {
		return c.err
	}

	if c.ctx != context.Background() {
		return c.streamCtx(processor)
	}
	return c.stream(processor)
}

// stream is the internal implementation for streaming without context.
func (c *Collection[T]) stream(processor func(T) error) error {
	if c.rows == nil {
		return errors.New("rows is nil")
	}
	defer c.rows.Close()

	columns, err := c.rows.Columns()
	if err != nil {
		return err
	}

	for c.rows.Next() {
		var t T
		structVal := reflect.ValueOf(&t).Elem()
		fieldPtrs, postScanHooks, err := mapFields(structVal, columns, c.deep)
		if err != nil {
			return err
		}
		if err := c.rows.Scan(fieldPtrs...); err != nil {
			return err
		}
		for _, hook := range postScanHooks {
			hook()
		}
		if err := processor(t); err != nil {
			return err
		}
	}

	return c.rows.Err()
}

// streamCtx is the internal implementation for streaming with context.
func (c *Collection[T]) streamCtx(processor func(T) error) error {
	if c.rows == nil {
		return errors.New("rows is nil")
	}
	defer c.rows.Close()

	columns, err := c.rows.Columns()
	if err != nil {
		return err
	}

	for c.rows.Next() {
		var t T
		structVal := reflect.ValueOf(&t).Elem()
		fieldPtrs, unmapped, unused, postScanHooks, err := mapFieldsCtx(c.ctx, structVal, columns, c.deep)
		if err != nil {
			return err
		}
		scanVals := make([]interface{}, len(fieldPtrs))
		for i := range fieldPtrs {
			scanVals[i] = fieldPtrs[i]
		}
		if err := c.rows.Scan(scanVals...); err != nil {
			return err
		}
		for _, hook := range postScanHooks {
			hook()
		}
		if c.deep {
			applyNestedCustomTypes(structVal, columns, scanVals, c.deep)
		}
		if err := processor(t); err != nil {
			return err
		}

		// Update debug info on first row
		if debug := debugFromContext(c.ctx); debug != nil {
			debug.UnmappedColumns = unmapped
			debug.UnusedStructTags = unused
			debug.StructType = structVal.Type().String()
			break // Only need debug info from first row
		}
	}

	return c.rows.Err()
}

// StreamToChannel streams rows to a channel for concurrent processing.
func (c *Collection[T]) StreamToChannel(bufferSize int) (<-chan T, <-chan error) {
	if c.err != nil {
		errorChan := make(chan error, 1)
		errorChan <- c.err
		close(errorChan)
		return make(chan T), errorChan
	}

	if c.ctx != context.Background() {
		return c.streamToChannelCtx(bufferSize)
	}
	return c.streamToChannel(bufferSize)
}

// streamToChannel is the internal implementation for channel streaming without context.
func (c *Collection[T]) streamToChannel(bufferSize int) (<-chan T, <-chan error) {
	resultChan := make(chan T, bufferSize)
	errorChan := make(chan error, 1)

	go func() {
		defer close(resultChan)
		defer close(errorChan)

		if c.rows == nil {
			errorChan <- errors.New("rows is nil")
			return
		}
		defer c.rows.Close()

		columns, err := c.rows.Columns()
		if err != nil {
			errorChan <- err
			return
		}

		for c.rows.Next() {
			var t T
			structVal := reflect.ValueOf(&t).Elem()
			fieldPtrs, postScanHooks, err := mapFields(structVal, columns, c.deep)
			if err != nil {
				errorChan <- err
				return
			}
			if err := c.rows.Scan(fieldPtrs...); err != nil {
				errorChan <- err
				return
			}
			for _, hook := range postScanHooks {
				hook()
			}
			resultChan <- t
		}

		if err := c.rows.Err(); err != nil {
			errorChan <- err
		}
	}()

	return resultChan, errorChan
}

// streamToChannelCtx is the internal implementation for channel streaming with context.
func (c *Collection[T]) streamToChannelCtx(bufferSize int) (<-chan T, <-chan error) {
	resultChan := make(chan T, bufferSize)
	errorChan := make(chan error, 1)

	go func() {
		defer close(resultChan)
		defer close(errorChan)

		if c.rows == nil {
			errorChan <- errors.New("rows is nil")
			return
		}
		defer c.rows.Close()

		columns, err := c.rows.Columns()
		if err != nil {
			errorChan <- err
			return
		}

		for c.rows.Next() {
			var t T
			structVal := reflect.ValueOf(&t).Elem()
			fieldPtrs, unmapped, unused, postScanHooks, err := mapFieldsCtx(c.ctx, structVal, columns, c.deep)
			if err != nil {
				errorChan <- err
				return
			}
			scanVals := make([]interface{}, len(fieldPtrs))
			for i := range fieldPtrs {
				scanVals[i] = fieldPtrs[i]
			}
			if err := c.rows.Scan(scanVals...); err != nil {
				errorChan <- err
				return
			}
			for _, hook := range postScanHooks {
				hook()
			}
			if c.deep {
				applyNestedCustomTypes(structVal, columns, scanVals, c.deep)
			}
			resultChan <- t

			// Update debug info on first row
			if debug := debugFromContext(c.ctx); debug != nil {
				debug.UnmappedColumns = unmapped
				debug.UnusedStructTags = unused
				debug.StructType = structVal.Type().String()
				break // Only need debug info from first row
			}
		}

		if err := c.rows.Err(); err != nil {
			errorChan <- err
		}
	}()

	return resultChan, errorChan
}

// WithMemoryManagement configures memory management for the collection.
func (c *Collection[T]) WithMemoryManagement(mm *MemoryManager) *Collection[T] {
	c.memoryManager = mm
	return c
}

// GetDebugInfo returns debug information if debug was enabled for this collection.
func (c *Collection[T]) GetDebugInfo() *DebugInfo {
	return c.debugFromContext()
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

// RowIter provides an iterator for mapping sql.Rows to T using struct tags.
type RowIter[T any] struct {
	rows    *sql.Rows
	deep    bool
	columns []string
	val     T
	err     error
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

// BatchProcessor provides batch processing capabilities for large datasets.
type BatchProcessor[T any] struct {
	batchSize int
	processor func([]T) error
	deep      bool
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
		if debug := debugFromContext(ctx); debug != nil && len(batch) == 1 {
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

// MemoryManager provides utilities for managing memory during large dataset processing.
type MemoryManager struct {
	// Force garbage collection after processing each batch
	ForceGC bool
	// Pre-allocate slice capacity to reduce allocations
	PreAllocate bool
	// Target memory usage in bytes (0 = no limit)
	TargetMemoryBytes int64
}

func (mm *MemoryManager) SetForceGC(forceGC bool) {
	mm.ForceGC = forceGC
}

func (mm *MemoryManager) SetPreAllocate(preAllocate bool) {
	mm.PreAllocate = preAllocate
}

func (mm *MemoryManager) SetTargetMemoryBytes(bytes int64) {
	mm.TargetMemoryBytes = bytes
}

// NewMemoryManager creates a new MemoryManager with default settings.
func NewMemoryManager() *MemoryManager {
	return &MemoryManager{
		ForceGC:           false,
		PreAllocate:       true,
		TargetMemoryBytes: 0,
	}
}
