package enty

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"time"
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

// BatchMemManaged processes rows in batches with explicit memory management.
// This method provides advanced memory management features including dynamic batch sizing,
// memory pressure monitoring, and automatic garbage collection.
func (c *Collection[T]) BatchMemManaged(batchSize int, processor func([]T) error, mm *MemoryManager) error {
	if c.err != nil {
		return c.err
	}

	if mm == nil {
		return errors.New("memory manager cannot be nil for BatchMemManaged")
	}

	// Store the memory manager temporarily for this operation
	originalMM := c.memoryManager
	c.memoryManager = mm
	defer func() {
		c.memoryManager = originalMM
	}()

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
	currentBatchSize := batchSize
	batchNum := 0

	if c.memoryManager != nil && c.memoryManager.PreAllocate {
		batch = make([]T, 0, currentBatchSize)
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
		if len(batch) >= currentBatchSize {
			if err := processor(batch); err != nil {
				return err
			}

			// Update memory statistics if enabled
			if c.memoryManager != nil && c.memoryManager.EnableStats && c.memoryManager.stats != nil {
				c.memoryManager.stats.AddBatchSize(len(batch))
			}

			batch = batch[:0] // Reset slice while keeping capacity
			batchNum++

			// Apply memory management
			if c.memoryManager != nil {
				c.memoryManager.applyMemoryManagement(batchNum)

				// Calculate optimal batch size for next batch if dynamic sizing is enabled
				if c.memoryManager.DynamicBatchSize {
					newBatchSize := c.memoryManager.calculateOptimalBatchSize(currentBatchSize)
					if newBatchSize != currentBatchSize {
						currentBatchSize = newBatchSize
						// Reallocate batch slice with new capacity if needed
						if cap(batch) != currentBatchSize {
							batch = make([]T, 0, currentBatchSize)
						}
					}
				}
			}
		}
	}

	// Process remaining items in the final batch
	if len(batch) > 0 {
		if err := processor(batch); err != nil {
			return err
		}

		// Update memory statistics for final batch
		if c.memoryManager != nil && c.memoryManager.EnableStats && c.memoryManager.stats != nil {
			c.memoryManager.stats.AddBatchSize(len(batch))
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
	currentBatchSize := batchSize
	batchNum := 0

	if c.memoryManager != nil && c.memoryManager.PreAllocate {
		batch = make([]T, 0, currentBatchSize)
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
		if len(batch) >= currentBatchSize {
			if err := processor(batch); err != nil {
				return err
			}

			// Update memory statistics if enabled
			if c.memoryManager != nil && c.memoryManager.EnableStats && c.memoryManager.stats != nil {
				c.memoryManager.stats.AddBatchSize(len(batch))
			}

			batch = batch[:0] // Reset slice while keeping capacity
			batchNum++

			// Apply memory management
			if c.memoryManager != nil {
				c.memoryManager.applyMemoryManagement(batchNum)

				// Calculate optimal batch size for next batch if dynamic sizing is enabled
				if c.memoryManager.DynamicBatchSize {
					newBatchSize := c.memoryManager.calculateOptimalBatchSize(currentBatchSize)
					if newBatchSize != currentBatchSize {
						currentBatchSize = newBatchSize
						// Reallocate batch slice with new capacity if needed
						if cap(batch) != currentBatchSize {
							batch = make([]T, 0, currentBatchSize)
						}
					}
				}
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

		// Update memory statistics for final batch
		if c.memoryManager != nil && c.memoryManager.EnableStats && c.memoryManager.stats != nil {
			c.memoryManager.stats.AddBatchSize(len(batch))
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
	fieldPtrs, postScanHooks, err := mapFields(structVal, it.columns, it.deep)
	if err != nil {
		it.err = err
		return false
	}
	if err := it.rows.Scan(fieldPtrs...); err != nil {
		it.err = err
		return false
	}
	// Execute post-scan hooks for custom types
	for _, hook := range postScanHooks {
		hook()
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
	// Memory pressure threshold percentage (0-100)
	MemoryPressureThreshold int
	// Dynamic batch size adjustment enabled
	DynamicBatchSize bool
	// Minimum batch size when using dynamic adjustment
	MinBatchSize int
	// Maximum batch size when using dynamic adjustment
	MaxBatchSize int
	// Memory check interval (number of batches)
	MemoryCheckInterval int
	// Enable memory statistics collection
	EnableStats bool
	// Memory statistics
	stats *MemoryStats
}

// MemoryStats holds memory usage statistics
type MemoryStats struct {
	InitialAlloc     uint64
	PeakAlloc        uint64
	CurrentAlloc     uint64
	TotalAlloc       uint64
	NumGC            uint32
	LastGC           time.Time
	MemoryPressure   float64
	BatchSizeHistory []int
	mu               sync.RWMutex
}

// NewMemoryStats creates a new MemoryStats instance
func NewMemoryStats() *MemoryStats {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return &MemoryStats{
		InitialAlloc:     m.Alloc,
		PeakAlloc:        m.Alloc,
		CurrentAlloc:     m.Alloc,
		TotalAlloc:       m.TotalAlloc,
		NumGC:            m.NumGC,
		LastGC:           time.Now(),
		MemoryPressure:   0.0,
		BatchSizeHistory: make([]int, 0),
	}
}

// Update updates memory statistics
func (ms *MemoryStats) Update() {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)

	ms.mu.Lock()
	defer ms.mu.Unlock()

	ms.CurrentAlloc = m.Alloc
	ms.TotalAlloc = m.TotalAlloc
	ms.NumGC = m.NumGC

	if m.Alloc > ms.PeakAlloc {
		ms.PeakAlloc = m.Alloc
	}

	// Calculate memory pressure as percentage of target (if set)
	if ms.InitialAlloc > 0 {
		growth := float64(m.Alloc-ms.InitialAlloc) / float64(ms.InitialAlloc) * 100
		ms.MemoryPressure = growth
	}
}

// GetStats returns a copy of current memory statistics
func (ms *MemoryStats) GetStats() MemoryStats {
	ms.mu.RLock()
	defer ms.mu.RUnlock()

	return MemoryStats{
		InitialAlloc:     ms.InitialAlloc,
		PeakAlloc:        ms.PeakAlloc,
		CurrentAlloc:     ms.CurrentAlloc,
		TotalAlloc:       ms.TotalAlloc,
		NumGC:            ms.NumGC,
		LastGC:           ms.LastGC,
		MemoryPressure:   ms.MemoryPressure,
		BatchSizeHistory: append([]int{}, ms.BatchSizeHistory...),
	}
}

// AddBatchSize adds a batch size to the history
func (ms *MemoryStats) AddBatchSize(size int) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	ms.BatchSizeHistory = append(ms.BatchSizeHistory, size)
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

// SetMemoryPressureThreshold sets the memory pressure threshold percentage
func (mm *MemoryManager) SetMemoryPressureThreshold(threshold int) {
	if threshold < 0 || threshold > 100 {
		threshold = 50 // default to 50%
	}
	mm.MemoryPressureThreshold = threshold
}

// SetDynamicBatchSize enables/disables dynamic batch size adjustment
func (mm *MemoryManager) SetDynamicBatchSize(enabled bool) {
	mm.DynamicBatchSize = enabled
}

// SetBatchSizeLimits sets the minimum and maximum batch sizes for dynamic adjustment
func (mm *MemoryManager) SetBatchSizeLimits(min, max int) {
	if min > 0 && max >= min {
		mm.MinBatchSize = min
		mm.MaxBatchSize = max
	}
}

// SetMemoryCheckInterval sets how often to check memory (in batches)
func (mm *MemoryManager) SetMemoryCheckInterval(interval int) {
	if interval > 0 {
		mm.MemoryCheckInterval = interval
	}
}

// SetEnableStats enables/disables memory statistics collection
func (mm *MemoryManager) SetEnableStats(enabled bool) {
	mm.EnableStats = enabled
	if enabled && mm.stats == nil {
		mm.stats = NewMemoryStats()
	}
}

// GetStats returns memory statistics if enabled
func (mm *MemoryManager) GetStats() *MemoryStats {
	if mm.stats != nil {
		return mm.stats
	}
	return nil
}

// applyMemoryManagement applies memory management strategies
func (mm *MemoryManager) applyMemoryManagement(batchNum int) {
	if mm == nil {
		return
	}

	// Update statistics if enabled
	if mm.EnableStats && mm.stats != nil {
		mm.stats.Update()
	}

	// Check memory pressure and apply strategies
	if mm.MemoryCheckInterval > 0 && batchNum%mm.MemoryCheckInterval == 0 {
		mm.checkMemoryPressure()
	}

	// Force garbage collection if enabled
	if mm.ForceGC {
		runtime.GC()
		if mm.EnableStats && mm.stats != nil {
			mm.stats.LastGC = time.Now()
		}
	}
}

// checkMemoryPressure checks current memory pressure and adjusts if needed
func (mm *MemoryManager) checkMemoryPressure() {
	if mm.stats == nil {
		return
	}

	stats := mm.stats.GetStats()

	// Check if we're exceeding target memory usage
	if mm.TargetMemoryBytes > 0 && stats.CurrentAlloc > uint64(mm.TargetMemoryBytes) {
		// Force garbage collection to try to free memory
		runtime.GC()
		if mm.EnableStats && mm.stats != nil {
			mm.stats.LastGC = time.Now()
		}
	}

	// Check memory pressure threshold
	if mm.MemoryPressureThreshold > 0 && stats.MemoryPressure > float64(mm.MemoryPressureThreshold) {
		// Memory pressure is high, could trigger additional strategies
		// For now, just log or could implement more aggressive GC
	}
}

// calculateOptimalBatchSize calculates optimal batch size based on memory pressure
func (mm *MemoryManager) calculateOptimalBatchSize(currentBatchSize int) int {
	if !mm.DynamicBatchSize || mm.stats == nil {
		return currentBatchSize
	}

	stats := mm.stats.GetStats()

	// If memory pressure is high, reduce batch size
	if stats.MemoryPressure > float64(mm.MemoryPressureThreshold) {
		newSize := currentBatchSize / 2
		if newSize >= mm.MinBatchSize {
			return newSize
		}
		return mm.MinBatchSize
	}

	// If memory pressure is low, increase batch size
	if stats.MemoryPressure < float64(mm.MemoryPressureThreshold/2) {
		newSize := currentBatchSize * 2
		if newSize <= mm.MaxBatchSize {
			return newSize
		}
		return mm.MaxBatchSize
	}

	return currentBatchSize
}

// NewMemoryManager creates a new MemoryManager with default settings.
func NewMemoryManager() *MemoryManager {
	return &MemoryManager{
		ForceGC:                 false,
		PreAllocate:             true,
		TargetMemoryBytes:       0,
		MemoryPressureThreshold: 50,
		DynamicBatchSize:        false,
		MinBatchSize:            100,
		MaxBatchSize:            10000,
		MemoryCheckInterval:     10,
		EnableStats:             false,
		stats:                   nil,
	}
}
