package enty

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
)

// Collection represents a collection of rows that can be processed in various ways.
type Collection[T any] struct {
	rows          *sql.Rows
	deep          bool
	ctx           context.Context
	columns       []string
	err           error
	memoryManager *MemoryManager
}

// NewEntity creates a new entity for mapping from a single sql.Row.
func NewEntity[T any](row *sql.Row, columns []string) (*T, error) {
	if row == nil {
		return nil, errors.New("row is nil")
	}

	var t T
	structVal := reflect.ValueOf(&t).Elem()

	// Map fields using shallow mode (deep = false)
	fieldPtrs, _, _, postScanHooks, err := mapFieldsCtx(context.Background(), structVal, columns, false)
	if err != nil {
		return nil, err
	}

	// Create scan values slice
	scanVals := make([]interface{}, len(fieldPtrs))
	for i := range fieldPtrs {
		scanVals[i] = fieldPtrs[i]
	}

	// Scan the row
	if err := row.Scan(scanVals...); err != nil {
		return nil, err
	}

	// Execute post-scan hooks
	for _, hook := range postScanHooks {
		hook()
	}

	return &t, nil
}

// NewDeepEntity creates a new entity for deep mapping (with joins) from a single sql.Row.
func NewDeepEntity[T any](row *sql.Row, columns []string) (*T, error) {
	if row == nil {
		return nil, errors.New("row is nil")
	}

	var t T
	structVal := reflect.ValueOf(&t).Elem()

	// Map fields using deep mode (deep = true)
	fieldPtrs, _, _, postScanHooks, err := mapFieldsCtx(context.Background(), structVal, columns, true)
	if err != nil {
		return nil, err
	}

	// Create scan values slice
	scanVals := make([]interface{}, len(fieldPtrs))
	for i := range fieldPtrs {
		scanVals[i] = fieldPtrs[i]
	}

	// Scan the row
	if err := row.Scan(scanVals...); err != nil {
		return nil, err
	}

	// Execute post-scan hooks
	for _, hook := range postScanHooks {
		hook()
	}

	// Handle nested custom types for deep mode
	applyNestedCustomTypes(structVal, columns, scanVals, true)

	return &t, nil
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
	c.ctx = context.WithValue(c.ctx, debugKeyType{}, &DebugInfo{})
	return c
}

// WithMemoryManagement configures memory management for the collection.
func (c *Collection[T]) WithMemoryManagement(mm *MemoryManager) *Collection[T] {
	c.memoryManager = mm
	return c
}

// GetDebugInfo returns debug information if debug was enabled for this collection.
func (c *Collection[T]) GetDebugInfo() *DebugInfo {
	return debugFromContext(c.ctx)
}

// GetCollection returns all rows as a slice (equivalent to the original Fill/FillDeep).
func (c *Collection[T]) GetCollection() ([]T, error) {
	if c.err != nil {
		return nil, c.err
	}

	var results []T
	processor := func(t T) error {
		results = append(results, t)
		return nil
	}

	return results, c.processRows(processor)
}

// GetIterator returns a RowIter for iterating over rows one at a time.
func (c *Collection[T]) GetIterator() (*RowIter[T], error) {
	if c.err != nil {
		return nil, c.err
	}

	return newRowIter[T](c.rows, c.deep, c.ctx)
}

// BatchProcess processes rows in batches using the provided processor function.
func (c *Collection[T]) BatchProcess(batchSize int, processor func([]T) error) error {
	if c.err != nil {
		return c.err
	}

	return c.batchProcessWithMemory(batchSize, processor, c.memoryManager)
}

// BatchMemManaged processes rows in batches with explicit memory management.
func (c *Collection[T]) BatchMemManaged(batchSize int, processor func([]T) error, mm *MemoryManager) error {
	if c.err != nil {
		return c.err
	}

	if mm == nil {
		return errors.New("memory manager cannot be nil for BatchMemManaged")
	}

	return c.batchProcessWithMemory(batchSize, processor, mm)
}

// Stream processes rows one at a time using the provided processor function.
func (c *Collection[T]) Stream(processor func(T) error) error {
	if c.err != nil {
		return c.err
	}

	return c.processRows(processor)
}

// StreamToChannel streams rows to a channel for concurrent processing.
func (c *Collection[T]) StreamToChannel(bufferSize int) (<-chan T, <-chan error) {
	resultChan := make(chan T, bufferSize)
	errorChan := make(chan error, 1)

	if c.err != nil {
		errorChan <- c.err
		close(errorChan)
		return make(chan T), errorChan
	}

	go func() {
		defer close(resultChan)
		defer close(errorChan)

		processor := func(t T) error {
			resultChan <- t
			return nil
		}

		if err := c.processRows(processor); err != nil {
			errorChan <- err
		}
	}()

	return resultChan, errorChan
}

// processRows is the unified row processing engine that handles all processing modes
func (c *Collection[T]) processRows(processor func(T) error) error {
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
		if err := c.scanRow(&t, columns); err != nil {
			return err
		}
		if err := processor(t); err != nil {
			return err
		}
	}

	return c.rows.Err()
}

// scanRow handles the scanning of a single row with all the necessary setup
func (c *Collection[T]) scanRow(t *T, columns []string) error {
	structVal := reflect.ValueOf(t).Elem()
	fieldPtrs, unmapped, unused, postScanHooks, err := mapFieldsCtx(c.ctx, structVal, columns, c.deep)
	if err != nil {
		return err
	}

	// Create scan values slice
	scanVals := make([]interface{}, len(fieldPtrs))
	for i := range fieldPtrs {
		scanVals[i] = fieldPtrs[i]
	}

	if err := c.rows.Scan(scanVals...); err != nil {
		return err
	}

	// Execute post-scan hooks
	for _, hook := range postScanHooks {
		hook()
	}

	// Handle nested custom types for deep mode
	if c.deep {
		applyNestedCustomTypes(structVal, columns, scanVals, c.deep)
	}

	// Update debug info on first row
	if debug := debugFromContext(c.ctx); debug != nil {
		debug.UnmappedColumns = unmapped
		debug.UnusedStructTags = unused
		debug.StructType = structVal.Type().String()
	}

	return nil
}

// batchProcessWithMemory handles batch processing with optional memory management
func (c *Collection[T]) batchProcessWithMemory(batchSize int, processor func([]T) error, mm *MemoryManager) error {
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

	// Pre-allocate if memory manager suggests it
	if mm != nil && mm.PreAllocate {
		batch = make([]T, 0, currentBatchSize)
	}

	for c.rows.Next() {
		var t T
		if err := c.scanRow(&t, columns); err != nil {
			return err
		}
		batch = append(batch, t)

		// Process batch when it reaches the specified size
		if len(batch) >= currentBatchSize {
			if err := processor(batch); err != nil {
				return err
			}

			// Update memory statistics if enabled
			if mm != nil && mm.EnableStats && mm.stats != nil {
				mm.stats.AddBatchSize(len(batch))
			}

			batch = batch[:0] // Reset slice while keeping capacity
			batchNum++

			// Apply memory management
			if mm != nil {
				mm.applyMemoryManagement(batchNum)

				// Calculate optimal batch size for next batch if dynamic sizing is enabled
				if mm.DynamicBatchSize {
					newBatchSize := mm.calculateOptimalBatchSize(currentBatchSize)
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
		if mm != nil && mm.EnableStats && mm.stats != nil {
			mm.stats.AddBatchSize(len(batch))
		}
	}

	return c.rows.Err()
}

// RowIter provides an iterator for mapping sql.Rows to T using struct tags.
type RowIter[T any] struct {
	rows    *sql.Rows
	deep    bool
	ctx     context.Context
	columns []string
	val     T
	count   int
	err     error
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
	fieldPtrs, _, _, postScanHooks, err := mapFieldsCtx(it.ctx, structVal, it.columns, it.deep)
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

// Columns returns the column names from sql.Rows.Columns()
func (it *RowIter[T]) Columns() []string {
	return it.columns
}

// Close closes the sql.Rows
func (it *RowIter[T]) Close() error {
	return it.rows.Close()
}

// Err returns the first error encountered by the iterator.
func (it *RowIter[T]) Err() error {
	return it.err
}

func newRowIter[T any](rows *sql.Rows, deep bool, ctx context.Context) (*RowIter[T], error) {
	if rows == nil {
		return nil, errors.New("rows is nil")
	}
	columns, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	return &RowIter[T]{rows: rows, deep: deep, ctx: ctx, columns: columns}, nil
}
