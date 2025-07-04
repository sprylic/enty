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

// WithMemoryManagement configures memory management for the collection.
func (c *Collection[T]) WithMemoryManagement(mm *MemoryManager) *Collection[T] {
	c.memoryManager = mm
	return c
}

// GetDebugInfo returns debug information if debug was enabled for this collection.
func (c *Collection[T]) GetDebugInfo() *DebugInfo {
	return debugFromContext(c.ctx)
}

// RowIter provides an iterator for mapping sql.Rows to T using struct tags.
type RowIter[T any] struct {
	rows    *sql.Rows
	deep    bool
	columns []string
	val     T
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
