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
	columns       []string
	err           error
	memoryManager *MemoryManager
	debugInfo     *DebugInfo
}

// NewEntity creates a new entity from a single sql.Row
func NewEntity[T any](ctx context.Context, row *sql.Row, columns []string) (*T, error) {
	if row == nil {
		return nil, errors.New("row is nil")
	}

	var t T
	structVal := reflect.ValueOf(&t).Elem()

	// Map fields
	fieldPtrs, err := mapFields(ctx, structVal, columns)
	if err != nil {
		return nil, err
	}

	// Scan the row
	if err := row.Scan(fieldPtrs...); err != nil {
		return nil, err
	}

	indexPaths, fieldIndexMap := getCachedFieldIndexPaths(structVal, columns)
	_, _, columnToFields := buildFieldPointers(structVal, columns, indexPaths, fieldIndexMap)
	copyColumnValues(columnToFields)

	return &t, nil
}

// NewCollection creates a new Collection
func NewCollection[T any](rows *sql.Rows) *Collection[T] {
	return &Collection[T]{
		rows: rows,
	}
}

// WithDebug enables debug info collection for the collection.
func (c *Collection[T]) WithDebug() *Collection[T] {
	c.debugInfo = &DebugInfo{}
	return c
}

// WithMemoryManagement configures memory management for the collection.
func (c *Collection[T]) WithMemoryManagement(mm *MemoryManager) *Collection[T] {
	c.memoryManager = mm
	return c
}

// GetDebugInfo returns debug information if debug was enabled for this collection.
func (c *Collection[T]) GetDebugInfo() *DebugInfo {
	return c.debugInfo
}

// GetCollection returns all rows as a slice
func (c *Collection[T]) GetCollection(ctx context.Context) ([]T, error) {
	if c.err != nil {
		return nil, c.err
	}

	var results []T
	processor := func(t T) error {
		results = append(results, t)
		return nil
	}

	return results, c.processRows(ctx, processor)
}

func (c *Collection[T]) Columns() []string {
	return c.columns
}

// RowIter provides an iterator for mapping sql.Rows to T using struct tags.
type RowIter[T any] struct {
	rows      *sql.Rows
	columns   []string
	val       T
	count     int
	err       error
	debugInfo *DebugInfo
	ctx       context.Context
}

// Next advances the iterator and prepares the next value. Returns false if no more rows or error.
func (it *RowIter[T]) Next() bool {
	if it.rows == nil {
		return false
	}

	if it.ctx != nil {
		select {
		case <-it.ctx.Done():
			it.err = it.ctx.Err()
			return false
		default:
		}
	}

	if !it.rows.Next() {
		return false
	}

	var t T
	structVal := reflect.ValueOf(&t).Elem()
	fieldPtrs, err := mapFields(it.ctx, structVal, it.columns)
	if err != nil {
		it.err = err
		return false
	}

	// Scan directly - sql.Scanner types handled automatically
	if err := it.rows.Scan(fieldPtrs...); err != nil {
		it.err = err
		return false
	}

	indexPaths, fieldIndexMap := getCachedFieldIndexPaths(structVal, it.columns)
	_, usedFields, columnToFields := buildFieldPointers(structVal, it.columns, indexPaths, fieldIndexMap)
	copyColumnValues(columnToFields)

	// Update debug info on first row
	if it.debugInfo != nil {
		// Get field mapping analysis for debug info
		unmapped, unused := analyzeFieldMapping(structVal, it.columns, indexPaths, fieldIndexMap, usedFields)
		it.debugInfo.UnmappedColumns = unmapped
		it.debugInfo.UnusedStructTags = unused
		it.debugInfo.StructType = structVal.Type().String()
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

// GetIterator returns a RowIter for iterating over rows one at a time.
func (c *Collection[T]) GetIterator(ctx context.Context) (*RowIter[T], error) {
	if c.err != nil {
		return nil, c.err
	}

	if c.rows == nil {
		return nil, errors.New("rows is nil")
	}

	columns, err := c.rows.Columns()
	if err != nil {
		return nil, err
	}

	return &RowIter[T]{rows: c.rows, columns: columns, debugInfo: c.debugInfo, ctx: ctx}, nil
}

// BatchProcess processes rows in batches using the provided processor function.
func (c *Collection[T]) BatchProcess(ctx context.Context, batchSize uint32, processor func([]T) error) error {
	if c.err != nil {
		return c.err
	}

	return c.batchProcessWithMemory(ctx, batchSize, processor, c.memoryManager)
}

// BatchMemManaged processes rows in batches with memory management.
func (c *Collection[T]) BatchMemManaged(ctx context.Context, batchSize uint32, processor func([]T) error, mm *MemoryManager) error {
	if c.err != nil {
		return c.err
	}

	if mm == nil {
		return errors.New("memory manager cannot be nil for BatchMemManaged")
	}

	return c.batchProcessWithMemory(ctx, batchSize, processor, mm)
}

// Stream processes rows one at a time using the provided processor function.
func (c *Collection[T]) Stream(ctx context.Context, processor func(T) error) error {
	if c.err != nil {
		return c.err
	}

	return c.processRows(ctx, processor)
}

// StreamToChannel streams rows to a channel for concurrent processing.
func (c *Collection[T]) StreamToChannel(ctx context.Context, bufferSize int) (<-chan T, <-chan error) {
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
			select {
			case resultChan <- t:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}

		if err := c.processRows(ctx, processor); err != nil {
			errorChan <- err
		}
	}()

	return resultChan, errorChan
}

// processRows is the row processing engine that handles all processing modes
func (c *Collection[T]) processRows(ctx context.Context, processor func(T) error) error {
	if c.rows == nil {
		return errors.New("rows is nil")
	}
	defer c.rows.Close()

	columns, err := c.rows.Columns()
	if err != nil {
		return err
	}

	c.columns = columns

	for c.rows.Next() {
		// Check for context cancellation
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		var t T
		if err := c.scanRow(ctx, &t, columns); err != nil {
			return err
		}
		if err := processor(t); err != nil {
			return err
		}
	}

	return c.rows.Err()
}

// scanRow handles the scanning of a single row with all the necessary setup
func (c *Collection[T]) scanRow(ctx context.Context, t *T, columns []string) error {
	structVal := reflect.ValueOf(t).Elem()
	fieldPtrs, err := mapFields(ctx, structVal, columns)
	if err != nil {
		return err
	}

	// Scan directly - sql.Scanner types handled automatically
	if err := c.rows.Scan(fieldPtrs...); err != nil {
		return err
	}

	indexPaths, fieldIndexMap := getCachedFieldIndexPaths(structVal, columns)
	_, usedFields, columnToFields := buildFieldPointers(structVal, columns, indexPaths, fieldIndexMap)
	copyColumnValues(columnToFields)

	// Update debug info
	if c.debugInfo != nil {
		unmapped, unused := analyzeFieldMapping(structVal, columns, indexPaths, fieldIndexMap, usedFields)
		c.debugInfo.UnmappedColumns = unmapped
		c.debugInfo.UnusedStructTags = unused
		c.debugInfo.StructType = structVal.Type().String()
	}

	return nil
}

// batchProcessWithMemory handles batch processing with optional memory management
func (c *Collection[T]) batchProcessWithMemory(ctx context.Context, batchSize uint32, processor func([]T) error, mm *MemoryManager) error {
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
		// Check for context cancellation
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		var t T
		if err := c.scanRow(ctx, &t, columns); err != nil {
			return err
		}
		batch = append(batch, t)

		// Process batch when it reaches the specified size
		if uint32(len(batch)) >= currentBatchSize {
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
						if uint32(cap(batch)) != currentBatchSize {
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
