# Enty

[![go.yml](https://github.com/sprylic/enty-dev/actions/workflows/go.yml/badge.svg)](https://github.com/sprylic/enty-dev/actions/workflows/go.yml)

A Go library for mapping SQL query results to structs.

## Features
- Map `*sql.Rows` to struct using unified Collection API
- Support for nested structs (e.g., joined tables) via `NewCollection` using the `enty:"join"` tag
- Uses struct tags (`db:"column_name"`, `enty:"join"`, and `alias:"alias"`) for flexible mapping
- Batch processing for large datasets (millions of rows)
- Streaming capabilities for memory-efficient processing
- Channel-based streaming for concurrent processing
- Context support for cancellation and timeouts

## Installation

```bash
go get github.com/sprylic/enty
```


## Quick Start

```go
import "github.com/sprylic/enty"

// Simple mapping (no joins)
rows, err := db.Query("SELECT id, name FROM users")
ctx := context.Background()
users, err := enty.NewCollection[User](rows).GetCollection(ctx)

// Deep mapping with joins
rows, err := db.Query(`
    SELECT u.id, u.name, a.street, a.city 
    FROM users u 
    JOIN addresses a ON u.address_id = a.id
`)
users, err := enty.NewCollection[User](rows).GetCollection(ctx)
```

## Struct Tags

### `db` tag
Maps database columns to struct fields:
```go
type User struct {
    ID   int    `db:"user_id"`    // Maps to column "user_id"
    Name string `db:"user_name"`  // Maps to column "user_name"
}
```

### `enty:"deep"` tag
Marks a struct field for nested mapping in deep mode:
```go
type User struct {
    ID      int     `db:"user_id"`
    Name    string  `db:"user_name"`
    Address Address `enty:"deep"`  // Will be populated in deep mode
}
```

### `alias` tag
Overrides the column name for a struct field (alternative to `db`):
```go
type User struct {
    ID   int    `db:"id" alias:"user_id"`   // Uses column "user_id"
    Name string `db:"user_name"`    // Uses column "user_name"
}
```

### Nested Struct Example
For nested structs, use the `enty:"deep"` tag to mark the field, and use `db` or `alias` to specify the column names:
```go
type Address struct {
    ID     int    `db:"id" alias:"address_id"`      // Uses column "address_id"
    Street string `db:"address_street"`     // Uses column "address_street"
    City   string `db:"address_city"`       // Uses column "address_city"
}

type User struct {
    ID      int     `db:"user_id"`
    Name    string  `db:"user_name"`
    Address Address `enty:"deep"`      // Will be populated in deep mode
}
```

## Collection API

The API provides a fluent interface for all processing modes:

### Basic Usage

```go
// Get a single User
columns := []string{"user_id", "user_name", "address_street"}
user, err := enty.NewEntity[User](row, columns)

// Get a slice of User
ec := enty.NewCollection[User](rows)
```

### Processing Methods

```go
ctx := context.Background()

// Get all results as a slice
users, err := ec.GetCollection(ctx)

// Get an iterator for row-by-row processing
iter, err := ec.GetIterator()
for iter.Next(ctx) {
    user := iter.Value()
    // Process user
}

// Process in batches
err := ec.BatchProcess(ctx, 1000, func(batch []User) error {
    // Process batch
    return nil
})

// Process one at a time
err := ec.Stream(ctx, func(user User) error {
    // Process user
    return nil
})

// Stream to channels for concurrent processing
resultChan, errorChan := ec.StreamToChannel(ctx, 100)
for user := range resultChan {
    // Process user
}
```

### Method Chaining

```go
// Configure with debug info and memory management
mm := enty.NewMemoryManager()
mm.ForceGC = true
mm.PreAllocate = true
mm.TargetMemoryBytes = 100 * 1024 * 1024 // 100MB

ec := enty.NewCollection[User](rows).
    WithDebug().
    WithMemoryManagement(mm)

// Process with configuration
ctx := context.Background()
err := ec.BatchProcess(ctx, 1000, func(batch []User) error {
    // Process batch
    return nil
})

// Get debug info after processing
debug := ec.GetDebugInfo()
if debug != nil {
    fmt.Printf("Unmapped columns: %v\n", debug.UnmappedColumns)
}
```

## Large Dataset Processing

For processing millions of rows efficiently:

### Batch Processing
```go
ctx := context.Background()
err := enty.NewCollection[User](rows).BatchProcess(ctx, 1000, func(batch []User) error {
    // Process batch of 1000 users
    for _, user := range batch {
        // Process user
    }
    return nil
})
```

### Streaming
```go
ctx := context.Background()
err := enty.NewCollection[User](rows).Stream(ctx, func(user User) error {
    // Process single user
    return nil
})
```

### Channel Streaming
```go
ctx := context.Background()
resultChan, errorChan := enty.NewCollection[User](rows).StreamToChannel(ctx, 100)

// Start worker goroutines
for i := 0; i < 4; i++ {
    go func() {
        for user := range resultChan {
            // Process user in worker
        }
    }()
}
```

## Context and Debug Support

### Context Support
```go
ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
defer cancel()

// Use context for timeouts and cancellation
users, err := ec.GetCollection(ctx)
```

### Debug Information
```go
// Enable debug info collection
ec := enty.NewCollection[User](rows).WithDebug()
ctx := context.Background()
users, err := ec.GetCollection(ctx)

// Get debug info from the collection
debug := ec.GetDebugInfo()
if debug != nil {
    fmt.Printf("Unmapped columns: %v\n", debug.UnmappedColumns)
    fmt.Printf("Unused struct tags: %v\n", debug.UnusedStructTags)
    fmt.Printf("Struct type: %s\n", debug.StructType)
}
```

## Advanced Features

### Custom Type Support
Implement `ScanFromDB` interface for custom types:
```go
type CustomType struct {
    Value string
}

func (ct *CustomType) ScanFromDB(value interface{}) error {
    // Custom unmarshaling logic
    return nil
}
```

### Memory Management
```go
// Configure advanced memory management for large datasets
mm := enty.NewMemoryManager()
mm.SetForceGC(true)                    // Force garbage collection after each batch
mm.SetPreAllocate(true)                // Pre-allocate slice capacity
mm.SetTargetMemoryBytes(100 * 1024 * 1024) // 100MB target
mm.SetMemoryPressureThreshold(75)      // 75% memory pressure threshold
mm.SetDynamicBatchSize(true)           // Enable dynamic batch size adjustment
mm.SetBatchSizeLimits(100, 5000)      // Min/max batch sizes for dynamic adjustment
mm.SetMemoryCheckInterval(5)           // Check memory every 5 batches
mm.SetEnableStats(true)                // Enable memory statistics collection

// Use explicit memory-managed batch processing
ec := enty.NewCollection[User](rows)
ctx := context.Background()
err := ec.BatchMemManaged(ctx, 1000, func(batch []User) error {
    // Process batch
    return nil
}, mm)

// Get memory statistics after processing
if stats := mm.GetStats(); stats != nil {
    fmt.Printf("Peak memory usage: %d bytes\n", stats.PeakAlloc)
    fmt.Printf("Memory pressure: %.2f%%\n", stats.MemoryPressure)
    fmt.Printf("Number of GC cycles: %d\n", stats.NumGC)
    fmt.Printf("Batch size history: %v\n", stats.BatchSizeHistory)
}
```

### Memory Management API Design

The library provides two approaches for batch processing:

#### Standard Batch Processing
```go
// Simple batch processing without memory management
ec := enty.NewCollection[User](rows)
ctx := context.Background()
err := ec.BatchProcess(ctx, 1000, func(batch []User) error {
    // Process batch
    return nil
})
```

#### Memory-Managed Batch Processing
```go
// Explicit memory-managed batch processing
mm := enty.NewMemoryManager()
mm.SetEnableStats(true)
mm.SetDynamicBatchSize(true)

ec := enty.NewCollection[User](rows)
ctx := context.Background()
err := ec.BatchMemManaged(ctx, 1000, func(batch []User) error {
    // Process batch with automatic memory management
    return nil
}, mm)
```

## Performance Considerations

- **Small datasets (< 1000 rows)**: Use `GetCollection` for simplicity
- **Medium datasets (1000-100,000 rows)**: Use `BatchProcess` with appropriate batch sizes
- **Large datasets (> 100,000 rows)**: Use `GetIterator`, `Stream`, or `StreamToChannel` for memory efficiency
- **Very large datasets with memory constraints**: Use `BatchMemManaged` with memory management for automatic batch size adjustment and garbage collection
- **Concurrent processing**: Use `StreamToChannel` with worker goroutines

## Examples

See the `examples/` directory for comprehensive examples:
- `large_dataset_processing.go` - Demonstrates batch processing and streaming
- `context_refactor_example.go` - Shows proper context usage patterns
- Basic usage examples in the test files
