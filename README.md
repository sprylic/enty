# enty

A Go library for mapping SQL query results to structs, supporting both simple and advanced (joined/nested) mappings using struct tags.

## Features
- Map `*sql.Rows` to a slice of structs with a single call using generics
- Support for nested structs (e.g., joined tables) via `FillDeep` using the `join` tag
- Uses struct tags (`db:"column_name"`, `join:"alias"`, and `jcol:"join_column"`) for flexible mapping
- Works with any database supported by Go's `database/sql`
- Supports standard Go types and `database/sql` null types (e.g., `sql.NullInt64`)
- **NEW**: Batch processing for large datasets (millions of rows)
- **NEW**: Streaming capabilities for memory-efficient processing
- **NEW**: Channel-based streaming for concurrent processing

## Installation

```
go get github.com/sprylic/enty
```

## Usage

### Simple Mapping
Map all rows to a slice of structs:

```go
import (
    "database/sql"
    "github.com/sprylic/enty"
)

type User struct {
    ID   sql.NullInt64 `db:"user_id"`
    Name string        `db:"user_name"`
}

rows, _ := db.Query("SELECT id as user_id, name as user_name FROM users")
users, err := enty.Fill[User](rows)
```

### Advanced Mapping (Joins/Nested Structs)
Map joined results to nested structs using the `join` and `jcol` tags:

```go
import (
    "database/sql"
    "github.com/sprylic/enty"
)

type Address struct {
    ID     sql.NullInt64 `db:"id" jcol:"address_id"`
    Street string        `db:"street" jcol:"address_street"`
    Zip    string        `db:"address_zip"`
    City   string        // fallback: address_City
}

type User struct {
    ID      sql.NullInt64 `db:"user_id"`
    Name    string        `db:"user_name"`
    Address Address       `join:"address"`
}

rows, _ := db.Query(`
    SELECT u.id as user_id, u.name as user_name, a.id as address_id, a.street as address_street, a.zip as address_zip, a.city as address_City
    FROM users u
    JOIN addresses a ON u.address_id = a.id
`)
users, err := enty.FillDeep[User](rows)
```

### Iterators
Iterate over results one at a time (useful for large result sets):

#### Simple Mapping
```go
rows, _ := db.Query("SELECT id as user_id, name as user_name FROM users")
iter, err := enty.NewRowIter[User](rows)
if err != nil {
    log.Fatal(err)
}
for iter.Next() {
    user := iter.Value()
    // Use user
}
if err := iter.Err(); err != nil {
    log.Fatal(err)
}
```

#### Deep Mapping (With Joins)
```go
rows, _ := db.Query(`
    SELECT u.id as user_id, u.name as user_name, a.id as address_id, a.street as address_street
    FROM users u
    JOIN addresses a ON u.address_id = a.id
`)
iter, err := enty.NewDeepRowIter[User](rows)
if err != nil {
    log.Fatal(err)
}
for iter.Next() {
    user := iter.Value()
    // Use user (with nested Address)
}
if err := iter.Err(); err != nil {
    log.Fatal(err)
}
```

## Large Dataset Processing (Millions of Rows)

For processing millions of rows efficiently, enty provides several specialized approaches:

### 1. Batch Processing

Process rows in configurable batches to control memory usage:

#### Simple Batch Processing
```go
rows, _ := db.Query("SELECT id as user_id, name as user_name FROM users")

var totalProcessed int
batchProcessor := enty.NewBatchProcessor[User](1000, func(batch []User) error {
    // Process each batch of 1000 users
    for _, user := range batch {
        // Process user (e.g., save to file, send to API, etc.)
        totalProcessed++
    }
    return nil
})

err := batchProcessor.Process(rows)
if err != nil {
    log.Fatal(err)
}
fmt.Printf("Processed %d users\n", totalProcessed)
```

#### Deep Batch Processing (With Joins)
```go
rows, _ := db.Query(`
    SELECT u.id as user_id, u.name as user_name, a.id as address_id, a.street as address_street
    FROM users u
    JOIN addresses a ON u.address_id = a.id
`)

batchProcessor := enty.NewDeepBatchProcessor[User](500, func(batch []User) error {
    // Process each batch of 500 users with nested addresses
    for _, user := range batch {
        fmt.Printf("User %s lives at %s\n", user.Name, user.Address.Street)
    }
    return nil
})

err := batchProcessor.Process(rows)
```

### 2. Streaming Processing

Process rows one at a time for minimal memory usage:

#### Simple Streaming
```go
rows, _ := db.Query("SELECT id as user_id, name as user_name FROM users")

streamProcessor := enty.NewStreamProcessor[User](func(user User) error {
    // Process each user individually
    fmt.Printf("Processing user: %s\n", user.Name)
    return nil
})

err := streamProcessor.Process(rows)
```

#### Deep Streaming (With Joins)
```go
rows, _ := db.Query(`
    SELECT u.id as user_id, u.name as user_name, a.id as address_id, a.street as address_street
    FROM users u
    JOIN addresses a ON u.address_id = a.id
`)

streamProcessor := enty.NewDeepStreamProcessor[User](func(user User) error {
    // Process each user with nested address
    fmt.Printf("User %s lives at %s\n", user.Name, user.Address.Street)
    return nil
})

err := streamProcessor.Process(rows)
```

### 3. Channel-Based Streaming

Use Go channels for concurrent processing:

#### Simple Channel Streaming
```go
rows, _ := db.Query("SELECT id as user_id, name as user_name FROM users")

streamer := enty.NewChannelStreamer[User](100) // Buffer size of 100
resultChan, errorChan := streamer.Stream(rows)

// Process results concurrently
go func() {
    for user := range resultChan {
        // Process user in a separate goroutine
        fmt.Printf("Processing user: %s\n", user.Name)
    }
}()

// Check for errors
select {
case err := <-errorChan:
    if err != nil {
        log.Fatal(err)
    }
default:
}
```

#### Deep Channel Streaming (With Joins)
```go
rows, _ := db.Query(`
    SELECT u.id as user_id, u.name as user_name, a.id as address_id, a.street as address_street
    FROM users u
    JOIN addresses a ON u.address_id = a.id
`)

streamer := enty.NewDeepChannelStreamer[User](50)
resultChan, errorChan := streamer.Stream(rows)

// Process results with worker pool
const numWorkers = 4
for i := 0; i < numWorkers; i++ {
    go func() {
        for user := range resultChan {
            // Process user with nested address
            fmt.Printf("User %s lives at %s\n", user.Name, user.Address.Street)
        }
    }()
}

// Check for errors
select {
case err := <-errorChan:
    if err != nil {
        log.Fatal(err)
    }
default:
}
```

### 4. Memory Management

For extremely large datasets, use memory management features:

```go
rows, _ := db.Query("SELECT id as user_id, name as user_name FROM users")

// Configure memory management
mm := enty.NewMemoryManager()
mm.ForceGC = true        // Force garbage collection after each batch
mm.PreAllocate = true    // Pre-allocate slice capacity
mm.TargetMemoryBytes = 100 * 1024 * 1024 // 100MB target

// Create batch processor with memory management
batchProcessor := enty.BatchProcessorWithMemoryManagement[User](
    1000, // batch size
    func(batch []User) error {
        // Process batch
        for _, user := range batch {
            // Process user
        }
        return nil
    },
    false, // deep mapping
    mm,
)

err := batchProcessor.Process(rows)
```

### 5. Context-Based Processing

All batch and streaming processors support context for cancellation and debug info:

```go
ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
defer cancel()

ctx = enty.WithDebug(ctx) // Enable debug info

rows, _ := db.Query("SELECT id as user_id, name as user_name FROM users")

batchProcessor := enty.NewBatchProcessor[User](1000, func(batch []User) error {
    // Process batch
    return nil
})

err := batchProcessor.ProcessCtx(ctx, rows)
if err != nil {
    log.Fatal(err)
}

// Get debug info
debug := enty.DebugFromContext(ctx)
fmt.Printf("Unmapped columns: %v\n", debug.UnmappedColumns)
```

## Performance Considerations for Large Datasets

### Choosing the Right Approach

1. **Small datasets (< 10K rows)**: Use `Fill` or `FillDeep`
2. **Medium datasets (10K - 1M rows)**: Use `RowIter` or `StreamProcessor`
3. **Large datasets (1M+ rows)**: Use `BatchProcessor` or `ChannelStreamer`
4. **Memory-constrained environments**: Use `StreamProcessor` with small batches

### Recommended Batch Sizes

- **Simple mapping**: 1,000 - 10,000 rows per batch
- **Deep mapping (with joins)**: 100 - 1,000 rows per batch
- **Memory-constrained**: 100 - 500 rows per batch

### Memory Management Tips

1. **Pre-allocate slices**: Use `mm.PreAllocate = true`
2. **Force garbage collection**: Use `mm.ForceGC = true` for very large datasets
3. **Monitor memory usage**: Set `mm.TargetMemoryBytes` to limit memory consumption
4. **Use streaming for real-time processing**: Process rows as they arrive
5. **Use channels for concurrent processing**: Distribute work across multiple goroutines

### Example: Processing 10 Million Rows

```go
// Efficiently process 10 million users
rows, _ := db.Query("SELECT id as user_id, name as user_name FROM users")

var totalProcessed int64
batchProcessor := enty.NewBatchProcessor[User](5000, func(batch []User) error {
    // Process batch (e.g., save to file, send to external service)
    atomic.AddInt64(&totalProcessed, int64(len(batch)))
    
    // Log progress every 100K records
    if atomic.LoadInt64(&totalProcessed)%100000 == 0 {
        fmt.Printf("Processed %d users\n", atomic.LoadInt64(&totalProcessed))
    }
    return nil
})

err := batchProcessor.Process(rows)
if err != nil {
    log.Fatal(err)
}

fmt.Printf("Total processed: %d users\n", atomic.LoadInt64(&totalProcessed))
```

## Struct Tag Conventions
- Use `db:"column_name"` to map a struct field to a SQL column or alias.
- For nested structs, use the `join:"alias"` tag on the parent field to indicate the join/table alias or prefix.
- For join-specific column names, use the `jcol:"join_column"` tag on the nested struct fields.
- **Precedence for joined fields:**
  1. If `jcol` is present, use it as the column name (no prefix).
  2. Else if `db` is present:
     - If `db` already starts with the join tag and an underscore, use it as is.
     - Otherwise, use `joinTag + "_" + dbTag`.
  3. Else, fallback to `joinTag + "_" + field.Name`.
- Example:
  ```go
  type User struct {
      ID      sql.NullInt64 `db:"user_id"`
      Address Address       `join:"address"`
  }
  type Address struct {
      ID     sql.NullInt64 `db:"id" jcol:"address_id"`
      Street string        `db:"street" jcol:"address_street"`
      Zip    string        `db:"address_zip"`
      City   string        // fallback: address_City
  }
  ```

## Supported Types
- All basic Go types (`int`, `string`, etc.)
- `database/sql` null types (`sql.NullInt64`, `sql.NullString`, etc.)
- Nested structs (user-defined types)

## Supported Databases
- Any database supported by Go's `database/sql` (e.g., PostgreSQL, MySQL, SQLite, etc.)

## Debugging and Diagnostics

enty provides two ways to get diagnostics about mapping operations (such as unmapped columns or unused struct tags):

### Global Debug Info (Simple, Not Concurrency-Safe)

Enable debug info globally:

```go
enty.SetDebug(true)
users, err := enty.Fill[User](rows)
debug := enty.GetDebug()
fmt.Println("Unmapped columns:", debug.UnmappedColumns)
fmt.Println("Unused struct tags:", debug.UnusedStructTags)
```

### Context-Based Debug Info (Recommended for Concurrency)

Enable debug info for a specific context/goroutine:

```go
ctx := enty.WithDebug(context.Background())
users, err := enty.FillCtx[User](ctx, rows)
debug := enty.DebugFromContext(ctx)
fmt.Println("Unmapped columns:", debug.UnmappedColumns)
fmt.Println("Unused struct tags:", debug.UnusedStructTags)
```

- Use the context-based approach in concurrent/server code.
- Use the global approach for quick scripts or debugging in single-threaded code.

## Custom Field Types (ScanFromDB)

You can use custom field types in your structs by implementing the following interface:

```go
type ScanFromDB interface {
    ScanFromDB(interface{}) error
}
```

If a struct field implements this interface, enty will call `ScanFromDB` after scanning the raw DB value for that field. This works for both simple and deep mapping.

**Example:**

```go
type CustomInt struct {
    Value int64
}

func (c *CustomInt) ScanFromDB(val interface{}) error {
    if v, ok := val.(int64); ok {
        c.Value = v * 2 // custom logic
        return nil
    }
    return fmt.Errorf("not int64: %T", val)
}

type User struct {
    ID   CustomInt `db:"user_id"`
    Name string    `db:"user_name"`
}

rows, _ := db.Query("SELECT id as user_id, name as user_name FROM users")
users, err := enty.Fill[User](rows)
// users[0].ID.Value will be double the DB value
```

## License
MIT 