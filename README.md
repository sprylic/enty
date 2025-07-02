# enty

A Go library for mapping SQL query results to structs, supporting both simple and advanced (joined/nested) mappings using struct tags.

## Features
- Map `*sql.Rows` to a slice of structs with a single call using generics
- Support for nested structs (e.g., joined tables) via `FillDeep` using the `join` tag
- Uses struct tags (`db:"column_name"`, `join:"alias"`, and `jcol:"join_column"`) for flexible mapping
- Works with any database supported by Go's `database/sql`
- Supports standard Go types and `database/sql` null types (e.g., `sql.NullInt64`)

## Installation

```
go get github.com/trevorak/enty
```

## Usage

### Simple Mapping
Map all rows to a slice of structs:

```go
import (
    "database/sql"
    "github.com/trevorak/enty"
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
    "github.com/trevorak/enty"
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