package enty

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

type State struct {
	ID   sql.NullInt64 `db:"id" jcol:"state_id"`
	Name string        `db:"name" jcol:"state_name"`
}

type Address struct {
	ID     sql.NullInt64 `db:"id" jcol:"address_id"`
	Street string        `db:"street" jcol:"address_street"`
	Zip    string        `db:"address_zip"`
	City   string        // fallback: address_City
	State  State         `join:"state"`
}

type User struct {
	ID      sql.NullInt64 `db:"user_id"`
	Name    string        `db:"user_name"`
	Address Address       `join:"address"`
}

type CustomInt struct {
	Value  int64
	Called bool
}

func (c *CustomInt) ScanFromDB(val interface{}) error {
	c.Called = true
	if v, ok := val.(int64); ok {
		c.Value = v * 2 // for test, double the value
		return nil
	}
	return fmt.Errorf("not int64: %T", val)
}

type CustomUser struct {
	ID   CustomInt `db:"user_id"`
	Name string    `db:"user_name"`
}

type CustomAddress struct {
	ID     CustomInt `db:"id" jcol:"address_id"`
	Street string    `db:"street" jcol:"address_street"`
}

type CustomUserWithNested struct {
	ID      CustomInt     `db:"user_id"`
	Name    string        `db:"user_name"`
	Address CustomAddress `join:"address"`
}

func setupTestDB(t *testing.T) *sql.DB {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatalf("failed to open db: %v", err)
	}
	_, err = db.Exec(`
		CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, address_id INTEGER);
		CREATE TABLE addresses (id INTEGER PRIMARY KEY, street TEXT, zip TEXT, city TEXT, state_id INTEGER);
		CREATE TABLE states (id INTEGER PRIMARY KEY, name TEXT);
		INSERT INTO states (id, name) VALUES (100, 'CA'), (200, 'NY');
		INSERT INTO addresses (id, street, zip, city, state_id) VALUES (1, 'Main St', '12345', 'Springfield', 100), (2, 'Second St', '67890', 'Shelbyville', 200);
		INSERT INTO users (id, name, address_id) VALUES (10, 'Alice', 1), (20, 'Bob', 2);
	`)
	if err != nil {
		t.Fatalf("failed to setup schema: %v", err)
	}
	return db
}

// TestNewCollection_Simple tests the new unified API with simple mapping
func TestNewCollection_Simple(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	// Insert more test data
	for i := 0; i < 100; i++ {
		db.Exec(`INSERT INTO users (id, name, address_id) VALUES (?, ?, ?)`, 1000+i, fmt.Sprintf("User%d", i), 1+(i%2))
	}

	rows, err := db.Query(`SELECT id as user_id, name as user_name FROM users ORDER BY id`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	// Test GetCollection
	ec := NewCollection[User](rows)
	users, err := ec.GetCollection()
	if err != nil {
		t.Fatalf("GetCollection failed: %v", err)
	}
	if len(users) != 102 { // 2 original + 100 new
		t.Errorf("expected 102 users, got %d", len(users))
	}
}

// TestNewDeepCollection_Deep tests the new unified API with deep mapping
func TestNewDeepCollection_Deep(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	// Insert more test data
	for i := 0; i < 50; i++ {
		db.Exec(`INSERT INTO users (id, name, address_id) VALUES (?, ?, ?)`, 1000+i, fmt.Sprintf("User%d", i), 1+(i%2))
	}

	rows, err := db.Query(`
		SELECT u.id as user_id, u.name as user_name, a.id as address_id, a.street as address_street, a.zip as address_zip, a.city as address_City
		FROM users u
		JOIN addresses a ON u.address_id = a.id
		ORDER BY u.id
	`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	// Test GetCollection with deep mapping
	ec := NewDeepCollection[User](rows)
	users, err := ec.GetCollection()
	if err != nil {
		t.Fatalf("GetCollection failed: %v", err)
	}
	if len(users) != 52 { // 2 original + 50 new
		t.Errorf("expected 52 users, got %d", len(users))
	}

	// Verify nested structs are properly populated
	for _, user := range users {
		if user.Address.ID.Int64 == 0 {
			t.Errorf("user %d has no address ID", user.ID.Int64)
		}
		if user.Address.Street == "" {
			t.Errorf("user %d has no address street", user.ID.Int64)
		}
	}
}

// TestCollection_GetIterator tests the GetIterator method
func TestCollection_GetIterator(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	// Insert more test data
	for i := 0; i < 50; i++ {
		db.Exec(`INSERT INTO users (id, name, address_id) VALUES (?, ?, ?)`, 1000+i, fmt.Sprintf("User%d", i), 1+(i%2))
	}

	rows, err := db.Query(`SELECT id as user_id, name as user_name FROM users ORDER BY id`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	ec := NewCollection[User](rows)
	iter, err := ec.GetIterator()
	if err != nil {
		t.Fatalf("GetIterator failed: %v", err)
	}

	var users []User
	for iter.Next() {
		users = append(users, iter.Value())
	}
	if err := iter.Err(); err != nil {
		t.Fatalf("iterator error: %v", err)
	}

	if len(users) != 52 { // 2 original + 50 new
		t.Errorf("expected 52 users, got %d", len(users))
	}
}

// TestCollection_BatchProcess tests the BatchProcess method
func TestCollection_BatchProcess(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	// Insert more test data
	for i := 0; i < 100; i++ {
		db.Exec(`INSERT INTO users (id, name, address_id) VALUES (?, ?, ?)`, 1000+i, fmt.Sprintf("User%d", i), 1+(i%2))
	}

	rows, err := db.Query(`SELECT id as user_id, name as user_name FROM users ORDER BY id`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	var processedBatches [][]User
	var totalProcessed int

	ec := NewCollection[User](rows)
	err = ec.BatchProcess(10, func(batch []User) error {
		processedBatches = append(processedBatches, append([]User{}, batch...))
		totalProcessed += len(batch)
		return nil
	})

	if err != nil {
		t.Fatalf("BatchProcess failed: %v", err)
	}

	// Should have processed all users (102 total: 2 original + 100 new)
	if totalProcessed != 102 {
		t.Errorf("expected 102 users processed, got %d", totalProcessed)
	}

	// Should have multiple batches
	if len(processedBatches) < 10 {
		t.Errorf("expected at least 10 batches, got %d", len(processedBatches))
	}
}

// TestCollection_Stream tests the Stream method
func TestCollection_Stream(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	// Insert more test data
	for i := 0; i < 50; i++ {
		db.Exec(`INSERT INTO users (id, name, address_id) VALUES (?, ?, ?)`, 1000+i, fmt.Sprintf("User%d", i), 1+(i%2))
	}

	rows, err := db.Query(`SELECT id as user_id, name as user_name FROM users ORDER BY id`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	var processedUsers []User
	var totalProcessed int

	ec := NewCollection[User](rows)
	err = ec.Stream(func(user User) error {
		processedUsers = append(processedUsers, user)
		totalProcessed++
		return nil
	})

	if err != nil {
		t.Fatalf("Stream failed: %v", err)
	}

	// Should have processed all users (52 total: 2 original + 50 new)
	if totalProcessed != 52 {
		t.Errorf("expected 52 users processed, got %d", totalProcessed)
	}

	if len(processedUsers) != 52 {
		t.Errorf("expected 52 users in slice, got %d", len(processedUsers))
	}
}

// TestCollection_StreamToChannel tests the StreamToChannel method
func TestCollection_StreamToChannel(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	// Insert more test data
	for i := 0; i < 30; i++ {
		db.Exec(`INSERT INTO users (id, name, address_id) VALUES (?, ?, ?)`, 1000+i, fmt.Sprintf("User%d", i), 1+(i%2))
	}

	rows, err := db.Query(`SELECT id as user_id, name as user_name FROM users ORDER BY id`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	ec := NewCollection[User](rows)
	resultChan, errorChan := ec.StreamToChannel(5)

	var processedUsers []User
	var totalProcessed int

	// Process results from channel
	for user := range resultChan {
		processedUsers = append(processedUsers, user)
		totalProcessed++
	}

	// Check for errors
	select {
	case err := <-errorChan:
		if err != nil {
			t.Fatalf("streaming failed: %v", err)
		}
	default:
	}

	// Should have processed all users (32 total: 2 original + 30 new)
	if totalProcessed != 32 {
		t.Errorf("expected 32 users processed, got %d", totalProcessed)
	}

	if len(processedUsers) != 32 {
		t.Errorf("expected 32 users in slice, got %d", len(processedUsers))
	}
}

// TestCollection_WithContext tests the WithContext method
func TestCollection_WithContext(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	rows, err := db.Query(`SELECT id as user_id, name as user_name FROM users WHERE id = 10`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	ec := NewCollection[User](rows).WithContext(ctx)
	users, err := ec.GetCollection()
	if err != nil {
		t.Fatalf("GetCollection with context failed: %v", err)
	}

	if len(users) != 1 {
		t.Errorf("expected 1 user, got %d", len(users))
	}
}

// TestCollection_WithDebug tests the WithDebug method
func TestCollection_WithDebug(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	// Add a column that does not map to any struct field
	rows, err := db.Query(`SELECT id as user_id, name as user_name, 123 as extra_column FROM users WHERE id = 10`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	ec := NewCollection[User](rows).WithDebug()
	_, err = ec.GetCollection()
	if err != nil {
		t.Fatalf("GetCollection with debug failed: %v", err)
	}

	// Get debug info from context
	debug := ec.GetDebugInfo()
	if debug == nil {
		t.Fatal("expected debug info, got nil")
	}
	if len(debug.UnmappedColumns) == 0 || debug.UnmappedColumns[0] != "extra_column" {
		t.Errorf("expected unmapped column 'extra_column', got %v", debug.UnmappedColumns)
	}
}

// TestCollection_DeepWithDebug tests deep mapping with debug info
func TestCollection_DeepWithDebug(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	// Query missing a struct tag (e.g., omit address_zip)
	rows, err := db.Query(`
		SELECT u.id as user_id, u.name as user_name, a.id as address_id, a.street as address_street, a.city as address_City
		FROM users u
		JOIN addresses a ON u.address_id = a.id
		WHERE u.id = 10
	`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	ec := NewDeepCollection[User](rows).WithDebug()
	_, err = ec.GetCollection()
	if err != nil {
		t.Fatalf("GetCollection with debug failed: %v", err)
	}

	// Get debug info from context
	debug := ec.GetDebugInfo()
	if debug == nil {
		t.Fatal("expected debug info, got nil")
	}
	found := false
	for _, tag := range debug.UnusedStructTags {
		if tag == "address_zip" {
			found = true
		}
	}
	if !found {
		t.Errorf("expected unused struct tag 'address_zip', got %v", debug.UnusedStructTags)
	}
}

// TestCollection_MethodChaining tests method chaining
func TestCollection_MethodChaining(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	rows, err := db.Query(`SELECT id as user_id, name as user_name FROM users WHERE id = 10`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Test method chaining
	var totalProcessed int
	ec := NewCollection[User](rows).
		WithContext(ctx).
		WithDebug()

	err = ec.Stream(func(user User) error {
		totalProcessed++
		return nil
	})

	if err != nil {
		t.Fatalf("Stream with method chaining failed: %v", err)
	}

	if totalProcessed != 1 {
		t.Errorf("expected 1 user processed, got %d", totalProcessed)
	}
}

// BenchmarkNewCollection_GetCollection benchmarks the new unified API
func BenchmarkNewCollection_GetCollection(b *testing.B) {
	db := setupTestDB(&testing.T{})
	defer db.Close()

	// Insert more rows for a meaningful benchmark
	for i := 0; i < 10000; i++ {
		db.Exec(`INSERT INTO users (id, name, address_id) VALUES (?, ?, ?)`, 1000+i, fmt.Sprintf("User%d", i), 1+(i%2))
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := db.Query(`SELECT id as user_id, name as user_name FROM users`)
		if err != nil {
			b.Fatalf("query failed: %v", err)
		}

		ec := NewCollection[User](rows)
		_, err = ec.GetCollection()
		if err != nil {
			b.Fatalf("GetCollection failed: %v", err)
		}
	}
}

// BenchmarkNewCollection_BatchProcess benchmarks batch processing with the new API
func BenchmarkNewCollection_BatchProcess(b *testing.B) {
	db := setupTestDB(&testing.T{})
	defer db.Close()

	// Insert more rows for a meaningful benchmark
	for i := 0; i < 10000; i++ {
		db.Exec(`INSERT INTO users (id, name, address_id) VALUES (?, ?, ?)`, 1000+i, fmt.Sprintf("User%d", i), 1+(i%2))
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := db.Query(`SELECT id as user_id, name as user_name FROM users`)
		if err != nil {
			b.Fatalf("query failed: %v", err)
		}

		var totalProcessed int
		ec := NewCollection[User](rows)
		err = ec.BatchProcess(1000, func(batch []User) error {
			totalProcessed += len(batch)
			return nil
		})
		if err != nil {
			b.Fatalf("BatchProcess failed: %v", err)
		}
	}
}

// BenchmarkNewCollection_Stream benchmarks streaming with the new API
func BenchmarkNewCollection_Stream(b *testing.B) {
	db := setupTestDB(&testing.T{})
	defer db.Close()

	// Insert more rows for a meaningful benchmark
	for i := 0; i < 10000; i++ {
		db.Exec(`INSERT INTO users (id, name, address_id) VALUES (?, ?, ?)`, 1000+i, fmt.Sprintf("User%d", i), 1+(i%2))
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := db.Query(`SELECT id as user_id, name as user_name FROM users`)
		if err != nil {
			b.Fatalf("query failed: %v", err)
		}

		var totalProcessed int
		ec := NewCollection[User](rows)
		err = ec.Stream(func(user User) error {
			totalProcessed++
			return nil
		})
		if err != nil {
			b.Fatalf("Stream failed: %v", err)
		}
	}
}
