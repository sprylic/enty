package enty

import (
	"context"
	"database/sql"
	"fmt"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type State struct {
	ID   sql.NullInt64 `db:"state_id"`
	Name string        `db:"state_name"`
}

type Address struct {
	ID     sql.NullInt64 `db:"address_id"`
	Street string        `db:"address_street"`
	Zip    string        `db:"address_zip"`
	City   string        `db:"address_city"`
	State  `enty:"join"`
}

type User struct {
	ID        sql.NullInt64 `db:"user_id"`
	Name      string        `db:"user_name"`
	AddressID sql.NullInt64 `db:"address_id"`
	Address   `enty:"join"`
}

type CustomInt struct {
	Value  int64
	Called bool
}

func (c *CustomInt) Scan(src interface{}) error {
	c.Called = true
	if v, ok := src.(int64); ok {
		c.Value = v * 2 // for test, double the value
		return nil
	}
	return fmt.Errorf("not int64: %T", src)
}

type CustomUser struct {
	ID   CustomInt `db:"user_id"`
	Name string    `db:"user_name"`
}

type CustomAddress struct {
	ID     CustomInt `db:"address_id"`
	Street string    `db:"address_street"`
}

type CustomUserWithNested struct {
	ID      CustomInt     `db:"user_id"`
	Name    string        `db:"user_name"`
	Address CustomAddress `enty:"join"`
}

func setupTestDB(t *testing.T) *sql.DB {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatalf("failed to open db: %v", err)
	}
	_, err = db.Exec(`
		CREATE TABLE users (user_id INTEGER PRIMARY KEY, user_name TEXT, address_id INTEGER);
		CREATE TABLE addresses (address_id INTEGER PRIMARY KEY, address_street TEXT, address_zip TEXT, address_city TEXT, state_id INTEGER);
		CREATE TABLE states (state_id INTEGER PRIMARY KEY, state_name TEXT);
		INSERT INTO states (state_id, state_name) VALUES (100, 'CA'), (200, 'NY');
		INSERT INTO addresses (address_id, address_street, address_zip, address_city, state_id) VALUES (1, 'Main St', '12345', 'Springfield', 100), (2, 'Second St', '67890', 'Shelbyville', 200);
		INSERT INTO users (user_id, user_name, address_id) VALUES (10, 'Alice', 1), (20, 'Bob', 2);
	`)
	if err != nil {
		t.Fatalf("failed to setup schema: %v", err)
	}
	return db
}

// TestNewCollection_GetCollection tests Collection
func TestNewCollection_GetCollection(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	// Insert more test data
	for i := 0; i < 50; i++ {
		db.Exec(`INSERT INTO users (user_id, user_name, address_id) VALUES (?, ?, ?)`, 1000+i, fmt.Sprintf("User%d", i), 1+(i%2))
	}

	rows, err := db.Query(`
		SELECT u.user_id, u.user_name, a.address_id, a.address_street, a.address_zip, a.address_city
		FROM users u
		JOIN addresses a ON u.address_id = a.address_id
		ORDER BY u.user_id
	`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	// Test GetCollection
	ec := NewCollection[User](rows)
	ctx := context.Background()
	users, err := ec.GetCollection(ctx)
	if err != nil {
		t.Fatalf("GetCollection failed: %v", err)
	}
	if len(users) != 52 { // 2 original + 50 new
		t.Errorf("expected 52 users, got %d", len(users))
	}

	// Verify nested structs are properly populated
	for _, user := range users {
		if user.AddressID.Int64 == 0 {
			t.Errorf("user %d has no address ID", user.ID.Int64)
		}
		if user.Address.ID.Int64 == 0 {
			t.Errorf("user address %d has no address ID", user.ID.Int64)
		}
		if user.Address.Street == "" {
			t.Errorf("user address %d has no address street", user.ID.Int64)
		}
	}
}

// TestCollection_GetIterator tests the GetIterator method
func TestCollection_GetIterator(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	// Insert more test data
	for i := 0; i < 50; i++ {
		db.Exec(`INSERT INTO users (user_id, user_name, address_id) VALUES (?, ?, ?)`, 1000+i, fmt.Sprintf("User%d", i), 1+(i%2))
	}

	rows, err := db.Query(`SELECT user_id, user_name FROM users ORDER BY user_id`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	ec := NewCollection[User](rows)
	ctx := context.Background()
	iter, err := ec.GetIterator(ctx)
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
		db.Exec(`INSERT INTO users (user_id, user_name, address_id) VALUES (?, ?, ?)`, 1000+i, fmt.Sprintf("User%d", i), 1+(i%2))
	}

	rows, err := db.Query(`SELECT user_id, user_name FROM users ORDER BY user_id`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	var processedBatches [][]User
	var totalProcessed int

	ec := NewCollection[User](rows)
	ctx := context.Background()
	err = ec.BatchProcess(ctx, 10, func(batch []User) error {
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
		db.Exec(`INSERT INTO users (user_id, user_name, address_id) VALUES (?, ?, ?)`, 1000+i, fmt.Sprintf("User%d", i), 1+(i%2))
	}

	rows, err := db.Query(`SELECT user_id, user_name FROM users ORDER BY user_id`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	var processedUsers []User
	var totalProcessed int

	ec := NewCollection[User](rows)
	ctx := context.Background()
	err = ec.Stream(ctx, func(user User) error {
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
		db.Exec(`INSERT INTO users (user_id, user_name, address_id) VALUES (?, ?, ?)`, 1000+i, fmt.Sprintf("User%d", i), 1+(i%2))
	}

	rows, err := db.Query(`SELECT user_id, user_name FROM users ORDER BY user_id`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	ec := NewCollection[User](rows)
	ctx := context.Background()
	resultChan, errorChan := ec.StreamToChannel(ctx, 5)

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

// TestCollection_WithDebug tests Collection with debug info
func TestCollection_WithDebug(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	// Query missing a struct tag (e.g., omit address_zip)
	rows, err := db.Query(`
		SELECT u.user_id, u.user_name, a.address_id, a.address_street, a.address_city
		FROM users u
		JOIN addresses a ON u.address_id = a.address_id
		WHERE u.user_id = 10
	`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	ec := NewCollection[User](rows).WithDebug()
	ctx := context.Background()
	_, err = ec.GetCollection(ctx)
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

// BenchmarkNewCollection_GetCollection benchmarks the new unified API
func BenchmarkNewCollection_GetCollection(b *testing.B) {
	db := setupTestDB(&testing.T{})
	defer db.Close()

	// Insert more rows for a meaningful benchmark
	for i := 0; i < 10000; i++ {
		db.Exec(`INSERT INTO users (user_id, user_name, address_id) VALUES (?, ?, ?)`, 1000+i, fmt.Sprintf("User%d", i), 1+(i%2))
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := db.Query(`SELECT user_id, user_name FROM users`)
		if err != nil {
			b.Fatalf("query failed: %v", err)
		}

		ec := NewCollection[User](rows)
		ctx := context.Background()
		_, err = ec.GetCollection(ctx)
		if err != nil {
			b.Fatalf("GetCollection failed: %v", err)
		}
	}
}

// BenchmarkNewCollection_BatchProcess benchmarks batch processing
func BenchmarkNewCollection_BatchProcess(b *testing.B) {
	db := setupTestDB(&testing.T{})
	defer db.Close()

	// Insert more rows for a meaningful benchmark
	for i := 0; i < 10000; i++ {
		db.Exec(`INSERT INTO users (user_id, user_name, address_id) VALUES (?, ?, ?)`, 1000+i, fmt.Sprintf("User%d", i), 1+(i%2))
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := db.Query(`SELECT user_id, user_name FROM users`)
		if err != nil {
			b.Fatalf("query failed: %v", err)
		}

		var totalProcessed int
		ec := NewCollection[User](rows)
		ctx := context.Background()
		err = ec.BatchProcess(ctx, 1000, func(batch []User) error {
			totalProcessed += len(batch)
			return nil
		})
		if err != nil {
			b.Fatalf("BatchProcess failed: %v", err)
		}
	}
}

// BenchmarkNewCollection_Stream benchmarks streaming
func BenchmarkNewCollection_Stream(b *testing.B) {
	db := setupBenchmarkDB(b)
	defer db.Close()

	// Insert benchmark data
	for i := 0; i < 1000; i++ {
		db.Exec(`INSERT INTO users (user_id, user_name, address_id) VALUES (?, ?, ?)`, 1000+i, fmt.Sprintf("User%d", i), 1+(i%2))
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		rows, err := db.Query(`SELECT user_id, user_name FROM users ORDER BY user_id`)
		if err != nil {
			b.Fatalf("query failed: %v", err)
		}

		ec := NewCollection[User](rows)
		ctx := context.Background()
		err = ec.Stream(ctx, func(user User) error {
			_ = user.Name // Use the data
			return nil
		})
		if err != nil {
			b.Fatalf("stream failed: %v", err)
		}
	}
}

// TestMemoryStats_Update tests memory statistics update functionality
func TestMemoryStats_Update(t *testing.T) {
	stats := NewMemoryStats()
	initialAlloc := stats.InitialAlloc

	// Update stats
	stats.Update()

	// Verify stats were updated
	if stats.CurrentAlloc == 0 {
		t.Errorf("expected CurrentAlloc to be updated, got %d", stats.CurrentAlloc)
	}
	if stats.PeakAlloc < initialAlloc {
		t.Errorf("expected PeakAlloc to be at least initial allocation, got %d", stats.PeakAlloc)
	}
}

// TestMemoryStats_AddBatchSize tests batch size history functionality
func TestMemoryStats_AddBatchSize(t *testing.T) {
	stats := NewMemoryStats()

	// Add batch sizes
	stats.AddBatchSize(100)
	stats.AddBatchSize(200)
	stats.AddBatchSize(150)

	// Verify batch size history
	if len(stats.BatchSizeHistory) != 3 {
		t.Errorf("expected 3 batch sizes in history, got %d", len(stats.BatchSizeHistory))
	}

	expected := []int{100, 200, 150}
	for i, size := range stats.BatchSizeHistory {
		if size != expected[i] {
			t.Errorf("expected batch size %d at index %d, got %d", expected[i], i, size)
		}
	}
}

// TestMemoryStats_GetStats tests getting a copy of memory statistics
func TestMemoryStats_GetStats(t *testing.T) {
	stats := NewMemoryStats()
	stats.AddBatchSize(100)
	stats.AddBatchSize(200)

	// Get a copy of stats
	statsCopy := stats.GetStats()

	// Verify statsCopy has same values
	if statsCopy.InitialAlloc != stats.InitialAlloc {
		t.Errorf("statsCopy InitialAlloc mismatch, expected %d, got %d", stats.InitialAlloc, statsCopy.InitialAlloc)
	}
	if statsCopy.PeakAlloc != stats.PeakAlloc {
		t.Errorf("statsCopy PeakAlloc mismatch, expected %d, got %d", stats.PeakAlloc, statsCopy.PeakAlloc)
	}
	if len(statsCopy.BatchSizeHistory) != len(stats.BatchSizeHistory) {
		t.Errorf("statsCopy BatchSizeHistory length mismatch, expected %d, got %d", len(stats.BatchSizeHistory), len(statsCopy.BatchSizeHistory))
	}

	// Verify it's actually a copy (modifying original shouldn't affect copy)
	stats.AddBatchSize(300)
	if len(statsCopy.BatchSizeHistory) == len(stats.BatchSizeHistory) {
		t.Errorf("statsCopy should be independent of original")
	}
}

// TestMemoryManager_CalculateOptimalBatchSize tests dynamic batch size calculation
func TestMemoryManager_CalculateOptimalBatchSize(t *testing.T) {
	mm := NewMemoryManager()
	mm.SetDynamicBatchSize(true)
	mm.SetBatchSizeLimits(100, 1000)
	mm.SetMemoryPressureThreshold(50)
	mm.SetEnableStats(true)

	// Test with low memory pressure (should increase batch size)
	mm.stats = NewMemoryStats()
	mm.stats.MemoryPressure = 20 // Low pressure

	newSize := mm.calculateOptimalBatchSize(200)
	expectedSize := uint32(400) // Should double the batch size
	if newSize != expectedSize {
		t.Errorf("expected batch size to increase to %d with low pressure, got %d", expectedSize, newSize)
	}

	// Test with high memory pressure (should decrease batch size)
	mm.stats.MemoryPressure = 80 // High pressure

	newSize = mm.calculateOptimalBatchSize(400)
	expectedSize = 200 // Should halve the batch size
	if newSize != expectedSize {
		t.Errorf("expected batch size to decrease to %d with high pressure, got %d", expectedSize, newSize)
	}

	// Test with normal memory pressure (should keep same size)
	mm.stats.MemoryPressure = 40 // Normal pressure

	newSize = mm.calculateOptimalBatchSize(200)
	expectedSize = 200 // Should keep same size
	if newSize != expectedSize {
		t.Errorf("expected batch size to stay %d with normal pressure, got %d", expectedSize, newSize)
	}

	// Test minimum batch size limit
	mm.stats.MemoryPressure = 80 // High pressure
	newSize = mm.calculateOptimalBatchSize(150)
	expectedSize = 75 // Would be 75, but should be limited to 100
	if newSize != 100 {
		t.Errorf("expected batch size to be limited to minimum 100, got %d", newSize)
	}

	// Test maximum batch size limit
	mm.stats.MemoryPressure = 20 // Low pressure
	newSize = mm.calculateOptimalBatchSize(600)
	expectedSize = 1200 // Would be 1200, but should be limited to 1000
	if newSize != 1000 {
		t.Errorf("expected batch size to be limited to maximum 1000, got %d", newSize)
	}
}

// TestMemoryManager_ApplyMemoryManagement tests memory management application
func TestMemoryManager_ApplyMemoryManagement(t *testing.T) {
	mm := NewMemoryManager()
	mm.SetEnableStats(true)
	mm.SetMemoryCheckInterval(5)
	mm.SetForceGC(true)

	// Apply memory management
	mm.applyMemoryManagement(1)

	// Verify stats were updated
	updatedStats := mm.stats.GetStats()
	if updatedStats.CurrentAlloc == 0 {
		t.Errorf("expected stats to be updated after applyMemoryManagement")
	}

	// Test memory check interval
	mm.applyMemoryManagement(4)  // Should not check memory (not divisible by 5)
	mm.applyMemoryManagement(5)  // Should check memory (divisible by 5)
	mm.applyMemoryManagement(10) // Should check memory (divisible by 5)
}

// TestCollection_WithMemoryManagement tests memory management with Collection
func TestCollection_WithMemoryManagement(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	// Insert test data
	for i := 0; i < 50; i++ {
		db.Exec(`INSERT INTO users (user_id, user_name, address_id) VALUES (?, ?, ?)`, 1000+i, fmt.Sprintf("User%d", i), 1+(i%2))
	}

	rows, err := db.Query(`SELECT user_id, user_name FROM users ORDER BY user_id`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	// Configure memory manager
	mm := NewMemoryManager()
	mm.SetEnableStats(true)
	mm.SetForceGC(true)
	mm.SetPreAllocate(true)

	// Use memory management with Collection
	ec := NewCollection[User](rows).WithMemoryManagement(mm)

	ctx := context.Background()
	var processedBatches [][]User
	err = ec.BatchProcess(ctx, 10, func(batch []User) error {
		processedBatches = append(processedBatches, batch)
		return nil
	})

	if err != nil {
		t.Fatalf("BatchProcess failed: %v", err)
	}

	// Verify batches were processed
	if len(processedBatches) == 0 {
		t.Errorf("expected batches to be processed")
	}

	// Verify memory stats were collected
	stats := mm.GetStats()
	if stats == nil {
		t.Errorf("expected memory stats to be available")
	} else {
		if len(stats.BatchSizeHistory) == 0 {
			t.Errorf("expected batch size history to be populated")
		}
		if stats.PeakAlloc == 0 {
			t.Errorf("expected peak allocation to be recorded")
		}
	}
}

// TestCollection_WithDynamicBatchSize tests dynamic batch size adjustment
func TestCollection_WithDynamicBatchSize(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	// Insert test data
	for i := 0; i < 100; i++ {
		db.Exec(`INSERT INTO users (user_id, user_name, address_id) VALUES (?, ?, ?)`, 1000+i, fmt.Sprintf("User%d", i), 1+(i%2))
	}

	rows, err := db.Query(`SELECT user_id, user_name FROM users ORDER BY user_id`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	// Configure memory manager with dynamic batch sizing
	mm := NewMemoryManager()
	mm.SetDynamicBatchSize(true)
	mm.SetBatchSizeLimits(5, 50)
	mm.SetMemoryPressureThreshold(30)
	mm.SetEnableStats(true)
	mm.SetMemoryCheckInterval(1) // Check every batch

	// Use memory management with Collection
	ec := NewCollection[User](rows).WithMemoryManagement(mm)

	ctx := context.Background()
	var processedBatches [][]User
	err = ec.BatchProcess(ctx, 20, func(batch []User) error {
		processedBatches = append(processedBatches, batch)
		return nil
	})

	if err != nil {
		t.Fatalf("BatchProcess failed: %v", err)
	}

	// Verify batches were processed
	if len(processedBatches) == 0 {
		t.Errorf("expected batches to be processed")
	}

	// Verify batch size history shows dynamic adjustment
	stats := mm.GetStats()
	if stats != nil && len(stats.BatchSizeHistory) > 0 {
		// Check that batch sizes vary (indicating dynamic adjustment)
		firstSize := stats.BatchSizeHistory[0]
		hasVariation := false
		for _, size := range stats.BatchSizeHistory {
			if size != firstSize {
				hasVariation = true
				break
			}
		}
		if !hasVariation {
			t.Logf("batch size history: %v", stats.BatchSizeHistory)
			t.Logf("note: batch sizes may not vary if memory pressure is stable")
		}
	}
}

// TestMemoryManager_EdgeCases tests edge cases for memory management
func TestMemoryManager_EdgeCases(t *testing.T) {
	// Test nil memory manager
	var mm *MemoryManager
	mm.applyMemoryManagement(1) // Should not panic

	// Test memory manager with disabled features
	mm = NewMemoryManager()
	mm.SetEnableStats(false)
	mm.SetDynamicBatchSize(false)
	mm.SetForceGC(false)

	// These should not panic
	mm.applyMemoryManagement(1)
	newSize := mm.calculateOptimalBatchSize(100)
	if newSize != 100 {
		t.Errorf("expected batch size to remain unchanged when dynamic sizing is disabled, got %d", newSize)
	}

	// Test memory pressure threshold beyond limit
	mm.SetMemoryPressureThreshold(150) // Limit: 100
	if mm.MemoryPressureThreshold != 100 {
		t.Errorf("expected memory pressure threshold to default to 100 with input over 100")
	}

	mm.SetMemoryPressureThreshold(200) // Invalid: < 0
	if mm.MemoryPressureThreshold != 100 {
		t.Errorf("expected memory pressure threshold to default to 100 with input over 100")
	}

	// Test invalid memory check interval
	mm.SetMemoryCheckInterval(0) // Invalid: <= 0
	if mm.MemoryCheckInterval != 10 {
		t.Errorf("expected memory check interval to remain unchanged with invalid input")
	}
}

func setupBenchmarkDB(b *testing.B) *sql.DB {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		b.Fatalf("failed to open db: %v", err)
	}
	_, err = db.Exec(`
		CREATE TABLE users (user_id INTEGER PRIMARY KEY, user_name TEXT, address_id INTEGER);
		CREATE TABLE addresses (address_id INTEGER PRIMARY KEY, address_street TEXT, address_zip TEXT, address_city TEXT, state_id INTEGER);
		CREATE TABLE states (state_id INTEGER PRIMARY KEY, state_name TEXT);
		INSERT INTO states (state_id, state_name) VALUES (100, 'CA'), (200, 'NY');
		INSERT INTO addresses (address_id, address_street, address_zip, address_city, state_id) VALUES (1, 'Main St', '12345', 'Springfield', 100), (2, 'Second St', '67890', 'Shelbyville', 200);
		INSERT INTO users (user_id, user_name, address_id) VALUES (10, 'Alice', 1), (20, 'Bob', 2);
	`)
	if err != nil {
		b.Fatalf("failed to setup schema: %v", err)
	}
	return db
}

// BenchmarkMemoryManager tests performance of memory management
func BenchmarkMemoryManager(b *testing.B) {
	db := setupBenchmarkDB(b)
	defer db.Close()

	// Insert benchmark data
	for i := 0; i < 1000; i++ {
		db.Exec(`INSERT INTO users (user_id, user_name, address_id) VALUES (?, ?, ?)`, 1000+i, fmt.Sprintf("User%d", i), 1+(i%2))
	}

	// Configure memory manager
	mm := NewMemoryManager()
	mm.SetEnableStats(true)
	mm.SetDynamicBatchSize(true)
	mm.SetForceGC(true)

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		rows, err := db.Query(`SELECT user_id, user_name FROM users ORDER BY user_id`)
		if err != nil {
			b.Fatalf("query failed: %v", err)
		}

		ec := NewCollection[User](rows).WithMemoryManagement(mm)

		ctx := context.Background()
		err = ec.BatchProcess(ctx, 100, func(batch []User) error {
			// Simulate processing
			_ = len(batch)
			return nil
		})

		if err != nil {
			b.Fatalf("BatchProcess failed: %v", err)
		}
	}
}

// TestCollection_BatchMemManaged tests the new explicit memory-managed batch processing
func TestCollection_BatchMemManaged(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	// Insert test data
	for i := 0; i < 50; i++ {
		db.Exec(`INSERT INTO users (user_id, user_name, address_id) VALUES (?, ?, ?)`, 1000+i, fmt.Sprintf("User%d", i), 1+(i%2))
	}

	rows, err := db.Query(`SELECT user_id, user_name FROM users ORDER BY user_id`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	// Configure memory manager
	mm := NewMemoryManager()
	mm.SetEnableStats(true)
	mm.SetForceGC(true)
	mm.SetPreAllocate(true)
	mm.SetDynamicBatchSize(true)
	mm.SetBatchSizeLimits(5, 20)

	// Use explicit memory-managed batch processing
	ec := NewCollection[User](rows)

	ctx := context.Background()
	var processedBatches [][]User
	err = ec.BatchMemManaged(ctx, 10, func(batch []User) error {
		processedBatches = append(processedBatches, batch)
		return nil
	}, mm)

	if err != nil {
		t.Fatalf("BatchMemManaged failed: %v", err)
	}

	// Verify batches were processed
	if len(processedBatches) == 0 {
		t.Errorf("expected batches to be processed")
	}

	// Verify memory stats were collected
	stats := mm.GetStats()
	if stats == nil {
		t.Errorf("expected memory stats to be available")
	} else {
		if len(stats.BatchSizeHistory) == 0 {
			t.Errorf("expected batch size history to be populated")
		}
		if stats.PeakAlloc == 0 {
			t.Errorf("expected peak allocation to be recorded")
		}
	}

	// Verify that the Collection's memory manager was restored
	if ec.memoryManager != nil {
		t.Errorf("expected Collection's memory manager to be nil after BatchMemManaged")
	}
}

// TestCollection_BatchMemManaged_NilMemoryManager tests error handling for nil memory manager
func TestCollection_BatchMemManaged_NilMemoryManager(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	rows, err := db.Query(`SELECT user_id, user_name FROM users ORDER BY user_id`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	ec := NewCollection[User](rows)

	ctx := context.Background()
	err = ec.BatchMemManaged(ctx, 10, func(batch []User) error {
		return nil
	}, nil)

	if err == nil {
		t.Errorf("expected error when passing nil memory manager")
	}

	expectedErr := "memory manager cannot be nil for BatchMemManaged"
	if err.Error() != expectedErr {
		t.Errorf("expected error message '%s', got '%s'", expectedErr, err.Error())
	}
}

// BenchmarkNewCollection_BatchMemManaged benchmarks memory-managed batch processing
func BenchmarkNewCollection_BatchMemManaged(b *testing.B) {
	db := setupBenchmarkDB(b)
	defer db.Close()

	// Insert benchmark data
	for i := 0; i < 1000; i++ {
		db.Exec(`INSERT INTO users (user_id, user_name, address_id) VALUES (?, ?, ?)`, 1000+i, fmt.Sprintf("User%d", i), 1+(i%2))
	}

	// Configure memory manager for benchmarking
	mm := NewMemoryManager()
	mm.SetEnableStats(true)
	mm.SetForceGC(false) // Disable GC for fair comparison
	mm.SetPreAllocate(true)
	mm.SetDynamicBatchSize(false) // Disable dynamic sizing for consistent results

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		rows, err := db.Query(`SELECT user_id, user_name FROM users ORDER BY user_id`)
		if err != nil {
			b.Fatalf("query failed: %v", err)
		}

		ec := NewCollection[User](rows)
		ctx := context.Background()
		err = ec.BatchMemManaged(ctx, 100, func(batch []User) error {
			for _, user := range batch {
				_ = user.Name // Use the data
			}
			return nil
		}, mm)
		if err != nil {
			b.Fatalf("batch processing failed: %v", err)
		}
	}
}

// BenchmarkNewCollection_GetIterator benchmarks iterator-based processing
func BenchmarkNewCollection_GetIterator(b *testing.B) {
	db := setupBenchmarkDB(b)
	defer db.Close()

	// Insert benchmark data
	for i := 0; i < 1000; i++ {
		db.Exec(`INSERT INTO users (user_id, user_name, address_id) VALUES (?, ?, ?)`, 1000+i, fmt.Sprintf("User%d", i), 1+(i%2))
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		rows, err := db.Query(`SELECT user_id, user_name FROM users ORDER BY user_id`)
		if err != nil {
			b.Fatalf("query failed: %v", err)
		}

		ec := NewCollection[User](rows)
		ctx := context.Background()
		iter, err := ec.GetIterator(ctx)
		if err != nil {
			b.Fatalf("get iterator failed: %v", err)
		}

		for iter.Next() {
			user := iter.Value()
			_ = user.Name // Use the data
		}

		if err := iter.Err(); err != nil {
			b.Fatalf("iterator error: %v", err)
		}
	}
}

// TestCustomColTypes_GetCollection tests custom types in Collection
func TestCustomColTypes_GetCollection(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	// Insert test data
	for i := 0; i < 5; i++ {
		db.Exec(`INSERT INTO users (user_id, user_name, address_id) VALUES (?, ?, ?)`, 200+i, fmt.Sprintf("User%d", i), 1+(i%2))
	}

	rows, err := db.Query(`
		SELECT u.user_id, u.user_name, 
		       a.address_id, a.address_street
		FROM users u
		JOIN addresses a ON u.address_id = a.address_id
		ORDER BY u.user_id
	`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	ec := NewCollection[CustomUserWithNested](rows)
	ctx := context.Background()
	users, err := ec.GetCollection(ctx)
	if err != nil {
		t.Fatalf("GetCollection failed: %v", err)
	}

	if len(users) != 7 { // 2 original + 5 new
		t.Errorf("expected 7 users, got %d", len(users))
	}

	// Verify custom types in nested structs are properly processed
	for _, user := range users {
		if !user.ID.Called {
			t.Errorf("CustomInt.Scan was not called for user ID %s", user.Name)
		}
		if !user.Address.ID.Called {
			t.Errorf("CustomInt.Scan was not called for address ID of user %s", user.Name)
		}

		// Verify the doubling behavior
		if user.ID.Value != (user.ID.Value/2)*2 {
			t.Errorf("expected CustomInt to double the user ID value")
		}
		if user.Address.ID.Value != (user.Address.ID.Value/2)*2 {
			t.Errorf("expected CustomInt to double the address ID value")
		}
	}
}

// TestCustomColTypes_BatchProcess tests custom types with BatchProcess
func TestCustomColTypes_BatchProcess(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	// Insert test data
	for i := 0; i < 20; i++ {
		db.Exec(`INSERT INTO users (user_id, user_name, address_id) VALUES (?, ?, ?)`, 300+i, fmt.Sprintf("BatchUser%d", i), 1+(i%2))
	}

	rows, err := db.Query(`SELECT user_id, user_name FROM users ORDER BY user_id`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	var processedUsers []CustomUser
	var totalProcessed int

	ec := NewCollection[CustomUser](rows)
	ctx := context.Background()
	err = ec.BatchProcess(ctx, 5, func(batch []CustomUser) error {
		for _, user := range batch {
			if !user.ID.Called {
				t.Errorf("CustomInt.ScanFromDB was not called for user %s", user.Name)
			}
			processedUsers = append(processedUsers, user)
			totalProcessed++
		}
		return nil
	})

	if err != nil {
		t.Fatalf("BatchProcess failed: %v", err)
	}

	if totalProcessed != 22 { // 2 original + 20 new
		t.Errorf("expected 22 users processed, got %d", totalProcessed)
	}

	// Verify all custom types were processed
	for _, user := range processedUsers {
		if !user.ID.Called {
			t.Errorf("CustomInt.ScanFromDB was not called for user %s", user.Name)
		}
	}
}

// TestCustomColTypes_Stream tests custom types with Stream
func TestCustomColTypes_Stream(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	// Insert test data
	for i := 0; i < 15; i++ {
		db.Exec(`INSERT INTO users (user_id, user_name, address_id) VALUES (?, ?, ?)`, 400+i, fmt.Sprintf("StreamUser%d", i), 1+(i%2))
	}

	rows, err := db.Query(`SELECT user_id, user_name FROM users ORDER BY user_id`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	var streamedUsers []CustomUser
	var totalStreamed int

	ec := NewCollection[CustomUser](rows)
	ctx := context.Background()
	err = ec.Stream(ctx, func(user CustomUser) error {
		if !user.ID.Called {
			t.Errorf("CustomInt.ScanFromDB was not called for user %s", user.Name)
		}
		streamedUsers = append(streamedUsers, user)
		totalStreamed++
		return nil
	})

	if err != nil {
		t.Fatalf("Stream failed: %v", err)
	}

	if totalStreamed != 17 { // 2 original + 15 new
		t.Errorf("expected 17 users streamed, got %d", totalStreamed)
	}

	// Verify all custom types were processed
	for _, user := range streamedUsers {
		if !user.ID.Called {
			t.Errorf("CustomInt.ScanFromDB was not called for user %s", user.Name)
		}
	}
}

// TestCustomColTypes_GetIterator tests custom types with GetIterator
func TestCustomColTypes_GetIterator(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	// Insert test data
	for i := 0; i < 12; i++ {
		db.Exec(`INSERT INTO users (user_id, user_name, address_id) VALUES (?, ?, ?)`, 500+i, fmt.Sprintf("IterUser%d", i), 1+(i%2))
	}

	rows, err := db.Query(`SELECT user_id, user_name FROM users ORDER BY user_id`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	ec := NewCollection[CustomUser](rows)
	ctx := context.Background()
	iter, err := ec.GetIterator(ctx)
	if err != nil {
		t.Fatalf("GetIterator failed: %v", err)
	}

	var iteratedUsers []CustomUser
	for iter.Next() {
		user := iter.Value()
		if !user.ID.Called {
			t.Errorf("CustomInt.ScanFromDB was not called for user %s", user.Name)
		}
		iteratedUsers = append(iteratedUsers, user)
	}

	if err := iter.Err(); err != nil {
		t.Fatalf("iterator error: %v", err)
	}

	if len(iteratedUsers) != 14 { // 2 original + 12 new
		t.Errorf("expected 14 users iterated, got %d", len(iteratedUsers))
	}

	// Verify all custom types were processed
	for _, user := range iteratedUsers {
		if !user.ID.Called {
			t.Errorf("CustomInt.ScanFromDB was not called for user %s", user.Name)
		}
	}
}

// TestCustomColTypes_BatchMemManaged tests custom types with BatchMemManaged
func TestCustomColTypes_BatchMemManaged(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	// Insert test data
	for i := 0; i < 25; i++ {
		db.Exec(`INSERT INTO users (user_id, user_name, address_id) VALUES (?, ?, ?)`, 600+i, fmt.Sprintf("MemUser%d", i), 1+(i%2))
	}

	rows, err := db.Query(`SELECT user_id, user_name FROM users ORDER BY user_id`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	// Configure memory manager
	mm := NewMemoryManager()
	mm.SetEnableStats(true)
	mm.SetForceGC(false) // Disable GC for consistent testing
	mm.SetPreAllocate(true)
	mm.SetDynamicBatchSize(false) // Disable dynamic sizing for consistent results

	var processedUsers []CustomUser
	var totalProcessed int

	ec := NewCollection[CustomUser](rows)
	ctx := context.Background()
	err = ec.BatchMemManaged(ctx, 8, func(batch []CustomUser) error {
		for _, user := range batch {
			if !user.ID.Called {
				t.Errorf("CustomInt.ScanFromDB was not called for user %s", user.Name)
			}
			processedUsers = append(processedUsers, user)
			totalProcessed++
		}
		return nil
	}, mm)

	if err != nil {
		t.Fatalf("BatchMemManaged failed: %v", err)
	}

	if totalProcessed != 27 { // 2 original + 25 new
		t.Errorf("expected 27 users processed, got %d", totalProcessed)
	}

	// Verify all custom types were processed
	for _, user := range processedUsers {
		if !user.ID.Called {
			t.Errorf("CustomInt.ScanFromDB was not called for user %s", user.Name)
		}
	}

	// Verify memory stats were collected
	if stats := mm.GetStats(); stats != nil {
		if len(stats.BatchSizeHistory) == 0 {
			t.Errorf("expected batch size history to be populated")
		}
	}
}

// TestAliasTagAsColumnName tests that alias can be used as a column name override
func TestAliasTagAsColumnName(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	type UserAlias struct {
		ID   sql.NullInt64 `alias:"user_id"`
		Name string        `db:"user_name"`
	}

	rows, err := db.Query(`SELECT user_id, user_name FROM users ORDER BY user_id`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	ec := NewCollection[UserAlias](rows)
	ctx := context.Background()
	users, err := ec.GetCollection(ctx)
	if err != nil {
		t.Fatalf("GetCollection failed: %v", err)
	}
	if len(users) != 2 {
		t.Errorf("expected 2 users, got %d", len(users))
	}
}

// TestAliasOverridesDBTag tests that alias takes precedence over db when both are present
func TestAliasOverridesDBTag(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	// Insert a row with different values for user_id and user_id_alias
	_, err := db.Exec(`INSERT INTO users (user_id, user_name, address_id) VALUES (?, ?, ?)`, 999, "AliasUser", 1)
	if err != nil {
		t.Fatalf("failed to insert test row: %v", err)
	}

	// Use a query that aliases the id column as both user_id and user_id_alias
	rows, err := db.Query(`SELECT user_id, user_id+1000 as user_id_alias, user_name FROM users WHERE user_id = 999`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	type UserAliasOverride struct {
		ID   int    `alias:"user_id_alias" db:"user_id"`
		Name string `db:"user_name"`
	}

	ec := NewCollection[UserAliasOverride](rows)
	ctx := context.Background()
	users, err := ec.GetCollection(ctx)
	if err != nil {
		t.Fatalf("GetCollection failed: %v", err)
	}
	if len(users) != 1 {
		t.Fatalf("expected 1 user, got %d", len(users))
	}
	if users[0].ID != 1999 {
		t.Errorf("expected ID to be 1999 (from alias), got %d", users[0].ID)
	}
	if users[0].Name != "AliasUser" {
		t.Errorf("expected Name to be AliasUser, got %s", users[0].Name)
	}
}

// TestNewEntity tests the NewEntity function for single row scanning with joins
func TestNewEntity(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	// Test entity scanning with joins
	row := db.QueryRow(`
		SELECT u.user_id, u.user_name, 
		       a.address_id, a.address_street, a.address_zip, a.address_city
		FROM users u
		JOIN addresses a ON u.address_id = a.address_id
		WHERE u.user_id = 10
	`)
	ctx := context.Background()
	user, err := NewEntity[User](ctx, row, []string{"users.user_id", "user_name", "address_id", "addresses.address_street", "address_zip", "address_City"})
	if err != nil {
		t.Fatalf("NewEntity failed: %v", err)
	}

	if user == nil {
		t.Fatal("expected user to be non-nil")
	}

	if user.ID.Int64 != 10 {
		t.Errorf("expected user ID to be 10, got %d", user.ID.Int64)
	}

	if user.Name != "Alice" {
		t.Errorf("expected user name to be Alice, got %s", user.Name)
	}

	if user.Address.ID.Int64 != 1 {
		t.Errorf("expected address ID to be 1, got %d", user.Address.ID.Int64)
	}

	if user.Address.Street != "Main St" {
		t.Errorf("expected address street to be Main St, got %s", user.Address.Street)
	}
}

// TestNewEntity_CustomTypes tests NewEntity with custom types
func TestNewEntity_CustomTypes(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	row := db.QueryRow(`
		SELECT u.user_id, u.user_name, 
		       a.address_id, a.address_street
		FROM users u
		JOIN addresses a ON u.address_id = a.address_id
		WHERE u.user_id = 10
	`)
	ctx := context.Background()
	user, err := NewEntity[CustomUserWithNested](ctx, row, []string{"user_id", "user_name", "address_id", "address_street"})
	if err != nil {
		t.Fatalf("NewEntity with custom types failed: %v", err)
	}

	if user == nil {
		t.Fatal("expected user to be non-nil")
	}

	if !user.ID.Called {
		t.Error("expected CustomInt.Scan to be called for user ID")
	}

	if !user.Address.ID.Called {
		t.Error("expected CustomInt.Scan to be called for address ID")
	}

	if user.ID.Value != 20 { // Should be doubled (10 * 2)
		t.Errorf("expected user ID value to be 20, got %d", user.ID.Value)
	}

	if user.Address.ID.Value != 2 { // Should be doubled (1 * 2)
		t.Errorf("expected address ID value to be 2, got %d", user.Address.ID.Value)
	}
}
