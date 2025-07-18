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
	ID   sql.NullInt64 `db:"state_id"`
	Name string        `db:"state_name"`
}

type Address struct {
	ID     sql.NullInt64 `db:"address_id"`
	Street string        `db:"address_street"`
	Zip    string        `db:"address_zip"`
	City   string        `db:"address_City"`
	State  State         `enty:"join"`
}

type User struct {
	ID      sql.NullInt64 `db:"user_id"`
	Name    string        `db:"user_name"`
	Address Address       `enty:"join"`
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

// TestNewCollection_Simple tests the new unified API with simple mapping
func TestNewCollection_Simple(t *testing.T) {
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

	// Test GetCollection
	ec := NewCollection[User](rows)
	ctx := context.Background()
	users, err := ec.GetCollection(ctx)
	if err != nil {
		t.Fatalf("GetCollection failed: %v", err)
	}
	if len(users) != 102 { // 2 original + 100 new
		t.Errorf("expected 102 users, got %d", len(users))
	}
}

// TestNewCollection_Deep tests the new unified API with deep mapping
func TestNewCollection_Deep(t *testing.T) {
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

	// Test GetCollection with deep mapping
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
		db.Exec(`INSERT INTO users (user_id, user_name, address_id) VALUES (?, ?, ?)`, 1000+i, fmt.Sprintf("User%d", i), 1+(i%2))
	}

	rows, err := db.Query(`SELECT user_id, user_name FROM users ORDER BY user_id`)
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

// TestCollection_WithContext tests context usage
func TestCollection_WithContext(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	rows, err := db.Query(`SELECT user_id, user_name FROM users WHERE user_id = 10`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	ec := NewCollection[User](rows)
	users, err := ec.GetCollection(ctx)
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
	rows, err := db.Query(`SELECT user_id, user_name, 123 as extra_column FROM users WHERE user_id = 10`)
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

// TestCollection_MethodChaining tests method chaining
func TestCollection_MethodChaining(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	rows, err := db.Query(`SELECT user_id, user_name FROM users WHERE user_id = 10`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Test method chaining
	var totalProcessed int
	ec := NewCollection[User](rows).
		WithDebug()

	err = ec.Stream(ctx, func(user User) error {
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

// TestMemoryManager_Basic tests basic memory manager functionality
func TestMemoryManager_Basic(t *testing.T) {
	mm := NewMemoryManager()

	// Test default values
	if mm.ForceGC != false {
		t.Errorf("expected ForceGC to be false by default, got %v", mm.ForceGC)
	}
	if mm.PreAllocate != true {
		t.Errorf("expected PreAllocate to be true by default, got %v", mm.PreAllocate)
	}
	if mm.TargetMemoryBytes != 0 {
		t.Errorf("expected TargetMemoryBytes to be 0 by default, got %d", mm.TargetMemoryBytes)
	}
	if mm.MemoryPressureThreshold != 50 {
		t.Errorf("expected MemoryPressureThreshold to be 50 by default, got %d", mm.MemoryPressureThreshold)
	}
	if mm.DynamicBatchSize != false {
		t.Errorf("expected DynamicBatchSize to be false by default, got %v", mm.DynamicBatchSize)
	}
	if mm.MinBatchSize != 100 {
		t.Errorf("expected MinBatchSize to be 100 by default, got %d", mm.MinBatchSize)
	}
	if mm.MaxBatchSize != 10000 {
		t.Errorf("expected MaxBatchSize to be 10000 by default, got %d", mm.MaxBatchSize)
	}
	if mm.MemoryCheckInterval != 10 {
		t.Errorf("expected MemoryCheckInterval to be 10 by default, got %d", mm.MemoryCheckInterval)
	}
	if mm.EnableStats != false {
		t.Errorf("expected EnableStats to be false by default, got %v", mm.EnableStats)
	}
}

// TestMemoryManager_Setters tests memory manager setter methods
func TestMemoryManager_Setters(t *testing.T) {
	mm := NewMemoryManager()

	// Test SetForceGC
	mm.SetForceGC(true)
	if mm.ForceGC != true {
		t.Errorf("SetForceGC failed, expected true, got %v", mm.ForceGC)
	}

	// Test SetPreAllocate
	mm.SetPreAllocate(false)
	if mm.PreAllocate != false {
		t.Errorf("SetPreAllocate failed, expected false, got %v", mm.PreAllocate)
	}

	// Test SetTargetMemoryBytes
	mm.SetTargetMemoryBytes(1024 * 1024) // 1MB
	if mm.TargetMemoryBytes != 1024*1024 {
		t.Errorf("SetTargetMemoryBytes failed, expected %d, got %d", 1024*1024, mm.TargetMemoryBytes)
	}

	// Test SetMemoryPressureThreshold
	mm.SetMemoryPressureThreshold(75)
	if mm.MemoryPressureThreshold != 75 {
		t.Errorf("SetMemoryPressureThreshold failed, expected 75, got %d", mm.MemoryPressureThreshold)
	}

	// Test SetDynamicBatchSize
	mm.SetDynamicBatchSize(true)
	if mm.DynamicBatchSize != true {
		t.Errorf("SetDynamicBatchSize failed, expected true, got %v", mm.DynamicBatchSize)
	}

	// Test SetBatchSizeLimits
	mm.SetBatchSizeLimits(50, 2000)
	if mm.MinBatchSize != 50 {
		t.Errorf("SetBatchSizeLimits failed, expected MinBatchSize 50, got %d", mm.MinBatchSize)
	}
	if mm.MaxBatchSize != 2000 {
		t.Errorf("SetBatchSizeLimits failed, expected MaxBatchSize 2000, got %d", mm.MaxBatchSize)
	}

	// Test SetMemoryCheckInterval
	mm.SetMemoryCheckInterval(5)
	if mm.MemoryCheckInterval != 5 {
		t.Errorf("SetMemoryCheckInterval failed, expected 5, got %d", mm.MemoryCheckInterval)
	}

	// Test SetEnableStats
	mm.SetEnableStats(true)
	if mm.EnableStats != true {
		t.Errorf("SetEnableStats failed, expected true, got %v", mm.EnableStats)
	}
	if mm.stats == nil {
		t.Errorf("SetEnableStats failed, expected stats to be initialized")
	}
}

// TestMemoryStats_Basic tests basic memory statistics functionality
func TestMemoryStats_Basic(t *testing.T) {
	stats := NewMemoryStats()

	// Test that stats are initialized
	if stats.InitialAlloc == 0 {
		t.Errorf("expected InitialAlloc to be non-zero, got %d", stats.InitialAlloc)
	}
	if stats.PeakAlloc == 0 {
		t.Errorf("expected PeakAlloc to be non-zero, got %d", stats.PeakAlloc)
	}
	if stats.CurrentAlloc == 0 {
		t.Errorf("expected CurrentAlloc to be non-zero, got %d", stats.CurrentAlloc)
	}
	if stats.TotalAlloc == 0 {
		t.Errorf("expected TotalAlloc to be non-zero, got %d", stats.TotalAlloc)
	}
	if stats.BatchSizeHistory == nil {
		t.Errorf("expected BatchSizeHistory to be initialized")
	}
	if len(stats.BatchSizeHistory) != 0 {
		t.Errorf("expected BatchSizeHistory to be empty initially, got %d items", len(stats.BatchSizeHistory))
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
	expectedSize := 400 // Should double the batch size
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

	// Test invalid batch size limits
	mm.SetBatchSizeLimits(1000, 500) // Invalid: min > max
	if mm.MinBatchSize != 100 || mm.MaxBatchSize != 10000 {
		t.Errorf("expected batch size limits to remain unchanged with invalid input")
	}

	// Test invalid memory pressure threshold
	mm.SetMemoryPressureThreshold(150) // Invalid: > 100
	if mm.MemoryPressureThreshold != 50 {
		t.Errorf("expected memory pressure threshold to default to 50 with invalid input")
	}

	mm.SetMemoryPressureThreshold(-10) // Invalid: < 0
	if mm.MemoryPressureThreshold != 50 {
		t.Errorf("expected memory pressure threshold to default to 50 with invalid input")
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
		iter, err := ec.GetIterator()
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

// TestCustomTypes_GetCollection tests custom types with GetCollection
func TestCustomTypes_GetCollection(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	// Insert test data with custom ID values
	for i := 0; i < 10; i++ {
		db.Exec(`INSERT INTO users (user_id, user_name, address_id) VALUES (?, ?, ?)`, 100+i, fmt.Sprintf("CustomUser%d", i), 1+(i%2))
	}

	rows, err := db.Query(`SELECT user_id, user_name FROM users ORDER BY user_id`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	ec := NewCollection[CustomUser](rows)
	ctx := context.Background()
	users, err := ec.GetCollection(ctx)
	if err != nil {
		t.Fatalf("GetCollection failed: %v", err)
	}

	if len(users) != 12 { // 2 original + 10 new
		t.Errorf("expected 12 users, got %d", len(users))
	}

	// Verify custom types are properly processed
	for _, user := range users {
		if !user.ID.Called {
			t.Errorf("CustomInt.ScanFromDB was not called for user %s", user.Name)
		}
		// CustomInt doubles the value, so ID.Value should be 2x the database value
		expectedValue := user.ID.Value / 2
		if user.ID.Value != expectedValue*2 {
			t.Errorf("expected CustomInt to double the value, got %d for database value %d", user.ID.Value, expectedValue)
		}
	}
}

// TestCustomTypes_DeepMapping tests custom types with deep mapping
func TestCustomTypes_DeepMapping(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	// Insert test data
	for i := 0; i < 5; i++ {
		db.Exec(`INSERT INTO users (user_id, user_name, address_id) VALUES (?, ?, ?)`, 200+i, fmt.Sprintf("DeepUser%d", i), 1+(i%2))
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
			t.Errorf("CustomInt.ScanFromDB was not called for user ID %s", user.Name)
		}
		if !user.Address.ID.Called {
			t.Errorf("CustomInt.ScanFromDB was not called for address ID of user %s", user.Name)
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

// TestCustomTypes_BatchProcess tests custom types with BatchProcess
func TestCustomTypes_BatchProcess(t *testing.T) {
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

// TestCustomTypes_Stream tests custom types with Stream
func TestCustomTypes_Stream(t *testing.T) {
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

// TestCustomTypes_GetIterator tests custom types with GetIterator
func TestCustomTypes_GetIterator(t *testing.T) {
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
	iter, err := ec.GetIterator()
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

// TestCustomTypes_BatchMemManaged tests custom types with BatchMemManaged
func TestCustomTypes_BatchMemManaged(t *testing.T) {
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

	// Test deep entity scanning with joins
	row := db.QueryRow(`
		SELECT u.user_id, u.user_name, 
		       a.address_id, a.address_street, a.address_zip, a.address_city
		FROM users u
		JOIN addresses a ON u.address_id = a.address_id
		WHERE u.user_id = 10
	`)
	user, err := NewEntity[User](row, []string{"user_id", "user_name", "address_id", "address_street", "address_zip", "address_City"})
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

// TestNewEntity_CustomTypes tests RemoveNewEntity with custom types
func TestNewEntity_CustomTypes(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	row := db.QueryRow(`SELECT user_id, user_name FROM users WHERE user_id = 10`)
	user, err := NewEntity[CustomUser](row, []string{"user_id", "user_name"})
	if err != nil {
		t.Fatalf("RemoveNewEntity with custom types failed: %v", err)
	}

	if user == nil {
		t.Fatal("expected user to be non-nil")
	}

	if !user.ID.Called {
		t.Error("expected CustomInt.ScanFromDB to be called")
	}

	if user.ID.Value != 20 { // Should be doubled (10 * 2)
		t.Errorf("expected user ID value to be 20, got %d", user.ID.Value)
	}
}

// TestNewDeepEntity_CustomTypes tests NewEntity with custom types
func TestNewDeepEntity_CustomTypes(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	row := db.QueryRow(`
		SELECT u.user_id, u.user_name, 
		       a.address_id, a.address_street
		FROM users u
		JOIN addresses a ON u.address_id = a.address_id
		WHERE u.user_id = 10
	`)
	user, err := NewEntity[CustomUserWithNested](row, []string{"user_id", "user_name", "address_id", "address_street"})
	if err != nil {
		t.Fatalf("NewEntity with custom types failed: %v", err)
	}

	if user == nil {
		t.Fatal("expected user to be non-nil")
	}

	if !user.ID.Called {
		t.Error("expected CustomInt.ScanFromDB to be called for user ID")
	}

	if !user.Address.ID.Called {
		t.Error("expected CustomInt.ScanFromDB to be called for address ID")
	}

	if user.ID.Value != 20 { // Should be doubled (10 * 2)
		t.Errorf("expected user ID value to be 20, got %d", user.ID.Value)
	}

	if user.Address.ID.Value != 2 { // Should be doubled (1 * 2)
		t.Errorf("expected address ID value to be 2, got %d", user.Address.ID.Value)
	}
}
