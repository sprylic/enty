package enty

import (
	"context"
	"database/sql"
	"fmt"
	"testing"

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

func TestFill_Simple(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	rows, err := db.Query(`SELECT id as user_id, name as user_name FROM users WHERE id = 10`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	users, err := Fill[User](rows)
	if err != nil {
		t.Fatalf("Fill failed: %v", err)
	}
	if len(users) != 1 {
		t.Errorf("expected 1 user, got %d", len(users))
	}
	user := users[0]
	if user.ID.Int64 != 10 || user.Name != "Alice" {
		t.Errorf("unexpected user: %+v", user)
	}
}

func TestFill_Slice(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	rows, err := db.Query(`SELECT id as user_id, name as user_name FROM users ORDER BY id`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	users, err := Fill[User](rows)
	if err != nil {
		t.Fatalf("Fill failed: %v", err)
	}
	if len(users) != 2 {
		t.Errorf("expected 2 users, got %d", len(users))
	}
	if users[0].ID.Int64 != 10 || users[1].ID.Int64 != 20 {
		t.Errorf("unexpected users: %+v", users)
	}
}

func TestFillDeep_Join(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	rows, err := db.Query(`
		SELECT u.id as user_id, u.name as user_name, a.id as address_id, a.street as address_street, a.zip as address_zip, a.city as address_City
		FROM users u
		JOIN addresses a ON u.address_id = a.id
		WHERE u.id = 10
	`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	users, err := FillDeep[User](rows)
	if err != nil {
		t.Fatalf("FillDeep failed: %v", err)
	}
	if len(users) != 1 {
		t.Errorf("expected 1 user, got %d", len(users))
	}
	user := users[0]
	if user.ID.Int64 != 10 || user.Name != "Alice" ||
		user.Address.ID.Int64 != 1 || user.Address.Street != "Main St" ||
		user.Address.Zip != "12345" || user.Address.City != "Springfield" {
		t.Errorf("unexpected user: %+v", user)
	}
}

func TestFillDeep_JoinSlice(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	rows, err := db.Query(`
		SELECT u.id as user_id, u.name as user_name, a.id as address_id, a.street as address_street, a.zip as address_zip, a.city as address_City
		FROM users u
		JOIN addresses a ON u.address_id = a.id
		ORDER BY u.id
	`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	users, err := FillDeep[User](rows)
	if err != nil {
		t.Fatalf("FillDeep failed: %v", err)
	}
	if len(users) != 2 {
		t.Errorf("expected 2 users, got %d", len(users))
	}
	if users[0].ID.Int64 != 10 || users[0].Address.Street != "Main St" ||
		users[0].Address.Zip != "12345" || users[0].Address.City != "Springfield" {
		t.Errorf("unexpected user[0]: %+v", users[0])
	}
	if users[1].ID.Int64 != 20 || users[1].Address.Street != "Second St" ||
		users[1].Address.Zip != "67890" || users[1].Address.City != "Shelbyville" {
		t.Errorf("unexpected user[1]: %+v", users[1])
	}
}

func TestFillDeep_MultiJoin(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	rows, err := db.Query(`
		SELECT u.id as user_id, u.name as user_name,
		       a.id as address_id, a.street as address_street, a.zip as address_zip, a.city as address_City,
		       s.id as state_id, s.name as state_name
		FROM users u
		JOIN addresses a ON u.address_id = a.id
		JOIN states s ON a.state_id = s.id
		ORDER BY u.id
	`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	users, err := FillDeep[User](rows)
	if err != nil {
		t.Fatalf("FillDeep failed: %v", err)
	}
	if len(users) != 2 {
		t.Errorf("expected 2 users, got %d", len(users))
	}
	if users[0].ID.Int64 != 10 || users[0].Address.Street != "Main St" ||
		users[0].Address.Zip != "12345" || users[0].Address.City != "Springfield" ||
		users[0].Address.State.ID.Int64 != 100 || users[0].Address.State.Name != "CA" {
		t.Errorf("unexpected user[0]: %+v", users[0])
	}
	if users[1].ID.Int64 != 20 || users[1].Address.Street != "Second St" ||
		users[1].Address.Zip != "67890" || users[1].Address.City != "Shelbyville" ||
		users[1].Address.State.ID.Int64 != 200 || users[1].Address.State.Name != "NY" {
		t.Errorf("unexpected user[1]: %+v", users[1])
	}
}

func TestRowIter_Simple(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	rows, err := db.Query(`SELECT id as user_id, name as user_name FROM users ORDER BY id`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	iter, err := NewRowIter[User](rows)
	if err != nil {
		t.Fatalf("NewRowIter failed: %v", err)
	}
	var users []User
	for iter.Next() {
		users = append(users, iter.Value())
	}
	if err := iter.Err(); err != nil {
		t.Fatalf("iterator error: %v", err)
	}
	if len(users) != 2 {
		t.Errorf("expected 2 users, got %d", len(users))
	}
	if users[0].ID.Int64 != 10 || users[0].Name != "Alice" {
		t.Errorf("unexpected user[0]: %+v", users[0])
	}
	if users[1].ID.Int64 != 20 || users[1].Name != "Bob" {
		t.Errorf("unexpected user[1]: %+v", users[1])
	}
}

func TestRowIter_Deep(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	rows, err := db.Query(`
		SELECT u.id as user_id, u.name as user_name, a.id as address_id, a.street as address_street, a.zip as address_zip, a.city as address_City
		FROM users u
		JOIN addresses a ON u.address_id = a.id
		ORDER BY u.id
	`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	iter, err := NewDeepRowIter[User](rows)
	if err != nil {
		t.Fatalf("NewDeepRowIter failed: %v", err)
	}
	var users []User
	for iter.Next() {
		users = append(users, iter.Value())
	}
	if err := iter.Err(); err != nil {
		t.Fatalf("iterator error: %v", err)
	}
	if len(users) != 2 {
		t.Errorf("expected 2 users, got %d", len(users))
	}
	if users[0].ID.Int64 != 10 || users[0].Address.Street != "Main St" ||
		users[0].Address.Zip != "12345" || users[0].Address.City != "Springfield" {
		t.Errorf("unexpected user[0]: %+v", users[0])
	}
	if users[1].ID.Int64 != 20 || users[1].Address.Street != "Second St" ||
		users[1].Address.Zip != "67890" || users[1].Address.City != "Shelbyville" {
		t.Errorf("unexpected user[1]: %+v", users[1])
	}
}

func TestRowIter_MultiJoin(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	rows, err := db.Query(`
		SELECT u.id as user_id, u.name as user_name,
		       a.id as address_id, a.street as address_street, a.zip as address_zip, a.city as address_City,
		       s.id as state_id, s.name as state_name
		FROM users u
		JOIN addresses a ON u.address_id = a.id
		JOIN states s ON a.state_id = s.id
		ORDER BY u.id
	`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	iter, err := NewDeepRowIter[User](rows)
	if err != nil {
		t.Fatalf("NewDeepRowIter failed: %v", err)
	}
	var users []User
	for iter.Next() {
		users = append(users, iter.Value())
	}
	if err := iter.Err(); err != nil {
		t.Fatalf("iterator error: %v", err)
	}
	if len(users) != 2 {
		t.Errorf("expected 2 users, got %d", len(users))
	}
	if users[0].ID.Int64 != 10 || users[0].Address.Street != "Main St" ||
		users[0].Address.Zip != "12345" || users[0].Address.City != "Springfield" ||
		users[0].Address.State.ID.Int64 != 100 || users[0].Address.State.Name != "CA" {
		t.Errorf("unexpected user[0]: %+v", users[0])
	}
	if users[1].ID.Int64 != 20 || users[1].Address.Street != "Second St" ||
		users[1].Address.Zip != "67890" || users[1].Address.City != "Shelbyville" ||
		users[1].Address.State.ID.Int64 != 200 || users[1].Address.State.Name != "NY" {
		t.Errorf("unexpected user[1]: %+v", users[1])
	}
}

func TestFillCtx_DebugInfo(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()
	ctx := WithDebug(context.Background())
	// Add a column that does not map to any struct field
	rows, err := db.Query(`SELECT id as user_id, name as user_name, 123 as extra_column FROM users WHERE id = 10`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	_, err = FillCtx[User](ctx, rows)
	if err != nil {
		t.Fatalf("FillCtx failed: %v", err)
	}
	debug := DebugFromContext(ctx)
	if debug == nil {
		t.Fatal("expected debug info, got nil")
	}
	if len(debug.UnmappedColumns) == 0 || debug.UnmappedColumns[0] != "extra_column" {
		t.Errorf("expected unmapped column 'extra_column', got %v", debug.UnmappedColumns)
	}
	if len(debug.UnusedStructTags) != 0 {
		t.Errorf("expected no unused struct tags, got %v", debug.UnusedStructTags)
	}
}

func TestFillDeepCtx_DebugInfo_UnusedTag(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()
	ctx := WithDebug(context.Background())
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
	_, err = FillDeepCtx[User](ctx, rows)
	if err != nil {
		t.Fatalf("FillDeepCtx failed: %v", err)
	}
	debug := DebugFromContext(ctx)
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

func TestFill_CustomScanFromDB(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()
	rows, err := db.Query(`SELECT id as user_id, name as user_name FROM users WHERE id = 10`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	users, err := Fill[CustomUser](rows)
	if err != nil {
		t.Fatalf("Fill failed: %v", err)
	}
	if len(users) != 1 {
		t.Fatalf("expected 1 user, got %d", len(users))
	}
	if !users[0].ID.Called {
		t.Errorf("ScanFromDB was not called")
	}
	if users[0].ID.Value != 20 { // original id=10, doubled
		t.Errorf("expected Value=20, got %d", users[0].ID.Value)
	}
}

func TestFillCtx_CustomScanFromDB(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()
	ctx := WithDebug(context.Background())
	rows, err := db.Query(`SELECT id as user_id, name as user_name FROM users WHERE id = 10`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	users, err := FillCtx[CustomUser](ctx, rows)
	if err != nil {
		t.Fatalf("FillCtx failed: %v", err)
	}
	if len(users) != 1 {
		t.Fatalf("expected 1 user, got %d", len(users))
	}
	if !users[0].ID.Called {
		t.Errorf("ScanFromDB was not called")
	}
	if users[0].ID.Value != 20 {
		t.Errorf("expected Value=20, got %d", users[0].ID.Value)
	}
}

func TestFillDeepCtx_NestedCustomScanFromDB(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()
	ctx := WithDebug(context.Background())
	rows, err := db.Query(`
		SELECT u.id as user_id, u.name as user_name, a.id as address_id, a.street as address_street
		FROM users u
		JOIN addresses a ON u.address_id = a.id
		WHERE u.id = 10
	`)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	users, err := FillDeepCtx[CustomUserWithNested](ctx, rows)
	if err != nil {
		t.Fatalf("FillDeepCtx failed: %v", err)
	}
	if len(users) != 1 {
		t.Fatalf("expected 1 user, got %d", len(users))
	}
	user := users[0]
	// Check top-level custom type
	if !user.ID.Called {
		t.Errorf("top-level ScanFromDB was not called")
	}
	if user.ID.Value != 20 { // original id=10, doubled
		t.Errorf("expected top-level Value=20, got %d", user.ID.Value)
	}
	// Check nested custom type
	if !user.Address.ID.Called {
		t.Errorf("nested ScanFromDB was not called")
	}
	if user.Address.ID.Value != 2 { // original address id=1, doubled
		t.Errorf("expected nested Value=2, got %d", user.Address.ID.Value)
	}
	if user.Address.Street != "Main St" {
		t.Errorf("expected Street='Main St', got '%s'", user.Address.Street)
	}
}

func BenchmarkFill_Simple(b *testing.B) {
	db := setupTestDB(&testing.T{})
	defer db.Close()
	// Insert more rows for a meaningful benchmark
	for i := 0; i < 1000; i++ {
		db.Exec(`INSERT INTO users (id, name, address_id) VALUES (?, ?, ?)`, 1000+i, fmt.Sprintf("User%d", i), 1+(i%2))
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := db.Query(`SELECT id as user_id, name as user_name FROM users`)
		if err != nil {
			b.Fatalf("query failed: %v", err)
		}
		_, err = Fill[User](rows)
		if err != nil {
			b.Fatalf("Fill failed: %v", err)
		}
	}
}

func BenchmarkFillDeep_Join(b *testing.B) {
	db := setupTestDB(&testing.T{})
	defer db.Close()
	// Insert more rows for a meaningful benchmark
	for i := 0; i < 1000; i++ {
		db.Exec(`INSERT INTO users (id, name, address_id) VALUES (?, ?, ?)`, 1000+i, fmt.Sprintf("User%d", i), 1+(i%2))
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := db.Query(`
			SELECT u.id as user_id, u.name as user_name, a.id as address_id, a.street as address_street, a.zip as address_zip, a.city as address_City, s.id as state_id, s.name as state_name
			FROM users u
			JOIN addresses a ON u.address_id = a.id
			JOIN states s ON a.state_id = s.id
		`)
		if err != nil {
			b.Fatalf("query failed: %v", err)
		}
		_, err = FillDeep[User](rows)
		if err != nil {
			b.Fatalf("FillDeep failed: %v", err)
		}
	}
}

// TestBatchProcessor_Simple tests batch processing with simple mapping
func TestBatchProcessor_Simple(t *testing.T) {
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

	batchProcessor := NewBatchProcessor[User](10, func(batch []User) error {
		processedBatches = append(processedBatches, append([]User{}, batch...))
		totalProcessed += len(batch)
		return nil
	})

	err = batchProcessor.Process(rows)
	if err != nil {
		t.Fatalf("batch processing failed: %v", err)
	}

	// Should have processed all users (102 total: 2 original + 100 new)
	if totalProcessed != 102 {
		t.Errorf("expected 102 users processed, got %d", totalProcessed)
	}

	// Should have multiple batches
	if len(processedBatches) < 10 {
		t.Errorf("expected at least 10 batches, got %d", len(processedBatches))
	}

	// Each batch should be at most 10 items (except possibly the last one)
	for i, batch := range processedBatches {
		if i < len(processedBatches)-1 && len(batch) != 10 {
			t.Errorf("batch %d should have 10 items, got %d", i, len(batch))
		}
	}
}

// TestBatchProcessor_Deep tests batch processing with deep mapping
func TestBatchProcessor_Deep(t *testing.T) {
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

	var processedBatches [][]User
	var totalProcessed int

	batchProcessor := NewDeepBatchProcessor[User](5, func(batch []User) error {
		processedBatches = append(processedBatches, append([]User{}, batch...))
		totalProcessed += len(batch)
		return nil
	})

	err = batchProcessor.Process(rows)
	if err != nil {
		t.Fatalf("deep batch processing failed: %v", err)
	}

	// Should have processed all users (52 total: 2 original + 50 new)
	if totalProcessed != 52 {
		t.Errorf("expected 52 users processed, got %d", totalProcessed)
	}

	// Verify nested structs are properly populated
	for _, batch := range processedBatches {
		for _, user := range batch {
			if user.Address.ID.Int64 == 0 {
				t.Errorf("user %d has no address ID", user.ID.Int64)
			}
			if user.Address.Street == "" {
				t.Errorf("user %d has no address street", user.ID.Int64)
			}
		}
	}
}

// TestStreamProcessor_Simple tests streaming processing with simple mapping
func TestStreamProcessor_Simple(t *testing.T) {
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

	streamProcessor := NewStreamProcessor[User](func(user User) error {
		processedUsers = append(processedUsers, user)
		totalProcessed++
		return nil
	})

	err = streamProcessor.Process(rows)
	if err != nil {
		t.Fatalf("stream processing failed: %v", err)
	}

	// Should have processed all users (52 total: 2 original + 50 new)
	if totalProcessed != 52 {
		t.Errorf("expected 52 users processed, got %d", totalProcessed)
	}

	if len(processedUsers) != 52 {
		t.Errorf("expected 52 users in slice, got %d", len(processedUsers))
	}
}

// TestChannelStreamer_Simple tests channel streaming with simple mapping
func TestChannelStreamer_Simple(t *testing.T) {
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

	streamer := NewChannelStreamer[User](5)
	resultChan, errorChan := streamer.Stream(rows)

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

// TestChannelStreamer_Deep tests channel streaming with deep mapping
func TestChannelStreamer_Deep(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	// Insert more test data
	for i := 0; i < 20; i++ {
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

	streamer := NewDeepChannelStreamer[User](3)
	resultChan, errorChan := streamer.Stream(rows)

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
			t.Fatalf("deep streaming failed: %v", err)
		}
	default:
	}

	// Should have processed all users (22 total: 2 original + 20 new)
	if totalProcessed != 22 {
		t.Errorf("expected 22 users processed, got %d", totalProcessed)
	}

	// Verify nested structs are properly populated
	for _, user := range processedUsers {
		if user.Address.ID.Int64 == 0 {
			t.Errorf("user %d has no address ID", user.ID.Int64)
		}
		if user.Address.Street == "" {
			t.Errorf("user %d has no address street", user.ID.Int64)
		}
	}
}

// TestBatchProcessorWithMemoryManagement tests batch processing with memory management
func TestBatchProcessorWithMemoryManagement(t *testing.T) {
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

	mm := NewMemoryManager()
	mm.ForceGC = true
	mm.PreAllocate = true

	batchProcessor := BatchProcessorWithMemoryManagement[User](10, func(batch []User) error {
		processedBatches = append(processedBatches, append([]User{}, batch...))
		totalProcessed += len(batch)
		return nil
	}, false, mm)

	err = batchProcessor.Process(rows)
	if err != nil {
		t.Fatalf("batch processing with memory management failed: %v", err)
	}

	// Should have processed all users (102 total: 2 original + 100 new)
	if totalProcessed != 102 {
		t.Errorf("expected 102 users processed, got %d", totalProcessed)
	}
}

// BenchmarkBatchProcessor_Simple benchmarks batch processing performance
func BenchmarkBatchProcessor_Simple(b *testing.B) {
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
		batchProcessor := NewBatchProcessor[User](1000, func(batch []User) error {
			totalProcessed += len(batch)
			return nil
		})

		err = batchProcessor.Process(rows)
		if err != nil {
			b.Fatalf("batch processing failed: %v", err)
		}
	}
}

// BenchmarkStreamProcessor_Simple benchmarks streaming processing performance
func BenchmarkStreamProcessor_Simple(b *testing.B) {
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
		streamProcessor := NewStreamProcessor[User](func(user User) error {
			totalProcessed++
			return nil
		})

		err = streamProcessor.Process(rows)
		if err != nil {
			b.Fatalf("stream processing failed: %v", err)
		}
	}
}

// BenchmarkChannelStreamer_Simple benchmarks channel streaming performance
func BenchmarkChannelStreamer_Simple(b *testing.B) {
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

		streamer := NewChannelStreamer[User](100)
		resultChan, errorChan := streamer.Stream(rows)

		var totalProcessed int
		for range resultChan {
			totalProcessed++
		}

		select {
		case err := <-errorChan:
			if err != nil {
				b.Fatalf("streaming failed: %v", err)
			}
		default:
		}
	}
}
