package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"github.com/sprylic/enty"
)

// Example structs for demonstration
type User struct {
	ID      sql.NullInt64 `db:"user_id"`
	Name    string        `db:"user_name"`
	Email   string        `db:"user_email"`
	Address Address       `join:"address"`
}

type Address struct {
	ID     sql.NullInt64 `db:"id" jcol:"address_id"`
	Street string        `db:"street" jcol:"address_street"`
	City   string        `db:"city" jcol:"address_city"`
	State  string        `db:"state" jcol:"address_state"`
	Zip    string        `db:"zip" jcol:"address_zip"`
}

// setupLargeTestDB creates a test database with a large number of records
func setupLargeTestDB() (*sql.DB, error) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		return nil, err
	}

	// Create schema
	_, err = db.Exec(`
		CREATE TABLE users (
			id INTEGER PRIMARY KEY,
			name TEXT,
			email TEXT,
			address_id INTEGER
		);
		CREATE TABLE addresses (
			id INTEGER PRIMARY KEY,
			street TEXT,
			city TEXT,
			state TEXT,
			zip TEXT
		);
	`)
	if err != nil {
		return nil, err
	}

	// Insert test data (10,000 users for demonstration)
	fmt.Println("Inserting test data...")
	for i := 0; i < 10000; i++ {
		_, err = db.Exec(`
			INSERT INTO addresses (id, street, city, state, zip) 
			VALUES (?, ?, ?, ?, ?)
		`, i+1, fmt.Sprintf("Street %d", i+1), fmt.Sprintf("City %d", i%100), fmt.Sprintf("State %d", i%50), fmt.Sprintf("ZIP%d", i%1000))
		if err != nil {
			return nil, err
		}

		_, err = db.Exec(`
			INSERT INTO users (id, name, email, address_id) 
			VALUES (?, ?, ?, ?)
		`, i+1, fmt.Sprintf("User %d", i+1), fmt.Sprintf("user%d@example.com", i+1), i+1)
		if err != nil {
			return nil, err
		}
	}

	fmt.Printf("Inserted 10,000 users with addresses\n")
	return db, nil
}

// Example 1: Simple Batch Processing
func exampleBatchProcessing(db *sql.DB) error {
	fmt.Println("\n=== Example 1: Simple Batch Processing ===")

	rows, err := db.Query("SELECT id as user_id, name as user_name, email as user_email FROM users")
	if err != nil {
		return err
	}

	var totalProcessed int64
	var batchCount int64

	ec := enty.NewCollection[User](rows)

	start := time.Now()
	err = ec.BatchProcess(1000, func(batch []User) error {
		// Process each batch
		for _, user := range batch {
			// Simulate processing (e.g., save to file, send to API, etc.)
			_ = user.Name // Use the data
		}

		atomic.AddInt64(&totalProcessed, int64(len(batch)))
		atomic.AddInt64(&batchCount, 1)

		// Log progress every 5 batches
		if atomic.LoadInt64(&batchCount)%5 == 0 {
			fmt.Printf("Processed %d users in %d batches\n", atomic.LoadInt64(&totalProcessed), atomic.LoadInt64(&batchCount))
		}

		return nil
	})
	duration := time.Since(start)

	if err != nil {
		return err
	}

	fmt.Printf("Completed: %d users processed in %v (%d batches)\n",
		atomic.LoadInt64(&totalProcessed), duration, atomic.LoadInt64(&batchCount))
	return nil
}

// Example 2: Deep Batch Processing (with joins)
func exampleDeepBatchProcessing(db *sql.DB) error {
	fmt.Println("\n=== Example 2: Deep Batch Processing (with joins) ===")

	rows, err := db.Query(`
		SELECT 
			u.id as user_id, u.name as user_name, u.email as user_email,
			a.id as address_id, a.street as address_street, a.city as address_city,
			a.state as address_state, a.zip as address_zip
		FROM users u
		JOIN addresses a ON u.address_id = a.id
	`)
	if err != nil {
		return err
	}

	var totalProcessed int64
	var batchCount int64

	batchProcessor := enty.NewDeepCollection[User](rows)

	start := time.Now()
	err = batchProcessor.BatchProcess(500, func(batch []User) error {
		// Process each batch with nested address data
		for _, user := range batch {
			// Simulate processing with nested data
			_ = fmt.Sprintf("%s lives at %s, %s, %s %s",
				user.Name, user.Address.Street, user.Address.City,
				user.Address.State, user.Address.Zip)
		}

		atomic.AddInt64(&totalProcessed, int64(len(batch)))
		atomic.AddInt64(&batchCount, 1)

		// Log progress every 10 batches
		if atomic.LoadInt64(&batchCount)%10 == 0 {
			fmt.Printf("Processed %d users with addresses in %d batches\n",
				atomic.LoadInt64(&totalProcessed), atomic.LoadInt64(&batchCount))
		}

		return nil
	})
	duration := time.Since(start)

	if err != nil {
		return err
	}

	fmt.Printf("Completed: %d users with addresses processed in %v (%d batches)\n",
		atomic.LoadInt64(&totalProcessed), duration, atomic.LoadInt64(&batchCount))
	return nil
}

// Example 3: Streaming Processing
func exampleStreamingProcessing(db *sql.DB) error {
	fmt.Println("\n=== Example 3: Streaming Processing ===")

	rows, err := db.Query("SELECT id as user_id, name as user_name, email as user_email FROM users")
	if err != nil {
		return err
	}

	var totalProcessed int64

	streamProcessor := enty.NewCollection[User](rows)

	start := time.Now()
	err = streamProcessor.Stream(func(user User) error {
		// Process each user individually
		_ = user.Name // Use the data

		atomic.AddInt64(&totalProcessed, 1)

		// Log progress every 1000 users
		if atomic.LoadInt64(&totalProcessed)%1000 == 0 {
			fmt.Printf("Streamed %d users\n", atomic.LoadInt64(&totalProcessed))
		}

		return nil
	})
	duration := time.Since(start)

	if err != nil {
		return err
	}

	fmt.Printf("Completed: %d users streamed in %v\n",
		atomic.LoadInt64(&totalProcessed), duration)
	return nil
}

// Example 4: Channel-Based Streaming with Worker Pool
func exampleChannelStreaming(db *sql.DB) error {
	fmt.Println("\n=== Example 4: Channel-Based Streaming with Worker Pool ===")

	rows, err := db.Query("SELECT id as user_id, name as user_name, email as user_email FROM users")
	if err != nil {
		return err
	}

	ec := enty.NewCollection[User](rows) // Buffer size of 100
	resultChan, errorChan := ec.StreamToChannel(100)

	var totalProcessed int64
	const numWorkers = 4
	var wg sync.WaitGroup

	// Start worker pool
	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for user := range resultChan {
				// Process user in worker goroutine
				_ = user.Name // Use the data

				processed := atomic.AddInt64(&totalProcessed, 1)

				// Log progress every 1000 users
				if processed%1000 == 0 {
					fmt.Printf("Worker %d: Processed %d users\n", workerID, processed)
				}
			}
		}(i)
	}

	start := time.Now()

	// Wait for all workers to complete
	wg.Wait()

	duration := time.Since(start)

	// Check for errors
	select {
	case err := <-errorChan:
		if err != nil {
			return err
		}
	default:
	}

	fmt.Printf("Completed: %d users processed by %d workers in %v\n",
		atomic.LoadInt64(&totalProcessed), numWorkers, duration)
	return nil
}

// Example 5: Memory Management with BatchMemManaged
func exampleMemoryManagement(db *sql.DB) error {
	fmt.Println("\n=== Example 5: Memory Management with BatchMemManaged ===")

	rows, err := db.Query("SELECT id as user_id, name as user_name, email as user_email FROM users")
	if err != nil {
		return err
	}

	// Configure advanced memory management
	mm := enty.NewMemoryManager()
	mm.SetForceGC(true)                       // Force garbage collection after each batch
	mm.SetPreAllocate(true)                   // Pre-allocate slice capacity
	mm.SetTargetMemoryBytes(50 * 1024 * 1024) // 50MB target
	mm.SetMemoryPressureThreshold(75)         // 75% memory pressure threshold
	mm.SetDynamicBatchSize(true)              // Enable dynamic batch size adjustment
	mm.SetBatchSizeLimits(100, 2000)          // Min/max batch sizes for dynamic adjustment
	mm.SetMemoryCheckInterval(5)              // Check memory every 5 batches
	mm.SetEnableStats(true)                   // Enable memory statistics collection

	var totalProcessed int64

	ec := enty.NewCollection[User](rows)

	start := time.Now()
	err = ec.BatchMemManaged(
		500, // Initial batch size (will be adjusted dynamically)
		func(batch []User) error {
			// Process batch
			for _, user := range batch {
				_ = user.Name // Use the data
			}

			atomic.AddInt64(&totalProcessed, int64(len(batch)))

			// Log progress every 5 batches
			if atomic.LoadInt64(&totalProcessed)%2500 == 0 {
				fmt.Printf("Memory-managed processing: %d users\n", atomic.LoadInt64(&totalProcessed))
			}

			return nil
		},
		mm,
	)

	duration := time.Since(start)

	if err != nil {
		return err
	}

	fmt.Printf("Completed: %d users processed with memory management in %v\n",
		atomic.LoadInt64(&totalProcessed), duration)

	// Display memory statistics
	if stats := mm.GetStats(); stats != nil {
		fmt.Printf("Memory Statistics:\n")
		fmt.Printf("  Peak memory usage: %d bytes (%.2f MB)\n", stats.PeakAlloc, float64(stats.PeakAlloc)/1024/1024)
		fmt.Printf("  Memory pressure: %.2f%%\n", stats.MemoryPressure)
		fmt.Printf("  Number of GC cycles: %d\n", stats.NumGC)
		fmt.Printf("  Batch size history: %v\n", stats.BatchSizeHistory)
	}

	return nil
}

// Example 6: Context-Based Processing with Debug Info
func exampleContextBasedProcessing(db *sql.DB) error {
	fmt.Println("\n=== Example 6: Context-Based Processing with Debug Info ===")

	// Create context with timeout
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	rows, err := db.Query("SELECT id as user_id, name as user_name, email as user_email, 'extra_column' as extra FROM users LIMIT 100")
	if err != nil {
		return err
	}

	var totalProcessed int64

	ec := enty.NewCollection[User](rows).WithDebug().WithContext(ctx)

	start := time.Now()
	err = ec.BatchProcess(50, func(batch []User) error {
		atomic.AddInt64(&totalProcessed, int64(len(batch)))
		return nil
	})
	duration := time.Since(start)

	if err != nil {
		return err
	}

	// Get debug info
	debug := ec.GetDebugInfo()
	fmt.Printf("Completed: %d users processed in %v\n", atomic.LoadInt64(&totalProcessed), duration)
	if debug != nil {
		fmt.Printf("Debug info - Unmapped columns: %v\n", debug.UnmappedColumns)
		fmt.Printf("Debug info - Unused struct tags: %v\n", debug.UnusedStructTags)
		fmt.Printf("Debug info - Struct type: %s\n", debug.StructType)
	} else {
		fmt.Printf("No debug info available\n")
	}

	return nil
}

// Example 7: Performance Comparison
func examplePerformanceComparison(db *sql.DB) error {
	fmt.Println("\n=== Example 7: Performance Comparison ===")

	// Test traditional Fill method
	fmt.Println("Testing traditional Fill method...")
	rows1, err := db.Query("SELECT id as user_id, name as user_name, email as user_email FROM users LIMIT 1000")
	if err != nil {
		return err
	}

	start := time.Now()
	ec := enty.NewCollection[User](rows1)
	users, err := ec.GetCollection()
	duration1 := time.Since(start)
	if err != nil {
		return err
	}
	fmt.Printf("Traditional Fill: %d users in %v\n", len(users), duration1)

	// Test batch processing
	fmt.Println("Testing batch processing...")
	rows2, err := db.Query("SELECT id as user_id, name as user_name, email as user_email FROM users LIMIT 1000")
	if err != nil {
		return err
	}

	var batchCount int64
	start = time.Now()
	ec = enty.NewCollection[User](rows2)
	err = ec.BatchProcess(100, func(batch []User) error {
		atomic.AddInt64(&batchCount, 1)
		return nil
	})
	duration2 := time.Since(start)
	if err != nil {
		return err
	}
	fmt.Printf("Batch Processing: %d batches in %v\n", atomic.LoadInt64(&batchCount), duration2)

	// Test streaming
	fmt.Println("Testing streaming...")
	rows3, err := db.Query("SELECT id as user_id, name as user_name, email as user_email FROM users LIMIT 1000")
	if err != nil {
		return err
	}

	var streamCount int64
	start = time.Now()
	ec = enty.NewCollection[User](rows3)
	err = ec.Stream(func(user User) error {
		atomic.AddInt64(&streamCount, 1)
		return nil
	})
	duration3 := time.Since(start)
	if err != nil {
		return err
	}
	fmt.Printf("Streaming: %d users in %v\n", atomic.LoadInt64(&streamCount), duration3)

	return nil
}

func main() {
	// Setup test database
	db, err := setupLargeTestDB()
	if err != nil {
		log.Fatalf("Failed to setup database: %v", err)
	}
	defer db.Close()

	// Run examples
	examples := []struct {
		name string
		fn   func(*sql.DB) error
	}{
		{"Batch Processing", exampleBatchProcessing},
		{"Deep Batch Processing", exampleDeepBatchProcessing},
		{"Streaming Processing", exampleStreamingProcessing},
		{"Channel Streaming", exampleChannelStreaming},
		{"Memory Management", exampleMemoryManagement},
		{"Context-Based Processing", exampleContextBasedProcessing},
		{"Performance Comparison", examplePerformanceComparison},
	}

	for _, example := range examples {
		if err := example.fn(db); err != nil {
			log.Printf("Example '%s' failed: %v", example.name, err)
		}
	}

	fmt.Println("\n=== All examples completed ===")
}
