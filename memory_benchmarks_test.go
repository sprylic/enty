package enty

import (
	"context"
	"database/sql"
	"fmt"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

// setupMemoryBenchmarkDB creates a database with a large dataset for memory testing
func setupMemoryBenchmarkDB(b *testing.B, numRecords int) *sql.DB {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		b.Fatalf("failed to open db: %v", err)
	}

	// Create schema
	_, err = db.Exec(`
		CREATE TABLE users (
			user_id INTEGER PRIMARY KEY, 
			user_name TEXT, 
			email TEXT,
			age INTEGER,
			address_id INTEGER
		);
		CREATE TABLE addresses (
			address_id INTEGER PRIMARY KEY, 
			street TEXT, 
			zip TEXT, 
			city TEXT, 
			state TEXT
		);
	`)
	if err != nil {
		b.Fatalf("failed to setup schema: %v", err)
	}

	// Insert test data
	for i := 0; i < numRecords; i++ {
		_, err := db.Exec(`
			INSERT INTO addresses (address_id, street, zip, city, state) 
			VALUES (?, ?, ?, ?, ?)
		`, i+1, fmt.Sprintf("Street %d", i), fmt.Sprintf("ZIP%d", i), fmt.Sprintf("City %d", i), "ST")
		if err != nil {
			b.Fatalf("failed to insert address: %v", err)
		}

		_, err = db.Exec(`
			INSERT INTO users (user_id, user_name, email, age, address_id) 
			VALUES (?, ?, ?, ?, ?)
		`, i+1, fmt.Sprintf("User%d", i), fmt.Sprintf("user%d@example.com", i), 20+(i%50), i+1)
		if err != nil {
			b.Fatalf("failed to insert user: %v", err)
		}
	}

	return db
}

// BenchmarkMemoryManager_NoManagement benchmarks processing without memory management
func BenchmarkMemoryManager_NoManagement(b *testing.B) {
	db := setupMemoryBenchmarkDB(b, 10000)
	defer db.Close()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		rows, err := db.Query(`SELECT user_id, user_name, email, age FROM users ORDER BY user_id`)
		if err != nil {
			b.Fatalf("query failed: %v", err)
		}

		ec := NewCollection[User](rows)
		ctx := context.Background()
		err = ec.BatchProcess(ctx, 100, func(batch []User) error {
			for _, user := range batch {
				_ = user.Name // Use the data
			}
			return nil
		})
		if err != nil {
			b.Fatalf("batch processing failed: %v", err)
		}
	}
}

// BenchmarkMemoryManager_BasicManagement benchmarks with basic memory management
func BenchmarkMemoryManager_BasicManagement(b *testing.B) {
	db := setupMemoryBenchmarkDB(b, 10000)
	defer db.Close()

	mm := NewMemoryManager()
	mm.SetEnableStats(true)
	mm.SetPreAllocate(true)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		rows, err := db.Query(`SELECT user_id, user_name, email, age FROM users ORDER BY user_id`)
		if err != nil {
			b.Fatalf("query failed: %v", err)
		}

		ec := NewCollection[User](rows).WithMemoryManagement(mm)
		ctx := context.Background()
		err = ec.BatchProcess(ctx, 100, func(batch []User) error {
			for _, user := range batch {
				_ = user.Name // Use the data
			}
			return nil
		})
		if err != nil {
			b.Fatalf("batch processing failed: %v", err)
		}
	}
}

// BenchmarkMemoryManager_ForceGC benchmarks with forced garbage collection
func BenchmarkMemoryManager_ForceGC(b *testing.B) {
	db := setupMemoryBenchmarkDB(b, 10000)
	defer db.Close()

	mm := NewMemoryManager()
	mm.SetEnableStats(true)
	mm.SetForceGC(true)
	mm.SetPreAllocate(true)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		rows, err := db.Query(`SELECT user_id, user_name, email, age FROM users ORDER BY user_id`)
		if err != nil {
			b.Fatalf("query failed: %v", err)
		}

		ec := NewCollection[User](rows).WithMemoryManagement(mm)
		ctx := context.Background()
		err = ec.BatchProcess(ctx, 100, func(batch []User) error {
			for _, user := range batch {
				_ = user.Name // Use the data
			}
			return nil
		})
		if err != nil {
			b.Fatalf("batch processing failed: %v", err)
		}
	}
}

// BenchmarkMemoryManager_DynamicBatchSize benchmarks with dynamic batch sizing
func BenchmarkMemoryManager_DynamicBatchSize(b *testing.B) {
	db := setupMemoryBenchmarkDB(b, 10000)
	defer db.Close()

	mm := NewMemoryManager()
	mm.SetEnableStats(true)
	mm.SetDynamicBatchSize(true)
	mm.SetBatchSizeLimits(50, 200)
	mm.SetMemoryPressureThreshold(30)
	mm.SetMemoryCheckInterval(5)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		rows, err := db.Query(`SELECT user_id, user_name, email, age FROM users ORDER BY user_id`)
		if err != nil {
			b.Fatalf("query failed: %v", err)
		}

		ec := NewCollection[User](rows).WithMemoryManagement(mm)
		ctx := context.Background()
		err = ec.BatchProcess(ctx, 100, func(batch []User) error {
			for _, user := range batch {
				_ = user.Name // Use the data
			}
			return nil
		})
		if err != nil {
			b.Fatalf("batch processing failed: %v", err)
		}
	}
}

// BenchmarkMemoryManager_ExplicitManagement benchmarks explicit memory-managed processing
func BenchmarkMemoryManager_ExplicitManagement(b *testing.B) {
	db := setupMemoryBenchmarkDB(b, 10000)
	defer db.Close()

	mm := NewMemoryManager()
	mm.SetEnableStats(true)
	mm.SetPreAllocate(true)
	mm.SetForceGC(false)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		rows, err := db.Query(`SELECT user_id, user_name, email, age FROM users ORDER BY user_id`)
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

// BenchmarkMemoryManager_DifferentBatchSizes benchmarks different batch sizes
func BenchmarkMemoryManager_DifferentBatchSizes(b *testing.B) {
	db := setupMemoryBenchmarkDB(b, 10000)
	defer db.Close()

	batchSizes := []uint32{10, 50, 100, 500, 1000}

	for _, batchSize := range batchSizes {
		b.Run(fmt.Sprintf("BatchSize_%d", batchSize), func(b *testing.B) {
			mm := NewMemoryManager()
			mm.SetEnableStats(true)
			mm.SetPreAllocate(true)

			b.ResetTimer()
			b.ReportAllocs()

			for i := 0; i < b.N; i++ {
				rows, err := db.Query(`SELECT user_id, user_name, email, age FROM users ORDER BY user_id`)
				if err != nil {
					b.Fatalf("query failed: %v", err)
				}

				ec := NewCollection[User](rows).WithMemoryManagement(mm)
				ctx := context.Background()
				err = ec.BatchProcess(ctx, batchSize, func(batch []User) error {
					for _, user := range batch {
						_ = user.Name // Use the data
					}
					return nil
				})
				if err != nil {
					b.Fatalf("batch processing failed: %v", err)
				}
			}
		})
	}
}

// BenchmarkMemoryManager_DatasetSizes benchmarks different dataset sizes
func BenchmarkMemoryManager_DatasetSizes(b *testing.B) {
	datasetSizes := []int{1000, 5000, 10000, 20000}

	for _, size := range datasetSizes {
		b.Run(fmt.Sprintf("DatasetSize_%d", size), func(b *testing.B) {
			db := setupMemoryBenchmarkDB(b, size)
			defer db.Close()

			mm := NewMemoryManager()
			mm.SetEnableStats(true)
			mm.SetPreAllocate(true)

			b.ResetTimer()
			b.ReportAllocs()

			for i := 0; i < b.N; i++ {
				rows, err := db.Query(`SELECT user_id, user_name, email, age FROM users ORDER BY user_id`)
				if err != nil {
					b.Fatalf("query failed: %v", err)
				}

				ec := NewCollection[User](rows).WithMemoryManagement(mm)
				ctx := context.Background()
				err = ec.BatchProcess(ctx, 100, func(batch []User) error {
					for _, user := range batch {
						_ = user.Name // Use the data
					}
					return nil
				})
				if err != nil {
					b.Fatalf("batch processing failed: %v", err)
				}
			}
		})
	}
}

// BenchmarkMemoryManager_ComplexQueries benchmarks with complex joins
func BenchmarkMemoryManager_ComplexQueries(b *testing.B) {
	db := setupMemoryBenchmarkDB(b, 10000)
	defer db.Close()

	mm := NewMemoryManager()
	mm.SetEnableStats(true)
	mm.SetPreAllocate(true)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		rows, err := db.Query(`
			SELECT u.user_id, u.user_name, u.email, u.age,
			       a.address_id, a.street, a.zip, a.city, a.state
			FROM users u
			JOIN addresses a ON u.address_id = a.address_id
			ORDER BY u.user_id
		`)
		if err != nil {
			b.Fatalf("query failed: %v", err)
		}

		ec := NewCollection[User](rows).WithMemoryManagement(mm)
		ctx := context.Background()
		err = ec.BatchProcess(ctx, 100, func(batch []User) error {
			for _, user := range batch {
				_ = user.Name // Use the data
			}
			return nil
		})
		if err != nil {
			b.Fatalf("batch processing failed: %v", err)
		}
	}
}

// BenchmarkMemoryManager_MemoryPressure benchmarks under memory pressure conditions
func BenchmarkMemoryManager_MemoryPressure(b *testing.B) {
	db := setupMemoryBenchmarkDB(b, 10000)
	defer db.Close()

	mm := NewMemoryManager()
	mm.SetEnableStats(true)
	mm.SetForceGC(true)
	mm.SetDynamicBatchSize(true)
	mm.SetBatchSizeLimits(10, 50)     // Smaller batch sizes to simulate pressure
	mm.SetMemoryPressureThreshold(20) // Lower threshold
	mm.SetMemoryCheckInterval(2)      // Check more frequently

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		rows, err := db.Query(`SELECT user_id, user_name, email, age FROM users ORDER BY user_id`)
		if err != nil {
			b.Fatalf("query failed: %v", err)
		}

		ec := NewCollection[User](rows).WithMemoryManagement(mm)
		ctx := context.Background()
		err = ec.BatchProcess(ctx, 25, func(batch []User) error {
			for _, user := range batch {
				_ = user.Name // Use the data
			}
			return nil
		})
		if err != nil {
			b.Fatalf("batch processing failed: %v", err)
		}
	}
}

// BenchmarkMemoryManager_Streaming benchmarks streaming vs batch processing
func BenchmarkMemoryManager_Streaming(b *testing.B) {
	db := setupMemoryBenchmarkDB(b, 10000)
	defer db.Close()

	mm := NewMemoryManager()
	mm.SetEnableStats(true)
	mm.SetPreAllocate(true)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		rows, err := db.Query(`SELECT user_id, user_name, email, age FROM users ORDER BY user_id`)
		if err != nil {
			b.Fatalf("query failed: %v", err)
		}

		ec := NewCollection[User](rows).WithMemoryManagement(mm)
		ctx := context.Background()
		err = ec.Stream(ctx, func(user User) error {
			_ = user.Name // Use the data
			return nil
		})
		if err != nil {
			b.Fatalf("streaming failed: %v", err)
		}
	}
}

// BenchmarkMemoryManager_ChannelStreaming benchmarks channel-based streaming
func BenchmarkMemoryManager_ChannelStreaming(b *testing.B) {
	db := setupMemoryBenchmarkDB(b, 10000)
	defer db.Close()

	mm := NewMemoryManager()
	mm.SetEnableStats(true)
	mm.SetPreAllocate(true)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		rows, err := db.Query(`SELECT user_id, user_name, email, age FROM users ORDER BY user_id`)
		if err != nil {
			b.Fatalf("query failed: %v", err)
		}

		ec := NewCollection[User](rows).WithMemoryManagement(mm)
		ctx := context.Background()

		resultChan, errorChan := ec.StreamToChannel(ctx, 100)

		// Consume the channel
		for user := range resultChan {
			_ = user.Name // Use the data
		}

		// Check for errors
		if err := <-errorChan; err != nil {
			b.Fatalf("channel streaming failed: %v", err)
		}
	}
}
