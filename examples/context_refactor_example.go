package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"github.com/sprylic/enty"
)

func exampleBasicUsage(db *sql.DB) {
	fmt.Println("=== Example 1: Basic Usage ===")

	rows, err := db.Query("SELECT user_id, user_name FROM users")
	if err != nil {
		log.Fatal(err)
	}

	ctx := context.Background()
	ec := enty.NewCollection[User](rows)

	users, err := ec.GetCollection(ctx)
	if err != nil {
		log.Fatal(err)
	}

	fmt.Printf("Processed %d users\n", len(users))
}

func exampleContextWithTimeout(db *sql.DB) {
	fmt.Println("\n=== Example 2: Context with Timeout ===")

	rows, err := db.Query("SELECT user_id, user_name FROM users")
	if err != nil {
		log.Fatal(err)
	}

	// Create context with timeout
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ec := enty.NewCollection[User](rows)

	users, err := ec.GetCollection(ctx)
	if err != nil {
		log.Fatal(err)
	}

	fmt.Printf("Processed %d users with timeout context\n", len(users))
}

func exampleDebugInfo(db *sql.DB) {
	fmt.Println("\n=== Example 3: Debug Information ===")

	// Query with extra column that doesn't map to struct
	rows, err := db.Query("SELECT user_id, user_name, 'extra_column' as extra FROM users")
	if err != nil {
		log.Fatal(err)
	}

	ctx := context.Background()
	ec := enty.NewCollection[User](rows).WithDebug()

	users, err := ec.GetCollection(ctx)
	if err != nil {
		log.Fatal(err)
	}

	// Get debug info
	debug := ec.GetDebugInfo()
	if debug != nil {
		fmt.Printf("Unmapped columns: %v\n", debug.UnmappedColumns)
		fmt.Printf("Struct type: %s\n", debug.StructType)
	}

	fmt.Printf("Processed %d users with debug info\n", len(users))
}

func exampleContextCancellation(db *sql.DB) {
	fmt.Println("\n=== Example 4: Context Cancellation ===")

	rows, err := db.Query("SELECT user_id, user_name FROM users")
	if err != nil {
		log.Fatal(err)
	}

	// Create context that can be cancelled
	ctx, cancel := context.WithCancel(context.Background())

	ec := enty.NewCollection[User](rows)

	// Start processing in a goroutine
	go func() {
		users, err := ec.GetCollection(ctx)
		if err != nil {
			fmt.Printf("Processing error: %v\n", err)
			return
		}
		fmt.Printf("Processed %d users\n", len(users))
	}()

	// Cancel after a short delay
	time.Sleep(100 * time.Millisecond)
	cancel()

	// Give some time for cancellation to take effect
	time.Sleep(50 * time.Millisecond)
}

// Example 5: Streaming with context
func exampleStreamingWithContext(db *sql.DB) {
	fmt.Println("\n=== Example 5: Streaming ===")

	rows, err := db.Query("SELECT user_id, user_name FROM users")
	if err != nil {
		log.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ec := enty.NewCollection[User](rows)

	var count int
	err = ec.Stream(ctx, func(user User) error {
		count++
		fmt.Printf("Processing user %d: %s\n", user.ID, user.Name)
		return nil
	})

	if err != nil {
		log.Fatal(err)
	}

	fmt.Printf("Streamed %d users\n", count)
}

// Example 6: Batch processing with context
func exampleBatchProcessingWithContext(db *sql.DB) {
	fmt.Println("\n=== Example 6: Batch Processing ===")

	rows, err := db.Query("SELECT user_id, user_name FROM users")
	if err != nil {
		log.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ec := enty.NewCollection[User](rows)

	var totalProcessed int
	err = ec.BatchProcess(ctx, 2, func(batch []User) error {
		totalProcessed += len(batch)
		fmt.Printf("Processing batch of %d users\n", len(batch))
		return nil
	})

	if err != nil {
		log.Fatal(err)
	}

	fmt.Printf("Batch processed %d total users\n", totalProcessed)
}
