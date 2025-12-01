package main_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// --- Definitions (Mocking the user structures for a self-contained test) ---

// ReadHandleValidity: Set to 0 to force frequent updates for stress testing.
// If this is set to a higher value (e.g., 100ms), writers will mostly return early.
const ReadHandleValidity = 0

type ReadHandle struct {
	readHandle []byte
	expiry     time.Time
}

type BufferedReader struct {
	readHandle atomic.Pointer[ReadHandle]
}

// ReadHandle returns the current handle's byte slice.
func (br *BufferedReader) ReadHandle() []byte {
	// In a real scenario, handle potential nil return if not initialized
	val := br.readHandle.Load()
	if val == nil {
		return nil
	}
	return val.readHandle
}

// UpdateReadHandle checks expiry and updates the handle if necessary.
func (br *BufferedReader) UpdateReadHandle(readHandle []byte) {
	current := br.readHandle.Load()
	// If current exists and Now is BEFORE expiry, it is still valid. Return.
	if current != nil && time.Now().Before(current.expiry) {
		return
	}

	// Create the new ReadHandle instance.
	newReadHandle := &ReadHandle{
		readHandle: readHandle,
		expiry:     time.Now().Add(ReadHandleValidity),
	}

	// Atomically store the new handle.
	br.readHandle.Store(newReadHandle)
}

// --- The Stress Test ---

func TestStressConcurrentReadWrite_FixedDuration(t *testing.T) {
	// 1. Configuration
	const (
		duration      = 20 * time.Second
		readerCount   = 20
		writerCount   = 20
		dummyDataSize = 1024 // 1KB
	)

	// 2. Setup Shared Object
	br := &BufferedReader{}

	// Initial dummy data to prevent nil pointer dereference
	initialHandle := &ReadHandle{
		readHandle: make([]byte, dummyDataSize),
		expiry:     time.Now(), // Expired immediately
	}
	br.readHandle.Store(initialHandle)

	// Data intended for writers
	dummyData := make([]byte, dummyDataSize)

	// 3. Setup Instrumentation (Atomic counters for ops)
	var readOps atomic.Int64
	var writeOps atomic.Int64

	// 4. Setup Control Flow
	// We use a Context with Timeout to strictly control the 20-second duration
	ctx, cancel := context.WithTimeout(context.Background(), duration)
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(readerCount + writerCount)

	fmt.Printf("Starting Stress Test: %d Readers, %d Writers for %v...\n", readerCount, writerCount, duration)
	startTime := time.Now()

	// 5. Launch 20 Concurrent Writers
	for i := 0; i < writerCount; i++ {
		go func(id int) {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return // Stop when time is up
				default:
					// Perform the update
					br.UpdateReadHandle(dummyData)
					writeOps.Add(1)
				}
			}
		}(i)
	}

	// 6. Launch 20 Concurrent Readers
	for i := 0; i < readerCount; i++ {
		go func(id int) {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return // Stop when time is up
				default:
					// Perform the read
					_ = br.ReadHandle()
					readOps.Add(1)
				}
			}
		}(i)
	}

	// 7. Wait for completion
	// This will block until the 20 seconds pass and all goroutines return
	wg.Wait()
	elapsed := time.Since(startTime)

	// 8. Report Results
	totalReads := readOps.Load()
	totalWrites := writeOps.Load()

	fmt.Println("\n--- Stress Test Results ---")
	fmt.Printf("Duration: %v\n", elapsed)
	fmt.Printf("Total Reads:  %d\n", totalReads)
	fmt.Printf("Total Writes: %d\n", totalWrites)
	fmt.Printf("Read Throughput:  %.2f ops/sec\n", float64(totalReads)/elapsed.Seconds())
	fmt.Printf("Write Throughput: %.2f ops/sec\n", float64(totalWrites)/elapsed.Seconds())

	if totalReads > 0 {
		fmt.Printf("Avg Read Duration: %v/op\n", time.Duration(float64(elapsed.Nanoseconds())/float64(totalReads)))
	}
	if totalWrites > 0 {
		fmt.Printf("Avg Write Duration: %v/op\n", time.Duration(float64(elapsed.Nanoseconds())/float64(totalWrites)))
	}
}
