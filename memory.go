package enty

import (
	"runtime"
	"sync"
	"time"
)

// MemoryManager provides utilities for managing memory during large dataset processing.
type MemoryManager struct {
	// Force garbage collection after processing each batch
	ForceGC bool
	// Pre-allocate slice capacity to reduce allocations
	PreAllocate bool
	// Target memory usage in bytes (0 = no limit)
	TargetMemoryBytes int64
	// Memory pressure threshold percentage (0-100)
	MemoryPressureThreshold int
	// Dynamic batch size adjustment enabled
	DynamicBatchSize bool
	// Minimum batch size when using dynamic adjustment
	MinBatchSize int
	// Maximum batch size when using dynamic adjustment
	MaxBatchSize int
	// Memory check interval (number of batches)
	MemoryCheckInterval int
	// Enable memory statistics collection
	EnableStats bool
	// Memory statistics
	stats *MemoryStats
}

// MemoryStats holds memory usage statistics
type MemoryStats struct {
	InitialAlloc     uint64
	PeakAlloc        uint64
	CurrentAlloc     uint64
	TotalAlloc       uint64
	NumGC            uint32
	LastGC           time.Time
	MemoryPressure   float64
	BatchSizeHistory []int
	mu               sync.RWMutex
}

// NewMemoryStats creates a new MemoryStats instance
func NewMemoryStats() *MemoryStats {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return &MemoryStats{
		InitialAlloc:     m.Alloc,
		PeakAlloc:        m.Alloc,
		CurrentAlloc:     m.Alloc,
		TotalAlloc:       m.TotalAlloc,
		NumGC:            m.NumGC,
		LastGC:           time.Now(),
		MemoryPressure:   0.0,
		BatchSizeHistory: make([]int, 0),
	}
}

// Update updates memory statistics
func (ms *MemoryStats) Update() {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)

	ms.mu.Lock()
	defer ms.mu.Unlock()

	ms.CurrentAlloc = m.Alloc
	ms.TotalAlloc = m.TotalAlloc
	ms.NumGC = m.NumGC

	if m.Alloc > ms.PeakAlloc {
		ms.PeakAlloc = m.Alloc
	}

	// Calculate memory pressure as percentage of target (if set)
	if ms.InitialAlloc > 0 {
		growth := float64(m.Alloc-ms.InitialAlloc) / float64(ms.InitialAlloc) * 100
		ms.MemoryPressure = growth
	}
}

// GetStats returns a copy of current memory statistics
func (ms *MemoryStats) GetStats() MemoryStats {
	ms.mu.RLock()
	defer ms.mu.RUnlock()

	return MemoryStats{
		InitialAlloc:     ms.InitialAlloc,
		PeakAlloc:        ms.PeakAlloc,
		CurrentAlloc:     ms.CurrentAlloc,
		TotalAlloc:       ms.TotalAlloc,
		NumGC:            ms.NumGC,
		LastGC:           ms.LastGC,
		MemoryPressure:   ms.MemoryPressure,
		BatchSizeHistory: append([]int{}, ms.BatchSizeHistory...),
	}
}

// AddBatchSize adds a batch size to the history
func (ms *MemoryStats) AddBatchSize(size int) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	ms.BatchSizeHistory = append(ms.BatchSizeHistory, size)
}

func (mm *MemoryManager) SetForceGC(forceGC bool) {
	mm.ForceGC = forceGC
}

func (mm *MemoryManager) SetPreAllocate(preAllocate bool) {
	mm.PreAllocate = preAllocate
}

func (mm *MemoryManager) SetTargetMemoryBytes(bytes int64) {
	mm.TargetMemoryBytes = bytes
}

// SetMemoryPressureThreshold sets the memory pressure threshold percentage
func (mm *MemoryManager) SetMemoryPressureThreshold(threshold int) {
	if threshold < 0 || threshold > 100 {
		threshold = 50 // default to 50%
	}
	mm.MemoryPressureThreshold = threshold
}

// SetDynamicBatchSize enables/disables dynamic batch size adjustment
func (mm *MemoryManager) SetDynamicBatchSize(enabled bool) {
	mm.DynamicBatchSize = enabled
}

// SetBatchSizeLimits sets the minimum and maximum batch sizes for dynamic adjustment
func (mm *MemoryManager) SetBatchSizeLimits(min, max int) {
	if min > 0 && max >= min {
		mm.MinBatchSize = min
		mm.MaxBatchSize = max
	}
}

// SetMemoryCheckInterval sets how often to check memory (in batches)
func (mm *MemoryManager) SetMemoryCheckInterval(interval int) {
	if interval > 0 {
		mm.MemoryCheckInterval = interval
	}
}

// SetEnableStats enables/disables memory statistics collection
func (mm *MemoryManager) SetEnableStats(enabled bool) {
	mm.EnableStats = enabled
	if enabled && mm.stats == nil {
		mm.stats = NewMemoryStats()
	}
}

// GetStats returns memory statistics if enabled
func (mm *MemoryManager) GetStats() *MemoryStats {
	if mm.stats != nil {
		return mm.stats
	}
	return nil
}

// applyMemoryManagement applies memory management strategies
func (mm *MemoryManager) applyMemoryManagement(batchNum int) {
	if mm == nil {
		return
	}

	// Update statistics if enabled
	if mm.EnableStats && mm.stats != nil {
		mm.stats.Update()
	}

	// Check memory pressure and apply strategies
	if mm.MemoryCheckInterval > 0 && batchNum%mm.MemoryCheckInterval == 0 {
		mm.checkMemoryPressure()
	}

	// Force garbage collection if enabled
	if mm.ForceGC {
		runtime.GC()
		if mm.EnableStats && mm.stats != nil {
			mm.stats.LastGC = time.Now()
		}
	}
}

// checkMemoryPressure checks current memory pressure and adjusts if needed
func (mm *MemoryManager) checkMemoryPressure() {
	if mm.stats == nil {
		return
	}

	stats := mm.stats.GetStats()

	// Check if we're exceeding target memory usage
	if mm.TargetMemoryBytes > 0 && stats.CurrentAlloc > uint64(mm.TargetMemoryBytes) {
		// Force garbage collection to try to free memory
		runtime.GC()
		if mm.EnableStats && mm.stats != nil {
			mm.stats.LastGC = time.Now()
		}
	}

	// Check memory pressure threshold
	if mm.MemoryPressureThreshold > 0 && stats.MemoryPressure > float64(mm.MemoryPressureThreshold) {
		// Memory pressure is high, could trigger additional strategies
		// For now, just log or could implement more aggressive GC
	}
}

// calculateOptimalBatchSize calculates optimal batch size based on memory pressure
func (mm *MemoryManager) calculateOptimalBatchSize(currentBatchSize int) int {
	if !mm.DynamicBatchSize || mm.stats == nil {
		return currentBatchSize
	}

	stats := mm.stats.GetStats()

	// If memory pressure is high, reduce batch size
	if stats.MemoryPressure > float64(mm.MemoryPressureThreshold) {
		newSize := currentBatchSize / 2
		if newSize >= mm.MinBatchSize {
			return newSize
		}
		return mm.MinBatchSize
	}

	// If memory pressure is low, increase batch size
	if stats.MemoryPressure < float64(mm.MemoryPressureThreshold/2) {
		newSize := currentBatchSize * 2
		if newSize <= mm.MaxBatchSize {
			return newSize
		}
		return mm.MaxBatchSize
	}

	return currentBatchSize
}

// NewMemoryManager creates a new MemoryManager with default settings.
func NewMemoryManager() *MemoryManager {
	return &MemoryManager{
		ForceGC:                 false,
		PreAllocate:             true,
		TargetMemoryBytes:       0,
		MemoryPressureThreshold: 50,
		DynamicBatchSize:        false,
		MinBatchSize:            100,
		MaxBatchSize:            10000,
		MemoryCheckInterval:     10,
		EnableStats:             false,
		stats:                   nil,
	}
}
