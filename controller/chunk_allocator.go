package main

import "sync"

/*
ChunkAllocator hands out non-overlapping, sequential index ranges.
	- Start at 1 [0 is nothing]
	- Each chunk is [start, end] both inclusive
	- No chunk range is issued twice
	- Multiple workers can request chunks concurrently
*/
type ChunkAllocator struct {
	mu        sync.Mutex
	nextStart uint64
	chunkSize uint64
}

func NewChunkAllocator(chunkSize uint64) *ChunkAllocator {
	return &ChunkAllocator{nextStart: 1, chunkSize: chunkSize}
}

// Next returns the next chunk range [start,end] (inclusive).
func (a *ChunkAllocator) Next() (start uint64, end uint64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	// TODO: add a channel to pass job for any worker that stops. use select case default
	start = a.nextStart
	end = start + a.chunkSize - 1
	a.nextStart = end + 1
	return start, end
}