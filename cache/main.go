package main

import (
	"sync"
	"time"
)

type Cache interface {
	Get(key string) (interface{}, bool)
	Set(key string, value interface{}, ttl time.Duration)
	Delete(key string)
}

type ValueWithTTL struct {
	ExpiresAt time.Time
	Value     any
}

type MemCache struct {
	data map[string]*ValueWithTTL
	mu   *sync.Mutex
}

func (c *MemCache) Get(key string) (interface{}, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if valueWithTTL, ok := c.data[key]; ok {
		if time.Now().After(valueWithTTL.ExpiresAt) {
			return nil, false
		} else {
			return valueWithTTL.Value, true
		}
	}
	return nil, false
}

func (c *MemCache) Set(key string, value interface{}, ttl time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.data[key] = &ValueWithTTL{Value: value, ExpiresAt: time.Now().Add(ttl)}
}
func (c *MemCache) Delete(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	delete(c.data, key)
}
