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
