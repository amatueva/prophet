package main

import (
	"context"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"log"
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

func cleanupProcess(ctx context.Context, c *MemCache) {
	ticker := time.NewTicker(500 * time.Millisecond)

	for {
		select {
		case <-ctx.Done():
			log.Printf("context canceled, exit cleanup")
			ticker.Stop()
			return
		case <-ticker.C:
			c.mu.Lock()
			for key, val := range c.data {
				if time.Now().After(val.ExpiresAt) {
					log.Printf("cleaning up key - ", key)
					delete(c.data, key)
				}
			}
			c.mu.Unlock()
		}
	}
}

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)

	cache := &MemCache{
		data: make(map[string]*ValueWithTTL),
		mu:   &sync.Mutex{},
	}
	cache.Set("someKey", "someValue", time.Millisecond*10)
	cache.Set("someOtherKey", "someOtherValue", time.Second*1)
	go cleanupProcess(ctx, cache)
	key1, key1Exist := cache.Get("someKey")
	key2, key2Exist := cache.Get("someOtherKey")

	if key1Exist {
		log.Printf("value - %v", key1)
	}

	if key2Exist {
		log.Printf("value - %v", key2)

	}

	<-sigs
	cancel()
}
