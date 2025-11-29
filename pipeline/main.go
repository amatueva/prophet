package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"
)

type Result any

type Worker struct{}

func (w *Worker) Run(ctx context.Context, input <-chan int, result chan<- Result, err chan<- error) {}

func Process(ctx context.Context, input <-chan int, workers int) (<-chan Result, <-chan error) {
	result := make(chan Result, workers)
	errChan := make(chan error, workers)
	var wg sync.WaitGroup

	// fan-out
	for range workers {
		wg.Add(1)
		go func() {
			worker := &Worker{}
			worker.Run(ctx, input, result, errChan)
			wg.Done()
		}()
	}

	// doing wait in the separate go routine since I need to return result chans to caller without blocking on wait
	go func() {
		wg.Wait()

		// all workers exitted so no more sending signals, can close chans
		close(result)
		close(errChan)
	}()

	return result, errChan
}

func main() {
	ctx, cancel := context.WithCancel(context.Background())

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)

	// get this out of the way
	go func() {
		<-sigs
		cancel()
	}()

	numberOfTasks := 100
	numberOfWorkers := 3

	// for now will make it buffered to simplify and not block on sending signals
	inputChan := make(chan int, numberOfTasks)

	resultChan, errChan := Process(ctx, inputChan, numberOfWorkers)

	// at this point workers were created, sending them job
	for task := range numberOfTasks {
		inputChan <- task
	}

	// all work was send - close the chan
	close(inputChan)

	// receive results
	for {
		select {
		case result := <-resultChan:
			fmt.Println("doing something with the result - ", result)
		case errorResult := <-errChan:
			fmt.Println("doing something with the error", errorResult)
		case <-ctx.Done():
			return
		}
	}
}
