package main

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

type Job interface {
	Execute(ctx context.Context) error
}

type Worker struct{}

func (w *Worker) Run(ctx context.Context, j Job) error {
	err := j.Execute(ctx)
	if err != nil {
		return err
	}

	return nil
}

type WorkerPool struct {
	InputChan       chan Job
	NumberOfWorkers int
	ctx             context.Context
}

func (wp *WorkerPool) ExecuteConcurrently(ctx context.Context) []error {
	var wg sync.WaitGroup
	var errs []error
	var mu sync.Mutex

	for i := 0; i < wp.NumberOfWorkers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()

			w := &Worker{}

			for {
				select {
				case <-ctx.Done():
					return
				case job, ok := <-wp.InputChan:
					if !ok {
						// channel closed and drained: normal shutdown
						return
					}

					if err := w.Run(ctx, job); err != nil {
						mu.Lock()
						errs = append(errs, err)
						mu.Unlock()
					}
				}
			}
		}()
	}

	wg.Wait()

	return errs
}

type SomeJob struct{}

func (s *SomeJob) Execute(ctx context.Context) error {
	time.Sleep(time.Millisecond * 100)

	// simulate rand errors
	if rand.Intn(100)%2 == 0 {
		return fmt.Errorf("some error happened")
	}

	return nil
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

	// use buffer to simplify
	inputChan := make(chan Job, 100)
	wp := &WorkerPool{inputChan, 3, ctx}

	numberOfJobs := 100

	for i := 0; i < numberOfJobs; i++ {
		select {
		case <-ctx.Done():
			return
		case inputChan <- &SomeJob{}:
		}
	}

	close(inputChan)

	errs := wp.ExecuteConcurrently(ctx)
	for i := 0; i < len(errs); i++ {
		fmt.Println("doing something with errors", errs[i])
	}
}
