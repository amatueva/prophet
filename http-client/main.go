package main

import (
	"context"
	"fmt"
	"net/http"
	"time"
)

type HTTPClient interface {
	Do(req *http.Request) (*http.Response, error)
}
type RetryClient struct {
	HTTPClient
	RetryStatusCodes []int
}

func NewRetryClient(HTTPClient HTTPClient, retryStatusCodes []int) *RetryClient {
	return &RetryClient{
		HTTPClient:       HTTPClient,
		RetryStatusCodes: retryStatusCodes,
	}
}

func (r *RetryClient) DoWithRetry(ctx context.Context, req *http.Request) (resp *http.Response, retryAttempts int, err error) {
	// start with sane number
	backoff := 100 * time.Millisecond

	for {
		retryAttempts++

		select {
		case <-ctx.Done():
			return nil, retryAttempts, fmt.Errorf("context cancelled - %v, request did not succeed", ctx.Err())
		default:
		}

		//  inject context
		req = req.WithContext(ctx)
		resp, err := r.HTTPClient.Do(req)
		if err != nil {
			return nil, retryAttempts, err
		}

		// 2xx normally considered success
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			return resp, retryAttempts, nil
		}

		var retryAllowed bool
		for _, statusCode := range r.RetryStatusCodes {
			if statusCode == resp.StatusCode {
				retryAllowed = true
				break
			}
		}

		if !retryAllowed {
			fmt.Println("request returned non-2xx response - ", resp.StatusCode)
			return resp, retryAttempts, nil
		}

		select {
		case <-ctx.Done():
			return nil, retryAttempts, fmt.Errorf("context cancelled - %v, request did not succeed", ctx.Err())
		case <-time.After(backoff):
		}

		backoff *= 2
	}
}
