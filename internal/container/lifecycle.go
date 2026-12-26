package container

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"google.golang.org/grpc"
)

// Start runs independent transports and the command supervisor until Shutdown.
// Cancellation of the signal context must not abort an already running command.
func (c *Container) Start(ctx context.Context) <-chan error {
	exited := make(chan error, 3)
	go func() {
		err := c.Server.ListenAndServe()
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		exited <- err
	}()
	go func() {
		err := c.GRPC.Serve(c.grpcListener)
		if errors.Is(err, grpc.ErrServerStopped) {
			err = nil
		}
		exited <- err
	}()
	go func() { exited <- c.consumer.Run(context.WithoutCancel(ctx)) }()
	return exited
}

// Shutdown stops both inbound transports and polling concurrently. Only the
// remaining shared deadline limits in-flight RPCs, HTTP requests and commands.
func (c *Container) Shutdown(ctx context.Context) error {
	results := make(chan error, 3)
	go func() {
		err := c.Server.Shutdown(ctx)
		if err != nil {
			err = errors.Join(err, c.Server.Close())
		}
		results <- err
	}()
	go func() {
		done := make(chan struct{})
		go func() { c.GRPC.GracefulStop(); close(done) }()
		select {
		case <-done:
			results <- nil
		case <-ctx.Done():
			c.GRPC.Stop()
			results <- fmt.Errorf("drain gRPC: %w", ctx.Err())
		}
	}()
	go func() { results <- c.consumer.Shutdown(ctx) }()
	var result error
	for range 3 {
		result = errors.Join(result, <-results)
	}
	return result
}
