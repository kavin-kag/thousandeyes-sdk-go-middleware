package client_test

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/thousandeyes/thousandeyes-sdk-go/v5/administrative"
	"github.com/thousandeyes/thousandeyes-sdk-go/v5/client"
)

type correlationIDKey struct{}

// attemptObserver logs and times every attempt and sends the caller's
// correlation ID with it.
type attemptObserver struct {
	logger  *log.Logger
	record  func(method string, status int, elapsed time.Duration)
	started sync.Map // *http.Request -> time.Time
}

func (o *attemptObserver) Request(req *http.Request) error {
	if id, ok := req.Context().Value(correlationIDKey{}).(string); ok {
		req.Header.Set("X-Correlation-ID", id)
	}
	o.started.Store(req, time.Now())
	return nil
}

func (o *attemptObserver) Response(req *http.Request, resp *http.Response, err error) (*http.Response, error) {
	var elapsed time.Duration
	if start, ok := o.started.LoadAndDelete(req); ok {
		elapsed = time.Since(start.(time.Time))
	}
	status := 0
	if resp != nil {
		status = resp.StatusCode
	}
	// Never log req.Header: it contains the Authorization header.
	o.logger.Printf("%s %s status=%d elapsed=%s err=%v", req.Method, req.URL.Path, status, elapsed, err)
	o.record(req.Method, status, elapsed)
	return resp, err
}

// Log, time and correlate every attempt, including each SDK retry.
func ExampleAPIClient_Use() {
	configuration := client.NewConfiguration().WithAuthToken(os.Getenv("TE_TOKEN"))
	apiClient := client.NewAPIClient(configuration)
	apiClient.Use(&attemptObserver{
		logger: log.Default(),
		record: func(method string, status int, elapsed time.Duration) {
			// Send the measurement to your metrics system.
		},
	})
	rolesAPI := (*administrative.RolesAPIService)(&apiClient.Common)

	ctx := context.WithValue(context.Background(), correlationIDKey{}, "req-123")
	roles, _, err := rolesAPI.GetRoles().ExecuteContext(ctx)
	if err != nil {
		log.Fatalf("list roles: %v", err)
	}
	fmt.Printf("received %d roles\n", len(roles.GetRoles()))
}

// Customize one call without changing the shared configuration.
func ExampleCallOptions() {
	configuration := client.NewConfiguration().WithAuthToken(os.Getenv("TE_TOKEN"))
	apiClient := client.NewAPIClient(configuration)
	rolesAPI := (*administrative.RolesAPIService)(&apiClient.Common)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	options := client.CallOptions{}.
		WithContext(ctx).
		WithHeader("X-Request-ID", "req-123").
		WithBearerToken(os.Getenv("TE_OTHER_TOKEN")).
		WithAccept("application/json")

	roles, _, err := rolesAPI.GetRoles().Options(options).Execute()
	if err != nil {
		log.Fatalf("list roles: %v", err)
	}
	fmt.Printf("received %d roles\n", len(roles.GetRoles()))
}
