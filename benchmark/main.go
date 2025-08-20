package main

import (
	"context"
	"log"
	"math/rand"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/prometheus"
	smetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	semconv "go.opentelemetry.io/otel/semconv/v1.17.0"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/contrib/opentelemetry"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

var letters = []rune("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ")

func randSeq(n int) string {
	b := make([]rune, n)
	for i := range b {
		b[i] = letters[rand.Intn(len(letters))]
	}
	return string(b)
}

const (
	disableStickyExecution = true
	payloadSize            = 1024 * 10
)

func main() {
	if disableStickyExecution {
		worker.SetStickyWorkflowCacheSize(0)
	}
	taskQueue := "data-proxy"
	meterProvider := setupOtel()
	meter := meterProvider.Meter("temporal-data-proxy")
	// The client is a heavyweight object that should be created once per process.
	c, err := client.Dial(client.Options{
		HostPort: "localhost:8081",
		MetricsHandler: opentelemetry.NewMetricsHandler(
			opentelemetry.MetricsHandlerOptions{
				Meter: meter,
			},
		),
	})
	if err != nil {
		log.Fatalln("Unable to create client", err)
	}
	defer c.Close()

	go func() {
		w := worker.New(c, taskQueue, worker.Options{})

		w.RegisterWorkflow(Workflow)
		w.RegisterActivity(Activity)

		err = w.Run(worker.InterruptCh())
		if err != nil {
			log.Fatalln("Unable to start worker", err)
		}
	}()

	for range 10 {
		workflowOptions := client.StartWorkflowOptions{
			ID:               "temporal-data-proxy",
			TaskQueue:        taskQueue,
			EnableEagerStart: true,
		}

		we, err := c.ExecuteWorkflow(context.Background(), workflowOptions, Workflow, randSeq(payloadSize))
		if err != nil {
			log.Fatalln("Unable to execute workflow", err)
		}

		log.Println("Started workflow", "WorkflowID", we.GetID(), "RunID", we.GetRunID())

		// Synchronously wait for the workflow completion.
		var result string
		err = we.Get(context.Background(), &result)
		if err != nil {
			log.Fatalln("Unable get workflow result", err)
		}
		log.Println("Workflow finished")
		time.Sleep(500 * time.Millisecond) // Sleep to avoid overwhelming the server with requests
	}
}

// Workflow is a Hello World workflow definition.
func Workflow(ctx workflow.Context, name string) (string, error) {
	ao := workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
	}
	ctx = workflow.WithActivityOptions(ctx, ao)

	logger := workflow.GetLogger(ctx)

	for range 100 {
		var result string
		err := workflow.ExecuteActivity(ctx, Activity, name).Get(ctx, &result)
		if err != nil {
			logger.Error("Activity failed.", "Error", err)
			return "", err
		}
	}

	return "done", nil
}

func Activity(ctx context.Context, name string) (string, error) {
	return "Hello " + name + "!", nil
}

func setupOtel() *smetric.MeterProvider {
	// Create a Prometheus exporter
	exporter, err := prometheus.New()
	if err != nil {
		log.Fatalf("failed to create prometheus exporter: %v", err)
	}

	customBuckets := []float64{0.00001, 0.00005, 0.0001, 0.0005, 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0}
	view := smetric.NewView(
		smetric.Instrument{Name: "temporal_*"},
		smetric.Stream{Aggregation: smetric.AggregationExplicitBucketHistogram{
			Boundaries: customBuckets,
		}},
	)

	// Create a new MeterProvider with the Prometheus exporter
	meterProvider := smetric.NewMeterProvider(
		smetric.WithReader(exporter),
		smetric.WithResource(resource.NewWithAttributes(
			semconv.SchemaURL,
			semconv.ServiceName("my-go-app"),
			semconv.ServiceVersion("1.0.0"),
		)),
		smetric.WithView(view),
	)

	// Set the global MeterProvider
	otel.SetMeterProvider(meterProvider) // For global access if needed

	// Expose Prometheus metrics endpoint
	go func() {
		http.Handle("/metrics", promhttp.Handler())
		log.Println("Prometheus metrics endpoint available at :2113/metrics")
		log.Fatal(http.ListenAndServe(":2113", nil))
	}()
	return meterProvider
}
