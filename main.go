package main

import (
	"context"
	"flag"
	"log"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"temporal-data-proxy/dataconverter"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/prometheus"
	"go.opentelemetry.io/otel/metric"
	smetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	semconv "go.opentelemetry.io/otel/semconv/v1.17.0"
	commonpb "go.temporal.io/api/common/v1"

	"go.temporal.io/api/enums/v1"

	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/logging"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var minUploadSize = 1024             // 1KB
var maxUploadSize = 1024 * 1024 * 10 // 10MB
var portFlag int
var upstreamFlag string

func init() {
	flag.IntVar(&portFlag, "port", 8081, "Port to listen on")
	flag.StringVar(&upstreamFlag, "upstream", ":7233", "Upstream Temporal Server Endpoint")
}

func newEagerWorkflowStartClientInterceptor() grpc.UnaryClientInterceptor {
	return func(
		ctx context.Context,
		method string,
		req, reply interface{},
		cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker,
		opts ...grpc.CallOption,
	) error {
		// Check if we are starting a workflow execution, if we are we check if it is eager
		// and then we can transparently rehydrate the input payload to the workflow task
		if method != "/temporal.api.workflowservice.v1.WorkflowService/StartWorkflowExecution" {
			return invoker(ctx, method, req, reply, cc, opts...)
		}
		slog.Debug("Eager execution detected", "method", method)
		startWorkflowRequest := req.(*workflowservice.StartWorkflowExecutionRequest)
		if !startWorkflowRequest.RequestEagerExecution {
			// If the request is not eager, we can just return
			slog.Debug("Eager execution not requested, proceeding normally")
			return invoker(ctx, method, req, reply, cc, opts...)
		}
		workflowInput := startWorkflowRequest.GetInput()
		err := invoker(ctx, method, req, reply, cc, opts...)
		if err != nil {
			return err
		}
		startWorkflowResponse := reply.(*workflowservice.StartWorkflowExecutionResponse)
		if startWorkflowResponse.EagerWorkflowTask == nil {
			// If there is no eager workflow task, we can return early
			slog.Debug("No eager workflow task in response, proceeding normally")
			return nil
		}
		workflowTask := startWorkflowResponse.EagerWorkflowTask
		// Rehydrate the input payloads using the original workflow input
		if (len(workflowTask.GetHistory().GetEvents()) > 0) &&
			(workflowTask.GetHistory().GetEvents()[0].GetEventType() == enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED) {
			workflowExecutionStartedEventAttributes := workflowTask.GetHistory().GetEvents()[0].GetWorkflowExecutionStartedEventAttributes()
			slog.Debug("Rehydrating workflow input for eager execution")
			workflowExecutionStartedEventAttributes.Input = workflowInput
		} else {
			slog.Warn("Unexpected workflow task history, no rehydration performed")
		}
		return nil
	}
}

type key struct{}

var activityInputsKey key

func newEagerActivityClientInterceptor() grpc.UnaryClientInterceptor {
	return func(
		ctx context.Context,
		method string,
		req, reply interface{},
		cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker,
		opts ...grpc.CallOption,
	) error {
		if method != "/temporal.api.workflowservice.v1.WorkflowService/RespondWorkflowTaskCompleted" {
			return invoker(ctx, method, req, reply, cc, opts...)
		}

		activityInput := make(map[string][]*commonpb.Payload)
		respondWorkflowTaskRequest := req.(*workflowservice.RespondWorkflowTaskCompletedRequest)
		for _, command := range respondWorkflowTaskRequest.GetCommands() {
			if command.GetCommandType() == enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK {
				activityTask := command.GetScheduleActivityTaskCommandAttributes()
				if activityTask.RequestEagerExecution {
					slog.Debug("Activity task requests eager execution", "activityId", activityTask.GetActivityId())
					activityInput[activityTask.GetActivityId()] = activityTask.GetInput().GetPayloads()
				} else {
					slog.Debug("Activity task does not request eager execution, skipping rehydration", "activityId", activityTask.GetActivityId())
				}
			}
		}
		if len(activityInput) != 0 {
			slog.Debug("Storing activity inputs in context for rehydration")
			ctx = context.WithValue(ctx, activityInputsKey, activityInput)
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

type otherKey struct{}

var rootTimeKey otherKey

func newEagerActivityRehydrateClientInterceptor() grpc.UnaryClientInterceptor {
	return func(
		ctx context.Context,
		method string,
		req, reply interface{},
		cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker,
		opts ...grpc.CallOption,
	) error {
		err := invoker(ctx, method, req, reply, cc, opts...)
		if err != nil {
			return err
		}
		if method != "/temporal.api.workflowservice.v1.WorkflowService/RespondWorkflowTaskCompleted" {
			return nil
		}

		if ctx.Value(activityInputsKey) == nil || len(ctx.Value(activityInputsKey).(map[string][]*commonpb.Payload)) == 0 {
			return nil
		}
		activityInput := ctx.Value(activityInputsKey).(map[string][]*commonpb.Payload)

		respondWorkflowTaskResponse := reply.(*workflowservice.RespondWorkflowTaskCompletedResponse)
		for _, at := range respondWorkflowTaskResponse.GetActivityTasks() {
			slog.Debug("Processing activity task for eager execution", "activityId", at.GetActivityId())
			if payloads, ok := activityInput[at.GetActivityId()]; ok {
				slog.Debug("Rehydrating activity input for eager execution", "activityId", at.GetActivityId())
				at.Input = &commonpb.Payloads{
					// Rehydrate the input payloads for the activity task
					Payloads: payloads,
				}
			}
		}
		return nil
	}
}

func newProxyOverheadInterceptor(meter metric.Meter) grpc.UnaryClientInterceptor {
	h, err := meter.Float64Histogram("proxy_overhead", metric.WithUnit("s"), metric.WithExplicitBucketBoundaries(
		0.001, 0.01, 0.1, 0.2, 0.5, 1.0, 2.0, 5.0, 8.0, 10.0,
	))
	if err != nil {
		return nil
	}
	return func(
		ctx context.Context,
		method string,
		req, reply interface{},
		cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker,
		opts ...grpc.CallOption,
	) error {
		var rootTime time.Duration
		ctx = context.WithValue(ctx, rootTimeKey, &rootTime)
		startTime := time.Now()
		err := invoker(ctx, method, req, reply, cc, opts...)
		endTime := time.Now()
		if err != nil {
			return err
		}
		if rootTime == 0 {
			slog.Warn("Root time not set in context, using default duration", "method", method)
		}
		duration := endTime.Sub(startTime) - rootTime
		h.Record(ctx, duration.Seconds(), metric.WithAttributes(
			attribute.String("method", method),
		))
		return nil
	}
}

func newProxyTerminalOverheadInterceptor() grpc.UnaryClientInterceptor {
	return func(
		ctx context.Context,
		method string,
		req, reply interface{},
		cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker,
		opts ...grpc.CallOption,
	) error {
		startTime := time.Now()
		err := invoker(ctx, method, req, reply, cc, opts...)
		endTime := time.Now()
		if err != nil {
			return err
		}
		*ctx.Value(rootTimeKey).(*time.Duration) = endTime.Sub(startTime)
		return nil
	}
}

func setupOtel() *smetric.MeterProvider {
	// Create a Prometheus exporter
	exporter, err := prometheus.New()
	if err != nil {
		log.Fatalf("failed to create prometheus exporter: %v", err)
	}

	// Create a new MeterProvider with the Prometheus exporter
	meterProvider := smetric.NewMeterProvider(
		smetric.WithReader(exporter),
		smetric.WithResource(resource.NewWithAttributes(
			semconv.SchemaURL,
			semconv.ServiceName("my-go-app"),
			semconv.ServiceVersion("1.0.0"),
		)),
	)

	// Set the global MeterProvider
	otel.SetMeterProvider(meterProvider) // For global access if needed

	// Expose Prometheus metrics endpoint
	go func() {
		http.Handle("/metrics", promhttp.Handler())
		log.Println("Prometheus metrics endpoint available at :2112/metrics")
		log.Fatal(http.ListenAndServe(":2112", nil))
	}()
	return meterProvider
}

// InterceptorLogger adapts slog logger to interceptor logger.
// This code is simple enough to be copied and not imported.
func InterceptorLogger(l *slog.Logger) logging.Logger {
	return logging.LoggerFunc(func(ctx context.Context, lvl logging.Level, msg string, fields ...any) {
		l.Log(ctx, slog.Level(lvl), msg, fields...)
	})
}

func main() {
	flag.Parse()
	meterProvider := setupOtel()
	meter := meterProvider.Meter("temporal-data-proxy")

	// Load the Shared AWS Configuration (~/.aws/config)
	cfg, err := config.LoadDefaultConfig(context.TODO(),
		config.WithSharedConfigProfile("personal"),
		config.WithRegion("us-west-2"),
	)
	if err != nil {
		log.Fatal("unable to load AWS config")
		return
	}

	// Create an Amazon S3 service client
	s3Client := s3.NewFromConfig(cfg)

	dataConverterInterceptor, err := converter.NewPayloadCodecGRPCClientInterceptor(
		converter.PayloadCodecGRPCClientInterceptorOptions{
			Codecs: []converter.PayloadCodec{
				dataconverter.NewS3PayloadCodec(
					s3Client,
					meter,
					int64(minUploadSize),
					int64(maxUploadSize),
				),
				dataconverter.NewCompressionPayloadCodec(),
			},
		},
	)
	if err != nil {
		log.Fatal("unable to create client interceptor")
	}

	// opts := []logging.Option{
	// 	logging.WithLogOnEvents(logging.StartCall, logging.FinishCall),
	// 	// Add any other option (check functions starting with logging.With).
	// }
	// logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	grpcClient, err := grpc.NewClient(
		upstreamFlag,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainUnaryInterceptor(
			//logging.UnaryClientInterceptor(InterceptorLogger(logger), opts...),
			newProxyOverheadInterceptor(meter),
			newEagerActivityClientInterceptor(),
			dataConverterInterceptor,
			newEagerActivityRehydrateClientInterceptor(),
			newProxyTerminalOverheadInterceptor(),
		),
	)
	defer func() { _ = grpcClient.Close() }()

	workflowClient := workflowservice.NewWorkflowServiceClient(grpcClient)

	if err != nil {
		log.Fatal("unable to create client")
	}

	serverInterceptors := []grpc.UnaryServerInterceptor{}

	listener, err := net.Listen("tcp", ":"+strconv.Itoa(portFlag))
	if err != nil {
		log.Fatal("unable to create listener")
	}

	server := grpc.NewServer(grpc.ChainUnaryInterceptor(serverInterceptors...))
	handler, err := client.NewWorkflowServiceProxyServer(
		client.WorkflowServiceProxyOptions{Client: workflowClient},
	)
	if err != nil {
		log.Fatal("unable to create service proxy")
	}

	workflowservice.RegisterWorkflowServiceServer(server, handler)

	err = server.Serve(listener)
	if err != nil {
		log.Fatal("unable to serve")
	}
}
