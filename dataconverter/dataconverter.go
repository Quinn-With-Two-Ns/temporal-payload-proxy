package dataconverter

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	commonpb "go.temporal.io/api/common/v1"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/golang/snappy"
	"github.com/google/uuid"
	"go.temporal.io/sdk/converter"
)

// NewDataConverter creates a new data converter that wraps the given data
// converter with snappy compression.
func NewDataConverter(underlying converter.DataConverter) converter.DataConverter {
	return converter.NewCodecDataConverter(
		underlying,
		NewCompressionPayloadCodec(),
	)
}

func NewS3PayloadCodec(
	s3client *s3.Client,
	meter metric.Meter,
	minUploadSize int64,
	maxUploadSize int64,
) converter.PayloadCodec {
	h, err := meter.Float64Histogram("s3latency", metric.WithUnit("s"), metric.WithExplicitBucketBoundaries(
		0.00001, 0.0001, 0.0005, 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
	))
	if err != nil {
		slog.Error("Failed to create histogram", "error", err)
		return nil
	}
	//bucketName := "external-payloads-test-bucket"
	bucketName := "temporal-express--usw2-az1--x-s3"
	return &S3Codec{
		MinUploadSize: minUploadSize,
		MaxUploadSize: maxUploadSize,
		Bucket:        bucketName,
		KeyPrefix:     "temporal-payloads/",
		S3client:      s3client,
		Histogram:     h,
	}
}

// S3Codec implements converter.PayloadEncoder for S3 storage.
type S3Codec struct {
	MinUploadSize int64
	MaxUploadSize int64
	Histogram     metric.Float64Histogram
	Bucket        string
	KeyPrefix     string
	S3client      *s3.Client
}

type S3Data struct {
	Bucket string
	Key    string
	Size   int64
	Digest string
}

func (e *S3Codec) Encode(payloads []*commonpb.Payload) ([]*commonpb.Payload, error) {
	result := make([]*commonpb.Payload, len(payloads))
	for i, p := range payloads {
		// Marshal proto
		origBytes, err := p.Marshal()
		if err != nil {
			return payloads, err
		}
		if int64(len(origBytes)) < e.MinUploadSize {
			// If the payload is too small or too large, we just return it as is
			result[i] = p
			continue
		} else if int64(len(origBytes)) > e.MaxUploadSize {
			// If the payload is too large, we return an error
			return payloads, fmt.Errorf("payload size %d exceeds maximum upload size %d", len(origBytes), e.MaxUploadSize)
		}
		// Upload to S3
		key := e.KeyPrefix + "payload-" + uuid.New().String()
		startTime := time.Now()
		resp, err := e.S3client.PutObject(context.TODO(), &s3.PutObjectInput{
			Bucket: &e.Bucket,
			Key:    &key,
			Body:   bytes.NewReader(origBytes),
		})
		if err != nil {
			slog.Error("Failed to upload payload to S3", "error", err)
			return payloads, fmt.Errorf("failed to upload payload to S3: %w", err)
		}
		duration := time.Since(startTime)
		e.Histogram.Record(context.TODO(), duration.Seconds(), metric.WithAttributes(
			attribute.String("method", "put"),
			attribute.String("bucketName", e.Bucket),
		))
		// Create S3 data
		s3Data := &S3Data{
			Bucket: e.Bucket,
			Key:    key,
			Size:   int64(len(origBytes)),
			// TODO: Handle other checksums if needed
			Digest: "crc32/" + *resp.ChecksumCRC32,
		}
		// Marshal S3 data to json
		jsonData, err := json.Marshal(s3Data)
		if err != nil {
			slog.Error("Failed to marshal S3 data", "error", err)
			return payloads, fmt.Errorf("failed to marshal S3 data: %w", err)
		}

		// Create payload with S3 reference
		// sourceEncoding := payloads[i].Metadata[converter.MetadataEncoding]
		result[i] = &commonpb.Payload{
			Data: jsonData,
			Metadata: map[string][]byte{
				converter.MetadataEncoding: []byte("json/plain"),
				"remoteCodecType":          []byte("remote/s3"),
			},
		}
	}

	return result, nil
}

func (e *S3Codec) Decode(payloads []*commonpb.Payload) ([]*commonpb.Payload, error) {
	result := make([]*commonpb.Payload, len(payloads))
	for i, p := range payloads {
		// Only if it's our encoding
		if string(p.Metadata["remoteCodecType"]) != "remote/s3" {
			result[i] = p
			continue
		}
		// Download from S3
		var s3Data S3Data
		if err := json.Unmarshal(p.Data, &s3Data); err != nil {
			return payloads, fmt.Errorf("failed to unmarshal S3 data: %w", err)
		}
		bucket := s3Data.Bucket
		key := s3Data.Key
		startTime := time.Now()
		resp, err := e.S3client.GetObject(context.TODO(), &s3.GetObjectInput{
			Bucket: &bucket,
			Key:    &key,
		})
		if err != nil {
			return payloads, fmt.Errorf("failed to download payload from S3: %w", err)
		}
		duration := time.Since(startTime)
		e.Histogram.Record(context.TODO(), duration.Seconds(), metric.WithAttributes(
			attribute.String("method", "get"),
			attribute.String("bucketName", e.Bucket),
		))
		defer resp.Body.Close()
		// Read the body
		buf := new(bytes.Buffer)
		if _, err := buf.ReadFrom(resp.Body); err != nil {
			return payloads, fmt.Errorf("failed to read payload body: %w", err)
		}
		// Unmarshal proto
		result[i] = &commonpb.Payload{}
		if err := result[i].Unmarshal(buf.Bytes()); err != nil {
			return payloads, fmt.Errorf("failed to unmarshal payload: %w", err)
		}
	}

	return result, nil
}

func NewCompressionPayloadCodec() converter.PayloadCodec {
	return &CompressionCodec{}
}

// CompressionCodec implements converter.PayloadEncoder for snappy compression.
type CompressionCodec struct{}

// Encode implements converter.PayloadCodec.Encode.
func (e *CompressionCodec) Encode(payloads []*commonpb.Payload) ([]*commonpb.Payload, error) {
	result := make([]*commonpb.Payload, len(payloads))
	for i, p := range payloads {
		// Marshal proto
		origBytes, err := p.Marshal()
		if err != nil {
			return payloads, err
		}
		// Compress
		b := snappy.Encode(nil, origBytes)
		result[i] = &commonpb.Payload{
			Metadata: map[string][]byte{converter.MetadataEncoding: []byte("binary/snappy")},
			Data:     b,
		}
	}

	return result, nil
}

// Decode implements converter.PayloadCodec.Decode.
func (*CompressionCodec) Decode(payloads []*commonpb.Payload) ([]*commonpb.Payload, error) {
	result := make([]*commonpb.Payload, len(payloads))
	for i, p := range payloads {
		// Only if it's our encoding
		if string(p.Metadata[converter.MetadataEncoding]) != "binary/snappy" {
			result[i] = p
			continue
		}
		// Uncompress
		b, err := snappy.Decode(nil, p.Data)
		if err != nil {
			return payloads, err
		}
		// Unmarshal proto
		result[i] = &commonpb.Payload{}
		err = result[i].Unmarshal(b)
		if err != nil {
			return payloads, err
		}
	}

	return result, nil
}
