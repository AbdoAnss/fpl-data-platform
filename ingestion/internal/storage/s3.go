// Package storage holds the S3 operations used to write Bronze snapshots.
package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

type S3 struct {
	client *s3.Client
	bucket string
}

func NewS3(ctx context.Context, bucket, endpoint string) (S3, error) {
	if bucket == "" {
		return S3{}, errors.New("FPL_S3_BUCKET is required")
	}
	config, err := awsconfig.LoadDefaultConfig(ctx)
	if err != nil {
		return S3{}, fmt.Errorf("load AWS configuration: %w", err)
	}
	if config.Region == "" {
		config.Region = "us-east-1"
	}
	client := s3.NewFromConfig(config, func(options *s3.Options) {
		if endpoint != "" {
			options.BaseEndpoint = aws.String(endpoint)
			options.UsePathStyle = true
		}
	})
	return S3{client: client, bucket: bucket}, nil
}

// Exists lets a retry skip the request to FPL if the snapshot is already stored.
func (s S3) Exists(ctx context.Context, key string) (bool, error) {
	_, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
	})
	if hasStatus(err, http.StatusNotFound) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("check Bronze object: %w", err)
	}
	return true, nil
}

// CreateIfMissing commits the body and metadata in one request. The store
// checks the condition atomically even if two jobs both saw a missing key.
func (s S3) CreateIfMissing(ctx context.Context, key string, body []byte, metadata map[string]string) (bool, error) {
	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:      aws.String(s.bucket),
		Key:         aws.String(key),
		Body:        bytes.NewReader(body),
		ContentType: aws.String("application/json"),
		IfNoneMatch: aws.String("*"),
		Metadata:    metadata,
	})
	if hasStatus(err, http.StatusPreconditionFailed) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("write Bronze object: %w", err)
	}
	return true, nil
}

func hasStatus(err error, status int) bool {
	var response *smithyhttp.ResponseError
	return errors.As(err, &response) && response.HTTPStatusCode() == status
}
