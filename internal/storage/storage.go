// Package storage stores generated outputs in S3-compatible object storage
// (RustFS locally, Cloudflare R2 for the hosted demo) and signs download URLs.
package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// Config is the S3 connection.
type Config struct {
	Endpoint        string // e.g. http://localhost:9000; empty means AWS S3
	Region          string
	Bucket          string
	AccessKeyID     string
	SecretAccessKey string
}

// Client puts objects and presigns GET URLs for one bucket.
type Client struct {
	s3      *s3.Client
	presign *s3.PresignClient
	bucket  string
}

// New builds a client. It doesn't contact the server; EnsureBucket does.
func New(cfg Config) (*Client, error) {
	if cfg.Bucket == "" || cfg.AccessKeyID == "" || cfg.SecretAccessKey == "" {
		return nil, errors.New("storage: S3_BUCKET, S3_ACCESS_KEY_ID and S3_SECRET_ACCESS_KEY must be set")
	}
	client := s3.New(s3.Options{
		Region:      cfg.Region,
		Credentials: credentials.NewStaticCredentialsProvider(cfg.AccessKeyID, cfg.SecretAccessKey, ""),
		// Path-style URLs (endpoint/bucket/key) instead of bucket.endpoint/key:
		// RustFS and MinIO need it locally, and R2 accepts it.
		UsePathStyle: cfg.Endpoint != "",
		// Only send checksums when an operation requires one. Newer SDK versions
		// add them to every upload by default, which some S3-compatible stores reject.
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
	}, func(o *s3.Options) {
		if cfg.Endpoint != "" {
			o.BaseEndpoint = aws.String(cfg.Endpoint)
		}
	})
	return &Client{s3: client, presign: s3.NewPresignClient(client), bucket: cfg.Bucket}, nil
}

// EnsureBucket creates the bucket if it doesn't exist. Convenient locally,
// where a fresh RustFS volume starts empty.
func (c *Client) EnsureBucket(ctx context.Context) error {
	_, err := c.s3.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: &c.bucket})
	if err == nil {
		return nil
	}
	var notFound *types.NotFound
	if !errors.As(err, &notFound) {
		return fmt.Errorf("head bucket %s: %w", c.bucket, err)
	}
	_, err = c.s3.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: &c.bucket})
	var owned *types.BucketAlreadyOwnedByYou // another worker created it first
	if err != nil && !errors.As(err, &owned) {
		return fmt.Errorf("create bucket %s: %w", c.bucket, err)
	}
	return nil
}

// Put uploads an object. Uploading the same key again overwrites it, which is
// what makes a re-run of a job harmless.
func (c *Client) Put(ctx context.Context, key, contentType string, body io.Reader) error {
	// Over plain HTTP the SDK signs a hash of the whole body, so it needs to be
	// able to read it twice. Buffer it unless it can already seek.
	rs, ok := body.(io.ReadSeeker)
	if !ok {
		data, err := io.ReadAll(body)
		if err != nil {
			return fmt.Errorf("read output: %w", err)
		}
		rs = bytes.NewReader(data)
	}
	_, err := c.s3.PutObject(ctx, &s3.PutObjectInput{
		Bucket: &c.bucket, Key: &key, Body: rs, ContentType: &contentType,
	})
	if err != nil {
		return fmt.Errorf("put %s: %w", key, err)
	}
	return nil
}

// PresignGet returns a URL anyone can use to download key until ttl passes,
// without credentials. It's computed locally (an HMAC), with no network call.
func (c *Client) PresignGet(ctx context.Context, key string, ttl time.Duration) (string, error) {
	req, err := c.presign.PresignGetObject(ctx, &s3.GetObjectInput{Bucket: &c.bucket, Key: &key},
		s3.WithPresignExpires(ttl))
	if err != nil {
		return "", fmt.Errorf("presign %s: %w", key, err)
	}
	return req.URL, nil
}
