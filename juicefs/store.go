package juicefs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
)

// Store is the few object calls the replicated driver makes on its bucket itself (JuiceFS and
// Litestream make their own): a volume's record and lease, and removing a volume's objects. S3 is
// the real one; tests use a fake.
type Store interface {
	// Get reads an object: its body and ETag; errNoObject when it isn't there.
	Get(ctx context.Context, key string) (body []byte, etag string, err error)
	// Put writes an object only if its condition holds, and answers its new ETag. ifMatch "" is
	// create-only (If-None-Match: *); otherwise the object's ETag must be ifMatch (If-Match).
	// A condition that doesn't hold is errPrecondition.
	Put(ctx context.Context, key string, body []byte, ifMatch string) (etag string, err error)
	// List is the keys under prefix, at most max of them (0: all).
	List(ctx context.Context, prefix string, max int) ([]string, error)
	// Delete removes objects; one that isn't there is no error.
	Delete(ctx context.Context, keys []string) error
}

var (
	errNoObject     = errors.New("no such object")
	errPrecondition = errors.New("precondition failed")
)

// S3 is Store on an S3-compatible bucket, path-style.
type S3 struct {
	Client *s3.Client
	Bucket string
}

// NewS3 is a Store on bucket at endpoint (https://host), signed for region with the key pair.
func NewS3(endpoint, region, bucket, accessKey, secretKey string) *S3 {
	c := s3.New(s3.Options{
		Region:       region,
		BaseEndpoint: aws.String(endpoint),
		UsePathStyle: true,
		Credentials:  credentials.NewStaticCredentialsProvider(accessKey, secretKey, ""),
		// Only the checksums S3 requires: S3-compatible stores (OVHcloud, SeaweedFS, MinIO) don't
		// all take the newer default ones.
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
	})
	return &S3{Client: c, Bucket: bucket}
}

// httpStatus is an S3 error's HTTP status, or 0.
func httpStatus(err error) int {
	var re interface{ HTTPStatusCode() int }
	if errors.As(err, &re) {
		return re.HTTPStatusCode()
	}
	var ae smithy.APIError
	if errors.As(err, &ae) {
		switch ae.ErrorCode() {
		case "PreconditionFailed":
			return http.StatusPreconditionFailed
		case "NoSuchKey", "NotFound":
			return http.StatusNotFound
		}
	}
	return 0
}

// Get implements Store.
func (s *S3) Get(ctx context.Context, key string) ([]byte, string, error) {
	o, err := s.Client.GetObject(ctx, &s3.GetObjectInput{Bucket: &s.Bucket, Key: &key})
	if err != nil {
		if httpStatus(err) == http.StatusNotFound {
			return nil, "", errNoObject
		}
		return nil, "", fmt.Errorf("s3 get %s: %w", key, err)
	}
	defer func() { _ = o.Body.Close() }()
	b, err := io.ReadAll(io.LimitReader(o.Body, 1<<20))
	if err != nil {
		return nil, "", fmt.Errorf("s3 get %s: %w", key, err)
	}
	return b, aws.ToString(o.ETag), nil
}

// Put implements Store.
func (s *S3) Put(ctx context.Context, key string, body []byte, ifMatch string) (string, error) {
	in := &s3.PutObjectInput{Bucket: &s.Bucket, Key: &key, Body: bytes.NewReader(body), ContentLength: aws.Int64(int64(len(body)))}
	if ifMatch == "" {
		in.IfNoneMatch = aws.String("*")
	} else {
		in.IfMatch = aws.String(ifMatch)
	}
	o, err := s.Client.PutObject(ctx, in)
	if err != nil {
		// 409: a create-only write racing another (S3 answers ConditionalRequestConflict); 404: an
		// If-Match write on an object that isn't there (OVHcloud answers NoSuchKey, E065).
		switch c := httpStatus(err); {
		case c == http.StatusPreconditionFailed, c == http.StatusConflict, c == http.StatusNotFound && ifMatch != "":
			return "", errPrecondition
		}
		return "", fmt.Errorf("s3 put %s: %w", key, err)
	}
	return aws.ToString(o.ETag), nil
}

// List implements Store.
func (s *S3) List(ctx context.Context, prefix string, max int) ([]string, error) {
	var keys []string
	p := s3.NewListObjectsV2Paginator(s.Client, &s3.ListObjectsV2Input{Bucket: &s.Bucket, Prefix: &prefix})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("s3 list %s: %w", prefix, err)
		}
		for _, o := range page.Contents {
			keys = append(keys, aws.ToString(o.Key))
			if max > 0 && len(keys) >= max {
				return keys, nil
			}
		}
	}
	return keys, nil
}

// Delete implements Store, 1000 keys a request.
func (s *S3) Delete(ctx context.Context, keys []string) error {
	for len(keys) > 0 {
		n := min(len(keys), 1000)
		ids := make([]types.ObjectIdentifier, 0, n)
		for _, k := range keys[:n] {
			ids = append(ids, types.ObjectIdentifier{Key: aws.String(k)})
		}
		o, err := s.Client.DeleteObjects(ctx, &s3.DeleteObjectsInput{Bucket: &s.Bucket, Delete: &types.Delete{Objects: ids, Quiet: aws.Bool(true)}})
		if err != nil {
			// Some S3-compatible stores refuse the batch call's checksum: one key at a time.
			for _, k := range keys[:n] {
				if _, err1 := s.Client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &s.Bucket, Key: aws.String(k)}); err1 != nil && httpStatus(err1) != http.StatusNotFound {
					return fmt.Errorf("s3 delete %s: %w (batch: %v)", k, err1, err)
				}
			}
			keys = keys[n:]
			continue
		}
		if len(o.Errors) > 0 {
			e := o.Errors[0]
			return fmt.Errorf("s3 delete %s: %s %s (and %d more)", aws.ToString(e.Key), aws.ToString(e.Code), aws.ToString(e.Message), len(o.Errors)-1)
		}
		keys = keys[n:]
	}
	return nil
}

var _ Store = (*S3)(nil)
