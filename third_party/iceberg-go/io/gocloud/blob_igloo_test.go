// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

// Igloo's addition to iceberg-go; see IGLOO_PATCHES.md.

package gocloud

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"

	icebergio "github.com/apache/iceberg-go/io"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"gocloud.dev/blob/memblob"
	"gocloud.dev/blob/s3blob"
)

// walked lists the files of a walk from root.
func walked(t *testing.T, bfs *blobFileIO, root string) ([]string, error) {
	t.Helper()
	var got []string
	err := bfs.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() {
			got = append(got, p)
		}
		if len(got) > 1000 {
			t.Fatalf("a walk that does not end: %q", got[:5])
		}

		return nil
	})
	slices.Sort(got)

	return got, err
}

// TestWalkDirRootIsAlsoABlob checks that a walk from a directory that is also a blob
// of no length, as on an Azure account with a hierarchical namespace, lists what is
// under it, and that a walk from a file or from nothing still does what it did.
func TestWalkDirRootIsAlsoABlob(t *testing.T) {
	ctx := context.Background()
	b := memblob.OpenBucket(nil)
	defer b.Close() //nolint:errcheck
	for key, data := range map[string]string{"w/t": "", "w/t/data/a.parquet": "a", "w/t/metadata/m.json": "m", "w/file": "f", "w/t2/other": "o"} {
		if err := b.WriteAll(ctx, key, []byte(data), nil); err != nil {
			t.Fatal(err)
		}
	}
	bfs := &blobFileIO{Bucket: b, ctx: ctx}
	got, err := walked(t, bfs, "abfss://c@acct.host/w/t")
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"abfss://c@acct.host/w/t/data/a.parquet", "abfss://c@acct.host/w/t/metadata/m.json"}; !slices.Equal(got, want) {
		t.Errorf("listed %q, want %q", got, want)
	}
	if got, err := walked(t, bfs, "abfss://c@acct.host/w/file"); err != nil || !slices.Equal(got, []string{"abfss://c@acct.host/w/file"}) {
		t.Errorf("a file: %q, %v", got, err)
	}
	if got, err := walked(t, bfs, "abfss://c@acct.host/w/none"); !errors.Is(err, fs.ErrNotExist) || len(got) != 0 {
		t.Errorf("nothing: %q, %v", got, err)
	}
}

// TestWalkDirDotSegment checks that a key with a .. segment, which a store allows and
// a worker could write, ends the walk and is listed as it is: a walk by directories
// comes back to where it was until the stack runs out.
func TestWalkDirDotSegment(t *testing.T) {
	ctx := context.Background()
	b := memblob.OpenBucket(nil)
	defer b.Close() //nolint:errcheck
	for _, key := range []string{"w/t/data/d/f/a.parquet", "w/t/data/d/f/../evil.parquet", "w/t/data//double.parquet"} {
		if err := b.WriteAll(ctx, key, []byte("x"), nil); err != nil {
			t.Fatal(err)
		}
	}
	bfs := &blobFileIO{Bucket: b, ctx: ctx}
	got, err := walked(t, bfs, "s3://b/w/t")
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"s3://b/w/t/data//double.parquet", "s3://b/w/t/data/d/f/../evil.parquet", "s3://b/w/t/data/d/f/a.parquet"}
	if !slices.Equal(got, want) {
		t.Errorf("listed %q, want %q", got, want)
	}
	for key, dot := range map[string]bool{"a/../b": true, "../b": true, "a/..": false, "a/b..": false, "a/..b/c": false, "a/b": false} {
		if hasDotSegment(key) != dot {
			t.Errorf("%s: %v", key, !dot)
		}
	}
}

// TestWalkDirStops checks that a function that asks to stop stops it.
func TestWalkDirStops(t *testing.T) {
	ctx := context.Background()
	b := memblob.OpenBucket(nil)
	defer b.Close() //nolint:errcheck
	for _, key := range []string{"w/a", "w/b", "w/c"} {
		if err := b.WriteAll(ctx, key, []byte("x"), nil); err != nil {
			t.Fatal(err)
		}
	}
	bfs := &blobFileIO{Bucket: b, ctx: ctx}
	n := 0
	if err := bfs.WalkDir("s3://b/w", func(string, fs.DirEntry, error) error {
		n++

		return fs.SkipAll
	}); err != nil || n != 1 {
		t.Errorf("%d calls, %v", n, err)
	}
}

// TestCreateContext checks that a file whose context is canceled before it is closed
// leaves the one that was there, and that one closed first takes its place.
func TestCreateContext(t *testing.T) {
	b := memblob.OpenBucket(nil)
	defer b.Close() //nolint:errcheck
	bfs := &blobFileIO{Bucket: b, keyExtractor: defaultKeyExtractor("b"), ctx: context.Background()}
	for _, write := range []struct {
		data, want string
		cancel     bool
	}{{"whole", "whole", false}, {"part", "whole", true}, {"next", "next", false}} {
		ctx, cancel := context.WithCancel(context.Background())
		w, err := bfs.CreateContext(ctx, "s3://b/w/file")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write([]byte(write.data)); err != nil {
			t.Fatal(err)
		}
		if write.cancel {
			cancel()
		}
		if err := w.Close(); (err != nil) != write.cancel {
			t.Errorf("close of %q: %v", write.data, err)
		}
		cancel()
		if got, err := b.ReadAll(context.Background(), "w/file"); err != nil || string(got) != write.want {
			t.Errorf("after %q the file holds %q, %v; want %q", write.data, got, err, write.want)
		}
	}
}

// TestCanceledUploadIsAborted checks that a file large enough to upload in parts, given
// up by its context, has its upload aborted: the request went by the same context, so
// the store never got it and kept the parts.
func TestCanceledUploadIsAborted(t *testing.T) {
	var parts, aborts, completes atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		switch q := r.URL.Query(); {
		case r.Method == http.MethodPost && q.Has("uploads"):
			_, _ = io.WriteString(w, "<InitiateMultipartUploadResult><UploadId>id</UploadId></InitiateMultipartUploadResult>")
		case r.Method == http.MethodPut && q.Has("partNumber"):
			parts.Add(1)
			w.Header().Set("ETag", `"part"`)
		case r.Method == http.MethodDelete && q.Get("uploadId") == "id":
			aborts.Add(1)
			w.WriteHeader(http.StatusNoContent)
		default:
			completes.Add(1)
		}
	}))
	defer srv.Close()
	bfs, err := icebergio.LoadFS(context.Background(), map[string]string{
		icebergio.S3EndpointURL: srv.URL, icebergio.S3Region: "us-east-1", icebergio.S3AccessKeyID: "k", icebergio.S3SecretAccessKey: "s",
	}, "s3://b/w")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, err := bfs.(*blobFileIO).CreateContext(ctx, "s3://b/w/file")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(make([]byte, 40<<20)); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := w.Close(); err == nil {
		t.Error("a canceled file closed without an error")
	}
	if parts.Load() == 0 || aborts.Load() != 1 || completes.Load() != 0 {
		t.Errorf("%d parts, %d aborts, %d other requests; want parts and one abort", parts.Load(), aborts.Load(), completes.Load())
	}
}

// TestDeleteFilesDotSegmentErrorDoesNotFallThrough checks that when removeLiteral
// fails on a key with a .. segment (either because the store returned an error or
// because the path could not be parsed), DeleteFiles records the error and does
// not fall through to gocloud's Delete (which escapes ".." to a different key and
// would silently report NotFound as a successful deletion).
func TestDeleteFilesDotSegmentErrorDoesNotFallThrough(t *testing.T) {
	ctx := context.Background()

	// Case 1: S3 DeleteObject fails (done == true, err != nil) on the literal
	// "../" key. If DeleteFiles fell through to bfs.Delete, gocloud would send a
	// second DELETE for the escaped key, get 404 NotFound, and report false success.
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := requests.Add(1)
		if n == 1 {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`<Error><Code>AccessDenied</Code><Message>denied</Message></Error>`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	client := s3.New(s3.Options{
		Region:           "us-east-1",
		BaseEndpoint:     aws.String(srv.URL),
		UsePathStyle:     true,
		Credentials:      credentials.NewStaticCredentialsProvider("k", "s", ""),
		RetryMaxAttempts: 1,
	})
	bucket, err := s3blob.OpenBucketV2(ctx, client, "b", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer bucket.Close() //nolint:errcheck

	bfs := &blobFileIO{Bucket: bucket, keyExtractor: defaultKeyExtractor("b"), ctx: ctx}
	target := "s3://b/w/t/data/d/../evil.parquet"
	deleted, err := bfs.DeleteFiles(ctx, []string{target})
	if err == nil {
		t.Fatalf("DeleteFiles succeeded on failing removeLiteral (deleted=%v), want error", deleted)
	}
	if len(deleted) != 0 {
		t.Fatalf("DeleteFiles reported deleted=%v on error, want none", deleted)
	}
	if got := requests.Load(); got != 1 {
		t.Fatalf("DeleteFiles sent %d requests, want 1 (must not fall through to bfs.Delete)", got)
	}

	// Case 2: invalid URL with "../" (done == false, err != nil) must also return
	// an error rather than falling through to memblob Delete.
	mem := memblob.OpenBucket(nil)
	defer mem.Close() //nolint:errcheck
	mbfs := &blobFileIO{Bucket: mem, keyExtractor: defaultKeyExtractor("b"), ctx: ctx}
	bad := "s3://b/a/../evil\x7f"
	deleted, err = mbfs.DeleteFiles(ctx, []string{bad})
	if err == nil {
		t.Fatalf("DeleteFiles succeeded on invalid URL (deleted=%v), want error", deleted)
	}
	if len(deleted) != 0 {
		t.Fatalf("DeleteFiles reported deleted=%v on invalid URL, want none", deleted)
	}
}
