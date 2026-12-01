package linodetest

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/linode/linodego"
)

// Object Storage: a test's bucket and its key are labelled with the run's tag, like everything
// else of the run, and found by label alone (they carry no tags, as VPCs). Linode refuses to
// delete a bucket that still holds objects, so a sweep empties it first with the token itself (it
// lists the objects and deletes each with a pre-signed DELETE URL): a dead run's bucket is swept
// without its key, whose secret nothing kept.

// ObjectStore is the run's bucket and the key limited to it.
type ObjectStore struct {
	Region, Label string
	// Endpoint is the bucket's own URL, https://LABEL.CLUSTER.linodeobjects.com: what an S3
	// client (JuiceFS's bucket) is given.
	Endpoint string
	// AccessKey and SecretKey are the key's pair: never logged; write them to files.
	AccessKey, SecretKey string
}

// CreateObjectStore makes the run's bucket in region, labelled with the run's tag, and a key that
// can read and write that bucket only, labelled the same. The sweep deletes both.
func (b *Bed) CreateObjectStore(ctx context.Context, t *testing.T, region string) ObjectStore {
	t.Helper()
	bk, err := b.API.CreateObjectStorageBucket(ctx, linodego.ObjectStorageBucketCreateOptions{Region: region, Label: b.Tag})
	if err != nil {
		t.Fatalf("bucket %s in %s: %v", b.Tag, region, err)
	}
	k, err := b.API.CreateObjectStorageKey(ctx, linodego.ObjectStorageKeyCreateOptions{
		Label:        b.Tag,
		BucketAccess: &[]linodego.ObjectStorageKeyBucketAccess{{Region: bk.Region, BucketName: bk.Label, Permissions: "read_write"}},
	})
	if err != nil {
		t.Fatalf("key for bucket %s: %v", bk.Label, err)
	}
	if !k.Limited {
		t.Fatalf("key %s isn't limited to the bucket", k.Label)
	}
	return ObjectStore{Region: bk.Region, Label: bk.Label, Endpoint: "https://" + bk.Hostname, AccessKey: k.AccessKey, SecretKey: k.SecretKey}
}

// Objects lists the names of the objects in bucket label of region whose names start with prefix,
// with the token (no S3 key). It asks the API itself: linodego's ListObjectStorageBucketContents
// sends its parameters as Marker, Prefix and PageSize (no url tags), which the API ignores, so a
// prefix lists everything and paging never moves on.
func (b *Bed) Objects(ctx context.Context, region, label, prefix string) ([]string, error) {
	var names []string
	marker := ""
	for pages := 0; pages < 10000; pages++ {
		page, err := b.objectPage(ctx, region, label, prefix, marker)
		if err != nil {
			return names, err
		}
		for _, o := range page.Data {
			if !strings.HasSuffix(o.Name, "/") || o.Size > 0 {
				names = append(names, o.Name)
			}
		}
		if !page.IsTruncated || page.NextMarker == nil || *page.NextMarker == "" {
			return names, nil
		}
		if *page.NextMarker == marker {
			return names, fmt.Errorf("bucket %s: the listing doesn't move past %q", label, marker)
		}
		marker = *page.NextMarker
	}
	return names, fmt.Errorf("bucket %s: more than 10000 pages", label)
}

// objectPage is one page of GET object-storage/buckets/REGION/LABEL/object-list.
func (b *Bed) objectPage(ctx context.Context, region, label, prefix, marker string) (*linodego.ObjectStorageBucketContent, error) {
	q := map[string]string{"page_size": "100"}
	if prefix != "" {
		q["prefix"] = prefix
	}
	if marker != "" {
		q["marker"] = marker
	}
	var page linodego.ObjectStorageBucketContent
	resp, err := b.API.R(ctx).SetQueryParams(q).SetResult(&page).
		Get("object-storage/buckets/" + url.PathEscape(region) + "/" + url.PathEscape(label) + "/object-list")
	if err != nil {
		return nil, fmt.Errorf("listing bucket %s: %w", label, err)
	}
	if resp.IsError() {
		return nil, fmt.Errorf("listing bucket %s: HTTP %d", label, resp.StatusCode())
	}
	return &page, nil
}

// emptyBucket deletes every object in the bucket, each with a pre-signed DELETE URL: a page at a
// time, listing the first page again after each (no paging to rely on), until none is left.
func (b *Bed) emptyBucket(ctx context.Context, region, label string) error {
	hc := &http.Client{Timeout: 30 * time.Second}
	expires := 600 // the API takes 360 to 86400 seconds
	for round := 0; round < 1000; round++ {
		page, err := b.objectPage(ctx, region, label, "", "")
		if err != nil {
			return err
		}
		if len(page.Data) == 0 {
			return nil
		}
		for _, o := range page.Data {
			n := o.Name
			u, err := b.API.CreateObjectStorageObjectURL(ctx, region, label, linodego.ObjectStorageObjectURLCreateOptions{Name: n, Method: http.MethodDelete, ExpiresIn: &expires})
			if err != nil {
				return fmt.Errorf("object %s: %w", n, err)
			}
			req, err := http.NewRequestWithContext(ctx, http.MethodDelete, u.URL, nil)
			if err != nil {
				return fmt.Errorf("object %s: a pre-signed URL that doesn't parse", n)
			}
			resp, err := hc.Do(req)
			if err != nil {
				// The URL is a credential: the error says what failed, never the URL.
				return fmt.Errorf("deleting object %s: the request failed", n)
			}
			_ = resp.Body.Close()
			if resp.StatusCode/100 != 2 {
				return fmt.Errorf("deleting object %s: HTTP %d", n, resp.StatusCode)
			}
		}
	}
	return fmt.Errorf("bucket %s: still not empty after 1000 rounds", label)
}
