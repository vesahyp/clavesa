package cli

import (
	"context"
	"errors"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/ecr"
	ecrtypes "github.com/aws/aws-sdk-go-v2/service/ecr/types"
	"github.com/aws/aws-sdk-go-v2/service/ecs"
	ecstypes "github.com/aws/aws-sdk-go-v2/service/ecs/types"
	"github.com/aws/aws-sdk-go-v2/service/lambda"
	lambdatypes "github.com/aws/aws-sdk-go-v2/service/lambda/types"
)

const testRepoURL = "123456789012.dkr.ecr.us-east-2.amazonaws.com/clavesa-ws/transform-runner"

func day(n int) time.Time { return time.Date(2026, 11, n, 12, 0, 0, 0, time.UTC) }

// The case that rules out a count-based lifecycle policy (GH #114): an old
// untagged image that pipelines still run on, with newer images pushed
// after it, is kept; so are the newest 3; everything else goes.
func TestImagesToPruneKeepsInUseAndNewest(t *testing.T) {
	var images []runnerImage
	for i := 1; i <= 8; i++ {
		images = append(images, runnerImage{Digest: "sha256:" + string(rune('a'+i-1)), Pushed: day(i)})
	}
	inUse := map[string]bool{"sha256:b": true, "sha256:z-other-repo": true}
	got := imagesToPrune(images, inUse, 3)
	want := []string{"sha256:a", "sha256:c", "sha256:d", "sha256:e"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("imagesToPrune = %v, want %v", got, want)
	}
}

// An image index, its platform manifest and its attestation are one image:
// they count once toward the newest, and keeping any part keeps all.
func TestImagesToPruneImageIndex(t *testing.T) {
	images := []runnerImage{
		{Digest: "sha256:old", Pushed: day(1)},
		{Digest: "sha256:idx", Pushed: day(2), Children: []string{"sha256:img", "sha256:att"}},
		{Digest: "sha256:img", Pushed: day(2)},
		{Digest: "sha256:att", Pushed: day(2)},
		{Digest: "sha256:old2", Pushed: day(1)},
	}
	// Newest 1 is the index: its children stay too.
	if got, want := imagesToPrune(images, nil, 1), []string{"sha256:old", "sha256:old2"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("newest=1: %v, want %v", got, want)
	}
	// A Lambda pinned to the platform manifest keeps its index.
	if got, want := imagesToPrune(images, map[string]bool{"sha256:img": true}, 0), []string{"sha256:old", "sha256:old2"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("in use child: %v, want %v", got, want)
	}
	if got := imagesToPrune(images, nil, 0); len(got) != 5 {
		t.Fatalf("keep 0, none in use: %v, want all 5", got)
	}
}

func TestDigestOfRef(t *testing.T) {
	tags := map[string]string{"latest": "sha256:l", "v2.29.0": "sha256:v"}
	cases := []struct{ ref, want string }{
		{testRepoURL + "@sha256:abc", "sha256:abc"},
		{testRepoURL + ":v2.29.0", "sha256:v"},
		{testRepoURL, "sha256:l"},
		{testRepoURL + ":gone", ""},
		{"123456789012.dkr.ecr.us-east-2.amazonaws.com/clavesa-other/transform-runner@sha256:abc", ""},
		{testRepoURL + "-x@sha256:abc", ""},
		{"public.ecr.aws/lambda/python:3.12", ""},
	}
	for _, c := range cases {
		if got := digestOfRef(c.ref, testRepoURL, tags); got != c.want {
			t.Errorf("digestOfRef(%q) = %q, want %q", c.ref, got, c.want)
		}
	}
}

type fakeECR struct {
	images  []ecrtypes.ImageDetail
	deleted []string
}

func (f *fakeECR) DescribeImages(_ context.Context, _ *ecr.DescribeImagesInput, _ ...func(*ecr.Options)) (*ecr.DescribeImagesOutput, error) {
	return &ecr.DescribeImagesOutput{ImageDetails: f.images}, nil
}
func (f *fakeECR) BatchGetImage(_ context.Context, _ *ecr.BatchGetImageInput, _ ...func(*ecr.Options)) (*ecr.BatchGetImageOutput, error) {
	return nil, errors.New("no index in this test")
}
func (f *fakeECR) BatchDeleteImage(_ context.Context, in *ecr.BatchDeleteImageInput, _ ...func(*ecr.Options)) (*ecr.BatchDeleteImageOutput, error) {
	for _, id := range in.ImageIds {
		f.deleted = append(f.deleted, aws.ToString(id.ImageDigest))
	}
	return &ecr.BatchDeleteImageOutput{ImageIds: in.ImageIds}, nil
}

type fakeLambda struct {
	images  map[string]string // function name -> image
	listErr error
}

func (f *fakeLambda) ListFunctions(_ context.Context, _ *lambda.ListFunctionsInput, _ ...func(*lambda.Options)) (*lambda.ListFunctionsOutput, error) {
	if f.listErr != nil {
		return nil, f.listErr
	}
	out := &lambda.ListFunctionsOutput{Functions: []lambdatypes.FunctionConfiguration{
		{FunctionName: aws.String("zip-fn"), PackageType: lambdatypes.PackageTypeZip},
	}}
	for n := range f.images {
		out.Functions = append(out.Functions, lambdatypes.FunctionConfiguration{FunctionName: aws.String(n), PackageType: lambdatypes.PackageTypeImage})
	}
	return out, nil
}
func (f *fakeLambda) ListVersionsByFunction(_ context.Context, _ *lambda.ListVersionsByFunctionInput, _ ...func(*lambda.Options)) (*lambda.ListVersionsByFunctionOutput, error) {
	return &lambda.ListVersionsByFunctionOutput{Versions: []lambdatypes.FunctionConfiguration{{Version: aws.String("$LATEST")}}}, nil
}
func (f *fakeLambda) GetFunction(_ context.Context, in *lambda.GetFunctionInput, _ ...func(*lambda.Options)) (*lambda.GetFunctionOutput, error) {
	img := f.images[aws.ToString(in.FunctionName)]
	return &lambda.GetFunctionOutput{Code: &lambdatypes.FunctionCodeLocation{ImageUri: aws.String(img), ResolvedImageUri: aws.String(img)}}, nil
}

type fakeECS struct{ image string }

func (f *fakeECS) ListTaskDefinitions(_ context.Context, _ *ecs.ListTaskDefinitionsInput, _ ...func(*ecs.Options)) (*ecs.ListTaskDefinitionsOutput, error) {
	return &ecs.ListTaskDefinitionsOutput{TaskDefinitionArns: []string{"arn:td:1"}}, nil
}
func (f *fakeECS) DescribeTaskDefinition(_ context.Context, _ *ecs.DescribeTaskDefinitionInput, _ ...func(*ecs.Options)) (*ecs.DescribeTaskDefinitionOutput, error) {
	return &ecs.DescribeTaskDefinitionOutput{TaskDefinition: &ecstypes.TaskDefinition{
		ContainerDefinitions: []ecstypes.ContainerDefinition{{Image: aws.String(f.image)}},
	}}, nil
}

func fakeRepoImages(n int) []ecrtypes.ImageDetail {
	var out []ecrtypes.ImageDetail
	for i := 1; i <= n; i++ {
		d := day(i)
		out = append(out, ecrtypes.ImageDetail{
			ImageDigest:            aws.String("sha256:" + string(rune('a'+i-1))),
			ImagePushedAt:          &d,
			ImageSizeInBytes:       aws.Int64(1_000_000_000),
			ImageManifestMediaType: aws.String("application/vnd.oci.image.manifest.v1+json"),
		})
	}
	out[n-1].ImageTags = []string{"latest", "v2.29.0"}
	return out
}

func TestPruneRunnerImagesDeletesUnused(t *testing.T) {
	e := &fakeECR{images: fakeRepoImages(8)}
	l := &fakeLambda{images: map[string]string{
		"runner":      testRepoURL + "@sha256:a",
		"runs-writer": testRepoURL + "@sha256:a",
		"other-ws":    "123456789012.dkr.ecr.us-east-2.amazonaws.com/clavesa-other/transform-runner@sha256:c",
	}}
	s := &fakeECS{image: testRepoURL + "@sha256:c"}
	n, size, err := pruneRunnerImages(context.Background(), e, l, s, testRepoURL)
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(e.deleted)
	if want := []string{"sha256:b", "sha256:d", "sha256:e"}; !reflect.DeepEqual(e.deleted, want) {
		t.Fatalf("deleted %v, want %v", e.deleted, want)
	}
	if n != 3 || size != 3_000_000_000 {
		t.Fatalf("n=%d size=%d, want 3 and 3e9", n, size)
	}
}

// A read that fails leaves the in-use set incomplete: nothing is deleted.
func TestPruneRunnerImagesDeletesNothingOnReadError(t *testing.T) {
	e := &fakeECR{images: fakeRepoImages(8)}
	l := &fakeLambda{listErr: errors.New("AccessDenied")}
	_, _, err := pruneRunnerImages(context.Background(), e, l, &fakeECS{}, testRepoURL)
	if err == nil {
		t.Fatal("want an error")
	}
	if len(e.deleted) != 0 {
		t.Fatalf("deleted %v after a failed read", e.deleted)
	}
}
