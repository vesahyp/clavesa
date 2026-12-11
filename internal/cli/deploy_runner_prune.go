package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/ecr"
	ecrtypes "github.com/aws/aws-sdk-go-v2/service/ecr/types"
	"github.com/aws/aws-sdk-go-v2/service/ecs"
	ecstypes "github.com/aws/aws-sdk-go-v2/service/ecs/types"
	"github.com/aws/aws-sdk-go-v2/service/lambda"
	lambdatypes "github.com/aws/aws-sdk-go-v2/service/lambda/types"
)

// runnerKeepNewest is how many of the newest runner images a workspace
// deploy keeps besides the ones in use, so the next pipeline deploy (which
// pins :latest) and a rollback have a base.
const runnerKeepNewest = 3

// Every workspace deploy pushes a runner image of about 1.7 GB, and
// nothing deleted the old ones (GH #114). A count-based ECR lifecycle
// policy is not safe here: each pipeline deploy pins its Lambda or task
// definition to the digest :latest had at that moment, and a pipeline that
// is not redeployed stays on that digest after it is untagged. So the
// deploy deletes only what no Lambda or ACTIVE task definition references.

type ecrAPI interface {
	ecr.DescribeImagesAPIClient
	BatchGetImage(context.Context, *ecr.BatchGetImageInput, ...func(*ecr.Options)) (*ecr.BatchGetImageOutput, error)
	BatchDeleteImage(context.Context, *ecr.BatchDeleteImageInput, ...func(*ecr.Options)) (*ecr.BatchDeleteImageOutput, error)
}

type lambdaAPI interface {
	lambda.ListFunctionsAPIClient
	lambda.ListVersionsByFunctionAPIClient
	GetFunction(context.Context, *lambda.GetFunctionInput, ...func(*lambda.Options)) (*lambda.GetFunctionOutput, error)
}

type ecsAPI interface {
	ecs.ListTaskDefinitionsAPIClient
	DescribeTaskDefinition(context.Context, *ecs.DescribeTaskDefinitionInput, ...func(*ecs.Options)) (*ecs.DescribeTaskDefinitionOutput, error)
}

// runnerImage is one manifest in the runner repository. Children are the
// manifests an image index lists (the platform image and its attestation).
type runnerImage struct {
	Digest   string
	Pushed   time.Time
	Tags     []string
	Size     int64
	Children []string
}

// imagesToPrune returns the digests to delete: every image that is not in
// use and not among the newest keepNewest. Manifests that an index lists
// do not count toward keepNewest, and an index is kept together with its
// children (and its children with it), so a kept image never loses a part.
func imagesToPrune(images []runnerImage, inUse map[string]bool, keepNewest int) []string {
	parents := map[string][]string{}
	for _, im := range images {
		for _, c := range im.Children {
			parents[c] = append(parents[c], im.Digest)
		}
	}
	top := make([]runnerImage, 0, len(images))
	for _, im := range images {
		if len(parents[im.Digest]) == 0 {
			top = append(top, im)
		}
	}
	sort.SliceStable(top, func(i, j int) bool { return top[i].Pushed.After(top[j].Pushed) })

	keep := map[string]bool{}
	for i := 0; i < len(top) && i < keepNewest; i++ {
		keep[top[i].Digest] = true
	}
	for _, im := range images {
		if inUse[im.Digest] {
			keep[im.Digest] = true
		}
	}
	children := map[string][]string{}
	for _, im := range images {
		children[im.Digest] = im.Children
	}
	// Close over index <-> child links until nothing new is kept.
	for changed := true; changed; {
		changed = false
		for d := range keep {
			for _, n := range append(append([]string{}, children[d]...), parents[d]...) {
				if !keep[n] {
					keep[n], changed = true, true
				}
			}
		}
	}

	var out []string
	for _, im := range images {
		if !keep[im.Digest] {
			out = append(out, im.Digest)
		}
	}
	sort.Strings(out)
	return out
}

// digestOfRef returns the digest an image reference names in repoURL
// (<registry>/<repo>@sha256:... or <registry>/<repo>:tag, resolved through
// tags), or "" when the reference is to another repository or an unknown
// tag.
func digestOfRef(ref, repoURL string, tags map[string]string) string {
	if d, ok := strings.CutPrefix(ref, repoURL+"@"); ok {
		return d
	}
	if t, ok := strings.CutPrefix(ref, repoURL+":"); ok {
		return tags[t]
	}
	if ref == repoURL {
		return tags["latest"]
	}
	return ""
}

// listRunnerImages reads every manifest in repo, and for an image index
// the digests it lists.
func listRunnerImages(ctx context.Context, c ecrAPI, repo string) ([]runnerImage, error) {
	var images []runnerImage
	p := ecr.NewDescribeImagesPaginator(c, &ecr.DescribeImagesInput{RepositoryName: aws.String(repo)})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("describe images: %w", err)
		}
		for _, d := range page.ImageDetails {
			im := runnerImage{Digest: aws.ToString(d.ImageDigest), Tags: d.ImageTags, Size: aws.ToInt64(d.ImageSizeInBytes)}
			if d.ImagePushedAt != nil {
				im.Pushed = *d.ImagePushedAt
			}
			mt := aws.ToString(d.ImageManifestMediaType)
			if strings.Contains(mt, "index") || strings.Contains(mt, "manifest.list") {
				kids, err := indexChildren(ctx, c, repo, im.Digest, mt)
				if err != nil {
					return nil, err
				}
				im.Children = kids
			}
			images = append(images, im)
		}
	}
	return images, nil
}

func indexChildren(ctx context.Context, c ecrAPI, repo, digest, mediaType string) ([]string, error) {
	out, err := c.BatchGetImage(ctx, &ecr.BatchGetImageInput{
		RepositoryName:     aws.String(repo),
		ImageIds:           []ecrtypes.ImageIdentifier{{ImageDigest: aws.String(digest)}},
		AcceptedMediaTypes: []string{mediaType},
	})
	if err != nil {
		return nil, fmt.Errorf("read image index %s: %w", digest, err)
	}
	if len(out.Images) == 0 {
		return nil, fmt.Errorf("read image index %s: not returned", digest)
	}
	var m struct {
		Manifests []struct {
			Digest string `json:"digest"`
		} `json:"manifests"`
	}
	if err := json.Unmarshal([]byte(aws.ToString(out.Images[0].ImageManifest)), &m); err != nil {
		return nil, fmt.Errorf("read image index %s: %w", digest, err)
	}
	var kids []string
	for _, x := range m.Manifests {
		kids = append(kids, x.Digest)
	}
	return kids, nil
}

// lambdaImageRefs returns the image of every Image-package Lambda function
// in the region, each published version included.
func lambdaImageRefs(ctx context.Context, c lambdaAPI) ([]string, error) {
	var refs []string
	get := func(name, qualifier string) error {
		in := &lambda.GetFunctionInput{FunctionName: aws.String(name)}
		if qualifier != "" {
			in.Qualifier = aws.String(qualifier)
		}
		out, err := c.GetFunction(ctx, in)
		if err != nil {
			return fmt.Errorf("get function %s: %w", name, err)
		}
		if out.Code != nil {
			for _, u := range []*string{out.Code.ResolvedImageUri, out.Code.ImageUri} {
				if u != nil && *u != "" {
					refs = append(refs, *u)
				}
			}
		}
		return nil
	}
	p := lambda.NewListFunctionsPaginator(c, &lambda.ListFunctionsInput{})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("list functions: %w", err)
		}
		for _, f := range page.Functions {
			if f.PackageType != lambdatypes.PackageTypeImage {
				continue
			}
			name := aws.ToString(f.FunctionName)
			if err := get(name, ""); err != nil {
				return nil, err
			}
			vp := lambda.NewListVersionsByFunctionPaginator(c, &lambda.ListVersionsByFunctionInput{FunctionName: aws.String(name)})
			for vp.HasMorePages() {
				vpage, err := vp.NextPage(ctx)
				if err != nil {
					return nil, fmt.Errorf("list versions of %s: %w", name, err)
				}
				for _, v := range vpage.Versions {
					if q := aws.ToString(v.Version); q != "" && q != "$LATEST" {
						if err := get(name, q); err != nil {
							return nil, err
						}
					}
				}
			}
		}
	}
	return refs, nil
}

// taskDefinitionImageRefs returns the container images of every ACTIVE
// ECS task definition in the region.
func taskDefinitionImageRefs(ctx context.Context, c ecsAPI) ([]string, error) {
	var refs []string
	p := ecs.NewListTaskDefinitionsPaginator(c, &ecs.ListTaskDefinitionsInput{Status: ecstypes.TaskDefinitionStatusActive})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("list task definitions: %w", err)
		}
		for _, arn := range page.TaskDefinitionArns {
			out, err := c.DescribeTaskDefinition(ctx, &ecs.DescribeTaskDefinitionInput{TaskDefinition: aws.String(arn)})
			if err != nil {
				return nil, fmt.Errorf("describe task definition %s: %w", arn, err)
			}
			if out.TaskDefinition == nil {
				continue
			}
			for _, cd := range out.TaskDefinition.ContainerDefinitions {
				if cd.Image != nil {
					refs = append(refs, *cd.Image)
				}
			}
		}
	}
	return refs, nil
}

// pruneRunnerImages deletes the runner images in repoURL that nothing
// uses. It reads everything first and deletes nothing when any read
// fails, because a partial in-use set would delete a running pipeline's
// image. It returns the images deleted and their summed size.
func pruneRunnerImages(ctx context.Context, e ecrAPI, l lambdaAPI, s ecsAPI, repoURL string) (deleted int, bytes int64, err error) {
	_, repo, ok := strings.Cut(repoURL, "/")
	if !ok {
		return 0, 0, fmt.Errorf("not an ECR repository URL: %s", repoURL)
	}
	images, err := listRunnerImages(ctx, e, repo)
	if err != nil {
		return 0, 0, err
	}
	lrefs, err := lambdaImageRefs(ctx, l)
	if err != nil {
		return 0, 0, err
	}
	trefs, err := taskDefinitionImageRefs(ctx, s)
	if err != nil {
		return 0, 0, err
	}
	tags := map[string]string{}
	size := map[string]int64{}
	for _, im := range images {
		size[im.Digest] = im.Size
		for _, t := range im.Tags {
			tags[t] = im.Digest
		}
	}
	inUse := map[string]bool{}
	for _, r := range append(lrefs, trefs...) {
		if d := digestOfRef(r, repoURL, tags); d != "" {
			inUse[d] = true
		}
	}
	doomed := imagesToPrune(images, inUse, runnerKeepNewest)
	for len(doomed) > 0 {
		n := min(len(doomed), 100) // BatchDeleteImage takes at most 100 ids
		ids := make([]ecrtypes.ImageIdentifier, n)
		for i, d := range doomed[:n] {
			ids[i] = ecrtypes.ImageIdentifier{ImageDigest: aws.String(d)}
		}
		out, err := e.BatchDeleteImage(ctx, &ecr.BatchDeleteImageInput{RepositoryName: aws.String(repo), ImageIds: ids})
		if err != nil {
			return deleted, bytes, fmt.Errorf("delete images: %w", err)
		}
		failed := map[string]bool{}
		for _, f := range out.Failures {
			if f.ImageId != nil {
				failed[aws.ToString(f.ImageId.ImageDigest)] = true
			}
		}
		for _, d := range doomed[:n] {
			if !failed[d] {
				deleted++
				bytes += size[d]
			}
		}
		if len(out.Failures) > 0 {
			f := out.Failures[0]
			return deleted, bytes, fmt.Errorf("delete images: %d failed, first: %s %s", len(out.Failures), f.FailureCode, aws.ToString(f.FailureReason))
		}
		doomed = doomed[n:]
	}
	return deleted, bytes, nil
}

// reportRunnerPrune prints the result of pruneRunnerImages. A failure is a
// warning: the deploy itself is done and the images are only storage.
func reportRunnerPrune(out, errOut io.Writer, deleted int, bytes int64, err error) {
	if deleted > 0 {
		fmt.Fprintf(out, "→ Runner images: deleted %d that no Lambda or task definition uses (%.1f GB as listed by ECR; layers shared with kept images stay)\n", deleted, float64(bytes)/1e9)
	} else if err == nil {
		fmt.Fprintf(out, "→ Runner images: nothing to delete (the images in use and the newest %d are kept)\n", runnerKeepNewest)
	}
	if err != nil {
		fmt.Fprintf(errOut, "warning: old runner images not deleted: %v\n", err)
	}
}
