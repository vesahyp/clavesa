// Package sources implements the workspace-level source registry introduced
// by ADR-017. A source is a named entry that records *where raw data lives*
// — for slice 1, an HTTP(S) URL with an inferred format. The registry is the
// single canonical home for raw-data declarations: pipelines reference
// sources by name (`inputs = { x = "sources.<name>" }`) instead of declaring
// inline `module "src_X"` blocks.
//
// Storage shape: one JSON file per source under
// `<workspace>/.clavesa/sources/<name>.json`. Same authoring location as
// dashboards. JSON for ergonomics — readable, diffable, machine-writable
// from CLI and UI without an HCL writer.
//
// Slice 1 supports `kind = "http"` only (no auth). The `s3` and credentials-
// backed `http` kinds land in slices 2 and 3.
package sources

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/vesahyp/clavesa/internal/registry"
)

// RelDir is the workspace-relative directory holding source JSON files.
// Mirrors `<workspace>/.clavesa/dashboards/` for symmetry.
const RelDir = ".clavesa/sources"

// Spec is the on-disk shape of one registered source.
//
// Future kinds (eventually JDBC / Kafka / REST) extend the discriminator
// without breaking the registry shape — keep new fields optional so
// older registry files keep parsing after schema additions.
type Spec struct {
	// Name is the registry identifier — also the JSON filename
	// (`<name>.json`). Set on Load from the filename so callers don't
	// double-source it.
	Name string `json:"-"`

	// Kind is the discriminator. Slice 1: "http". Slice 3: + "s3".
	Kind string `json:"kind"`

	// URL is the resource URL for kind="http". Empty for other kinds.
	URL string `json:"url,omitempty"`

	// Bucket is the S3 bucket name for kind="s3". Empty for other kinds.
	Bucket string `json:"bucket,omitempty"`

	// Prefix is the S3 key prefix for kind="s3" (typically
	// "path/to/data/"). Empty means whole-bucket scan, which is rarely
	// what users want — slice 3 accepts it but the CLI shortcut from
	// `s3://bucket/key` always derives a non-empty prefix.
	Prefix string `json:"prefix,omitempty"`

	// Format is the data format the runner reads with
	// (`spark.read.<format>`). One of: parquet, csv, json, tsv. Inferred
	// from the URL/key filename extension when omitted at register time.
	Format string `json:"format,omitempty"`

	// ReadOptions are optional Spark read options for delimited text:
	// delimiter, comment, header, columns. Interpreted by the runner.
	ReadOptions map[string]string `json:"read_options,omitempty"`

	// Credentials, when set, names a credential in the workspace
	// credentials registry (slice 2). For `kind=http` it injects an
	// auth header; for `kind=s3` slice 3 leaves it unused (same-account
	// reads use the deploy role) — slice 5+ wires it for cross-account
	// `assume-role` credentials.
	Credentials string `json:"credentials,omitempty"`

	// Partitions are the Hive-style partition keys present in the bucket
	// layout (`year=2024/month=01/day=03/…` → ["year","month","day"]).
	// kind=s3 only. When set, the runner does an incremental read driven
	// by a workspace-stored watermark instead of a full prefix scan.
	Partitions []string `json:"partitions,omitempty"`

	// StartFrom seeds the watermark on the source's first run.
	//   - "" / "all"  : read every partition that exists.
	//   - "now"       : start at the newest partition (skip history).
	//   - "<cursor>"  : literal "/"-joined cursor, e.g. "2024-01-01"
	//                   or "2024/01" for nested partition keys.
	// Ignored when Partitions is empty.
	StartFrom string `json:"start_from,omitempty"`

	// ManageBucketNotifications, when true on a kind=s3 source, has the
	// emitted `module "src_<name>"` instance create an authoritative
	// `aws_s3_bucket_notification` on var.bucket with `eventbridge =
	// true`. Lets users skip the out-of-band `aws s3api
	// put-bucket-notification-configuration` step when clavesa owns
	// the bucket. Opt-in because the resource replaces any other
	// notification config on the bucket.
	ManageBucketNotifications bool `json:"manage_bucket_notifications,omitempty"`

	// NoTrigger, when true on a kind=s3 source, keeps new files from
	// starting pipeline runs: the generated poller Lambda leaves this
	// source's queue alone. The runner still drains the queue on the
	// runs that do happen (the schedule), so the queue and its IAM stay.
	NoTrigger bool `json:"no_trigger,omitempty"`

	// Table is the full three-part Unity Catalog name
	// (`<catalog>.<schema>.<table>`) for kind="unity-catalog": a table a
	// Databricks step wrote, read by a clavesa transform (ADR-027). Empty
	// for other kinds.
	Table string `json:"table,omitempty"`

	// Stream is the Kinesis data stream name for kind="kinesis" (ADR-028).
	Stream string `json:"stream,omitempty"`

	// Region is the AWS region of a kind="kinesis" stream. Empty means
	// the deploy region (AWS_REGION in the runner).
	Region string `json:"region,omitempty"`

	// StartingPosition is where a kind="kinesis" source starts on its
	// first run: "TRIM_HORIZON" (default, oldest record) or "LATEST".
	StartingPosition string `json:"starting_position,omitempty"`

	// Endpoint overrides the Kinesis endpoint URL for kind="kinesis"
	// (LocalStack). Empty means the regional AWS endpoint.
	Endpoint string `json:"endpoint,omitempty"`

	// SiteURL is the Search Console property for kind="search-console":
	// "sc-domain:<domain>" for a domain property, or the URL-prefix
	// property's "https://…/" form.
	SiteURL string `json:"site_url,omitempty"`

	// SearchType is the Search Console search type for
	// kind="search-console": web (default), image, video, news, discover.
	SearchType string `json:"search_type,omitempty"`

	// Workspace is the producing workspace's name for kind="workspace"
	// (ADR-046 point 7): an output table of another workspace, read in
	// place. Table is then `<schema>.<table>` in that workspace's catalog.
	Workspace string `json:"workspace,omitempty"`

	// ProducerUpdatedAt is when the producer last wrote the table of a
	// kind=workspace source (RFC 3339). Never authored: the service fills
	// it from the producer's Delta log, and a hosted publish stores it in
	// the published copy, where no producer can be read.
	ProducerUpdatedAt string `json:"producer_updated_at,omitempty"`
}

// KindSearchConsole is the source kind for Google Search Console
// search analytics (docs/ideas/search-console.md).
const KindSearchConsole = "search-console"

// SearchTypes are the Search Console search types the source accepts.
var SearchTypes = []string{"web", "image", "video", "news", "discover"}

// SearchConsoleDescriptor is the runner input of a kind=search-console
// source, shared by local runs and preview. start_from defaults to "all"
// (the first run imports the 16 months the API keeps), search_type to web.
// cred is the credential object; nil leaves it out.
func SearchConsoleDescriptor(spec Spec, cred map[string]any) map[string]any {
	startFrom := spec.StartFrom
	if startFrom == "" {
		startFrom = "all"
	}
	searchType := spec.SearchType
	if searchType == "" {
		searchType = "web"
	}
	d := map[string]any{
		"kind":        "search_console",
		"site_url":    spec.SiteURL,
		"search_type": searchType,
		"start_from":  startFrom,
	}
	if cred != nil {
		d["credentials"] = cred
	}
	return d
}

// ValidSiteURL checks a Search Console property name: a domain property
// (sc-domain:example.com) or a URL-prefix property (http(s)://…).
func ValidSiteURL(siteURL string) error {
	switch {
	case strings.HasPrefix(siteURL, "sc-domain:") && len(siteURL) > len("sc-domain:"):
		return nil
	case strings.HasPrefix(siteURL, "https://") && len(siteURL) > len("https://"),
		strings.HasPrefix(siteURL, "http://") && len(siteURL) > len("http://"):
		return nil
	}
	return fmt.Errorf("site_url %q must be a Search Console property: sc-domain:<domain> or an http(s):// URL prefix", siteURL)
}

// KindKinesis is the source kind for an Amazon Kinesis data stream.
const KindKinesis = "kinesis"

// KinesisScheme is the URL shorthand prefix that auto-promotes to
// kind=kinesis (`kinesis://<stream>`).
const KinesisScheme = "kinesis://"

// Kinesis starting positions.
const (
	KinesisTrimHorizon = "TRIM_HORIZON"
	KinesisLatest      = "LATEST"
)

// ValidKinesisStream checks the Kinesis stream name rules: 1 to 128
// characters from a-z A-Z 0-9 _ . -
func ValidKinesisStream(name string) error {
	if name == "" || len(name) > 128 {
		return fmt.Errorf("stream %q must be 1 to 128 characters", name)
	}
	for _, c := range name {
		ok := c == '_' || c == '.' || c == '-' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
		if !ok {
			return fmt.Errorf("stream %q contains invalid char %q (allowed: letters, digits, _ . -)", name, c)
		}
	}
	return nil
}

// KindWorkspace is the source kind for an output table of another
// workspace (ADR-046 point 7).
const KindWorkspace = "workspace"

// ValidWorkspaceTable checks the table of a kind=workspace source:
// `<schema>.<table>`, two identifiers, as the producer names them.
func ValidWorkspaceTable(name string) error {
	parts := strings.Split(name, ".")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return fmt.Errorf("table %q must be <schema>.<table>, a table of the producing workspace's catalog", name)
	}
	for _, p := range parts {
		for i, c := range p {
			ok := c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || (i > 0 && c >= '0' && c <= '9')
			if !ok {
				return fmt.Errorf("table %q part %q contains invalid char %q (allowed: letters, digits, _; no leading digit)", name, p, c)
			}
		}
	}
	return nil
}

// KindUnityCatalog is the source kind for a Unity Catalog table.
const KindUnityCatalog = "unity-catalog"

// UCScheme is the URL shorthand prefix that auto-promotes to
// kind=unity-catalog (`uc://catalog.schema.table`).
const UCScheme = "uc://"

// ValidUCTable reports whether name is exactly three dot-separated
// identifiers (letters, digits, underscore; not starting with a digit).
func ValidUCTable(name string) error {
	parts := strings.Split(name, ".")
	if len(parts) != 3 {
		return fmt.Errorf("table %q must be a three-part Unity Catalog name <catalog>.<schema>.<table>", name)
	}
	for _, p := range parts {
		if p == "" {
			return fmt.Errorf("table %q has an empty part (want <catalog>.<schema>.<table>)", name)
		}
		for i, c := range p {
			ok := c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || (i > 0 && c >= '0' && c <= '9')
			if !ok {
				return fmt.Errorf("table %q part %q contains invalid char %q (allowed: letters, digits, _; no leading digit)", name, p, c)
			}
		}
	}
	return nil
}

// Store is the file-backed source registry rooted at a workspace directory.
// Methods are filesystem-naive (no locking) — intended for the single-user
// CLI / single-process UI shape clavesa runs in today.
type Store struct {
	reg *registry.Store[Spec]
}

// New returns a Store rooted at workspaceRoot. The directory itself is
// created lazily on first write, so callers don't need to pre-create it.
//
// Name rules come from registry.ValidName (1–64 chars, lowercase alnum +
// `-` `_`, must start with a lowercase letter): the name doubles as a
// filename and stays lowercase to match the Hive identifier convention the
// runner uses for table names.
func New(workspaceRoot string) *Store {
	return &Store{reg: registry.New(workspaceRoot, registry.Config[Spec]{
		Kind:   "source",
		RelDir: RelDir,
		Ext:    ".json",
		Marshal: func(spec Spec) ([]byte, error) {
			return registry.MarshalIndentJSON(spec)
		},
		Unmarshal: func(name string, data []byte) (Spec, error) {
			var spec Spec
			if err := json.Unmarshal(data, &spec); err != nil {
				return Spec{}, fmt.Errorf("parse %s.json: %w", name, err)
			}
			spec.Name = name
			return spec, nil
		},
	})}
}

// Dir returns the absolute path of the registry directory.
func (s *Store) Dir() string {
	return s.reg.Dir()
}

// Path returns the absolute path of a source's JSON file.
func (s *Store) Path(name string) string {
	return s.reg.Path(name)
}

// validKind enforces what the runner can actually read today. Slice 1
// added "http"; slice 3 added "s3". Future kinds (JDBC, Kafka, REST,
// glue cross-account, ...) extend this list — each gated behind the
// runner having a matching read path.
func validKind(kind string) error {
	switch kind {
	case "http", "s3", KindUnityCatalog, KindKinesis, KindSearchConsole, KindWorkspace:
		return nil
	default:
		return fmt.Errorf("unsupported source kind %q (supported: http, s3, unity-catalog, kinesis, search-console, workspace)", kind)
	}
}

// normalize applies the write-time canonicalizations shared by Add and
// Update: kind=s3 prefixes always end in "/" so the runner walks the whole
// keyspace, not just keys starting with the literal. Empty prefix stays
// empty (whole-bucket scan).
func (s *Spec) normalize() {
	if s.Kind == "s3" && s.Prefix != "" && !strings.HasSuffix(s.Prefix, "/") {
		s.Prefix += "/"
	}
	if s.Kind == KindSearchConsole && s.SearchType == "" {
		s.SearchType = "web"
	}
}

// validateSearchConsole checks a kind=search-console spec. The credential
// must name a google-oauth credential; the registry lookup for that lives
// in the service layer.
func (s Spec) validateSearchConsole() error {
	if err := ValidSiteURL(s.SiteURL); err != nil {
		return err
	}
	ok := false
	for _, t := range SearchTypes {
		if s.SearchType == t {
			ok = true
		}
	}
	if !ok {
		return fmt.Errorf("unsupported search_type %q (%s)", s.SearchType, strings.Join(SearchTypes, ", "))
	}
	if s.StartFrom != "" && s.StartFrom != "all" {
		if _, err := time.Parse("2006-01-02", s.StartFrom); err != nil {
			return fmt.Errorf("start_from %q must be \"all\" or a date YYYY-MM-DD for kind=search-console", s.StartFrom)
		}
	}
	if s.Credentials == "" {
		return fmt.Errorf("credentials is required for kind=search-console (a google-oauth credential; try `clavesa credential connect-google <name>`)")
	}
	if s.URL != "" || s.Bucket != "" || s.Prefix != "" || s.Format != "" || len(s.ReadOptions) > 0 ||
		len(s.Partitions) > 0 || s.ManageBucketNotifications || s.NoTrigger || s.Table != "" ||
		s.Stream != "" || s.Region != "" || s.StartingPosition != "" || s.Endpoint != "" {
		return fmt.Errorf("kind=search-console takes only site_url, search_type, start_from and credentials (url, bucket, prefix, format, read options, partitions, table, stream, region, starting_position, endpoint, manage_bucket_notifications and no_trigger are not valid)")
	}
	return nil
}

// validate runs name/kind/spec consistency checks before write.
func (s Spec) validate() error {
	if err := registry.ValidName(s.Name); err != nil {
		return err
	}
	if err := validKind(s.Kind); err != nil {
		return err
	}
	if s.Kind == KindSearchConsole {
		return s.validateSearchConsole()
	}
	if s.Kind == KindWorkspace {
		if err := registry.ValidName(s.Workspace); err != nil {
			return fmt.Errorf("workspace: %w", err)
		}
		if err := ValidWorkspaceTable(s.Table); err != nil {
			return err
		}
		if s.URL != "" || s.Bucket != "" || s.Prefix != "" || s.Format != "" || len(s.ReadOptions) > 0 ||
			len(s.Partitions) > 0 || s.StartFrom != "" || s.ManageBucketNotifications || s.NoTrigger || s.Credentials != "" ||
			s.Stream != "" || s.Region != "" || s.StartingPosition != "" || s.Endpoint != "" || s.SiteURL != "" || s.SearchType != "" {
			return fmt.Errorf("kind=workspace takes only a workspace and a table")
		}
		return nil
	}
	if s.Workspace != "" {
		return fmt.Errorf("workspace is only valid for kind=workspace (got kind=%q)", s.Kind)
	}
	if s.SiteURL != "" || s.SearchType != "" {
		return fmt.Errorf("site_url and search_type are only valid for kind=search-console (got kind=%q)", s.Kind)
	}
	if s.Kind != KindKinesis && (s.Stream != "" || s.Region != "" || s.StartingPosition != "" || s.Endpoint != "") {
		return fmt.Errorf("stream, region, starting_position and endpoint are only valid for kind=kinesis (got kind=%q)", s.Kind)
	}
	if s.Kind == KindKinesis {
		if err := ValidKinesisStream(s.Stream); err != nil {
			return err
		}
		switch s.StartingPosition {
		case "", KinesisTrimHorizon, KinesisLatest:
		case "AT_TIMESTAMP":
			return fmt.Errorf("starting_position AT_TIMESTAMP is not supported: it is broken upstream (awslabs/spark-sql-kinesis-connector#67); use TRIM_HORIZON or LATEST")
		default:
			return fmt.Errorf("unsupported starting_position %q (TRIM_HORIZON or LATEST)", s.StartingPosition)
		}
		if s.URL != "" || s.Bucket != "" || s.Prefix != "" || s.Format != "" || len(s.ReadOptions) > 0 ||
			len(s.Partitions) > 0 || s.StartFrom != "" || s.ManageBucketNotifications || s.NoTrigger || s.Credentials != "" || s.Table != "" {
			return fmt.Errorf("kind=kinesis takes only a stream, region, starting_position and endpoint (url, bucket, prefix, format, read options, credentials, table, partitions, start_from, manage_bucket_notifications and no_trigger are not valid)")
		}
		return nil
	}
	if s.Kind == KindUnityCatalog {
		if err := ValidUCTable(s.Table); err != nil {
			return err
		}
		if s.URL != "" || s.Bucket != "" || s.Prefix != "" || s.Format != "" || len(s.ReadOptions) > 0 ||
			len(s.Partitions) > 0 || s.StartFrom != "" || s.ManageBucketNotifications || s.NoTrigger || s.Credentials != "" {
			return fmt.Errorf("kind=unity-catalog takes only a table (url, bucket, prefix, format, read options, credentials, partitions, start_from, manage_bucket_notifications and no_trigger are not valid)")
		}
		return nil
	}
	if s.Table != "" {
		return fmt.Errorf("table is only valid for kind=unity-catalog (got kind=%q)", s.Kind)
	}
	if s.Kind != "s3" && (len(s.Partitions) > 0 || s.StartFrom != "") {
		return fmt.Errorf("partitions / start_from are only valid for kind=s3 (got kind=%q)", s.Kind)
	}
	if s.Kind != "s3" && s.ManageBucketNotifications {
		return fmt.Errorf("manage_bucket_notifications is only valid for kind=s3 (got kind=%q)", s.Kind)
	}
	if s.Kind != "s3" && s.NoTrigger {
		return fmt.Errorf("no_trigger is only valid for kind=s3 (got kind=%q)", s.Kind)
	}
	switch s.Kind {
	case "http":
		if s.URL == "" {
			return fmt.Errorf("url is required for kind=http")
		}
		if !strings.HasPrefix(s.URL, "http://") && !strings.HasPrefix(s.URL, "https://") {
			return fmt.Errorf("url must be http:// or https:// (got %q)", s.URL)
		}
	case "s3":
		if s.Bucket == "" {
			return fmt.Errorf("bucket is required for kind=s3")
		}
		// Bucket-name sanity: S3 buckets are 3-63 chars, lowercase
		// letters/digits/dots/dashes. Light check — Spark/S3A will
		// surface the precise error on read anyway, but catching obvious
		// typos at register time saves a docker round-trip.
		for _, c := range s.Bucket {
			if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-' || c == '.') {
				return fmt.Errorf("bucket %q contains invalid char %q (allowed: a-z 0-9 - .)", s.Bucket, c)
			}
		}
		// Prefix must end in "/" when non-empty so spark.read picks up
		// the whole keyspace, not just keys *starting with* the literal
		// (which would miss any subkey). Auto-normalize on Add.
		for i, p := range s.Partitions {
			if p == "" {
				return fmt.Errorf("partitions[%d] is empty (partition key names cannot be blank)", i)
			}
		}
	}
	if s.StartFrom != "" && len(s.Partitions) == 0 {
		return fmt.Errorf("start_from set without partitions — start_from is a watermark seed and requires Hive-style partition keys")
	}
	if s.Format == "" {
		return fmt.Errorf("format is required (parquet, csv, json, or tsv)")
	}
	switch s.Format {
	case "parquet", "csv", "json", "tsv":
	default:
		return fmt.Errorf("unsupported format %q (parquet, csv, json, tsv)", s.Format)
	}
	return nil
}

// Add writes a new source spec to disk. Refuses to overwrite an existing
// source — call Delete first or use a different name.
func (s *Store) Add(spec Spec) error {
	spec.normalize()
	if err := spec.validate(); err != nil {
		return err
	}
	return s.reg.Create(spec.Name, spec)
}

// Update overwrites an existing source spec. Unlike Add it requires the
// source to already exist — a missing file is an error, not a silent
// create. There is no rename operation: a source's name is its file key
// and pipelines reference it by that name, so renaming is a delete +
// register, not an edit.
func (s *Store) Update(spec Spec) error {
	spec.normalize()
	if err := spec.validate(); err != nil {
		return err
	}
	return s.reg.Update(spec.Name, spec)
}

// Get reads one source by name. Returns os.ErrNotExist when absent.
func (s *Store) Get(name string) (Spec, error) {
	return s.reg.Get(name)
}

// List returns every registered source, sorted by name. A missing registry
// directory returns an empty slice (the empty-state) rather than an error,
// matching how dashboards list works for first-run workspaces. Unreadable /
// malformed files are skipped; the error surfaces via Get on demand.
func (s *Store) List() ([]Spec, error) {
	return s.reg.List()
}

// Delete removes a source from the registry. Caller is responsible for the
// pipeline-scan deletion guard (see service.DeleteSource) — this layer just
// owns the file.
func (s *Store) Delete(name string) error {
	return s.reg.Delete(name)
}
