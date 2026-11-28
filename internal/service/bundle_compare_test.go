package service

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/vesahyp/clavesa/internal/bundle"
)

const exampleBundle = "../../testdata/bundles/daily_sales"

func TestCompareBundleJob(t *testing.T) {
	var asked []DatabricksCompareInput
	defer func(f func(*Service, context.Context, string, DatabricksCompareInput) (DatabricksCompareResult, error)) {
		compareTables = f
	}(compareTables)
	compareTables = func(_ *Service, _ context.Context, pipeline string, in DatabricksCompareInput) (DatabricksCompareResult, error) {
		if pipeline != "daily_sales_aws_daily_sales" {
			t.Errorf("pipeline %s", pipeline)
		}
		asked = append(asked, in)
		return DatabricksCompareResult{Pass: true, Existing: in.Existing, Shadow: in.Shadow,
			Partitions: []DatabricksComparePartition{{Partition: "2026-11-13", Status: "match"}}}, nil
	}
	s := &Service{workspace: t.TempDir()}
	res, err := s.CompareBundleJob(context.Background(), BundleOptions{Dir: exampleBundle, Target: "aws"}, "daily_sales", 7)
	if err != nil {
		t.Fatal(err)
	}
	if len(asked) != 1 || asked[0].Existing != "main.sales.orders_clean" || asked[0].Shadow != "main.sales.orders_clean_clavesa" ||
		asked[0].Partition != "order_date" || strings.Join(asked[0].Sums, ",") != "amount" ||
		asked[0].Where != "order_date >= date_sub(current_date(), 7)" {
		t.Errorf("compared %+v", asked)
	}
	if !res.Pass {
		t.Errorf("one table compared and passed, the others skipped: want PASS, got %+v", res)
	}
	skipped := 0
	for _, tb := range res.Tables {
		if tb.Skipped != "" {
			skipped++
		}
	}
	if skipped != 3 {
		t.Errorf("tables without clavesa.compare should be skipped (3): %+v", res.Tables)
	}

	compareTables = func(_ *Service, _ context.Context, _ string, in DatabricksCompareInput) (DatabricksCompareResult, error) {
		return DatabricksCompareResult{Pass: false}, nil
	}
	res, _ = s.CompareBundleJob(context.Background(), BundleOptions{Dir: exampleBundle, Target: "aws"}, "daily_sales", 0)
	if res.Pass {
		t.Error("a failing table must fail the job")
	}
	if _, err := s.CompareBundleJob(context.Background(), BundleOptions{Dir: exampleBundle, Target: "aws-local"}, "daily_sales", 0); err == nil ||
		!strings.Contains(err.Error(), "catalog: unity in shadow mode") {
		t.Errorf("aws-local is catalog: glue: %v", err)
	}
}

func TestBundleSwitchStepsGolden(t *testing.T) {
	got, err := BundleSwitchSteps(context.Background(), BundleOptions{Dir: exampleBundle, Target: "aws"}, "daily_sales", "prod")
	if err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(exampleBundle, "expected", "switch-aws.txt")
	if os.Getenv("UPDATE_GOLDEN") == "1" {
		_ = os.WriteFile(p, []byte(got), 0o644)
	}
	want, _ := os.ReadFile(p)
	if got != string(want) {
		t.Errorf("switch steps differ from %s (UPDATE_GOLDEN=1 rewrites):\n%s", p, got)
	}
	// The example's only run_job_task starts a job of the same bundle, so
	// no Databricks permission is printed.
	if strings.Contains(got, "CAN_MANAGE_RUN") {
		t.Errorf("CAN_MANAGE_RUN printed for a clavesa job of the same bundle:\n%s", got)
	}
}

// CAN_MANAGE_RUN is named only for a run_job_task that starts a
// Databricks job (run-now), not one of the same bundle.
func TestRunJobTasksPermissionOnlyForDatabricksJobs(t *testing.T) {
	jf := &bundle.JobFile{Job: "daily", Order: []string{"a", "weekly", "notify", "off"}, Tasks: map[string]*bundle.JobTask{
		"a":      {Key: "a", Type: "sql"},
		"weekly": {Key: "weekly", Type: "run_job", Job: &bundle.JobFile{Job: "weekly_report"}},
		"notify": {Key: "notify", Type: "run_job", Task: map[string]any{"run_job_task": map[string]any{"job_id": 123}}},
		"off":    {Key: "off", Type: "run_job", Disabled: true, Task: map[string]any{"run_job_task": map[string]any{"job_id": 9}}},
	}}
	got := runJobTasks(jf)
	if len(got) != 2 {
		t.Fatalf("got %q", got)
	}
	if strings.Contains(got[0], "CAN_MANAGE_RUN") || !strings.Contains(got[0], "job weekly_report of this bundle") {
		t.Errorf("same-bundle job: %q", got[0])
	}
	if !strings.Contains(got[1], "Databricks job 123 with run-now") || !strings.Contains(got[1], "CAN_MANAGE_RUN") {
		t.Errorf("Databricks job: %q", got[1])
	}
}
