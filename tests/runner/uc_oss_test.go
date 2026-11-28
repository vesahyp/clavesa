//go:build integration

package runner_test

// Catalog commits against an open-source Unity Catalog server (0.6.0,
// authorization off) and a moto S3 bucket, on Docker with no Databricks
// workspace. It proves that the runner's Delta 4.4.1 + UC connector 0.6.0
// read a MANAGED table with catalog commits (catalogManaged) by name
// through open_table, that a path read is refused, that a bundle task and
// the shadow comparison read it, and that the history-copy SQL of
// `clavesa bundle switch` runs with it as the source. Sign-in,
// privileges, the history copy's engine and credential vending are
// stand-ins; uc_oss_driver.py lists what is and is not proven. This file
// starts the servers and checks the driver's RESULT line.

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const (
	ucOSSImage   = "unitycatalog/unitycatalog:v0.6.0"
	ucOSSMoto    = "motoserver/moto:5.2.6"
	ucOSSPropsIn = "etc/conf/server.properties"
)

func docker(t *testing.T, args ...string) string {
	t.Helper()
	out, err := exec.Command("docker", args...).CombinedOutput()
	if err != nil {
		t.Fatalf("docker %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out))
}

// waitHTTP polls a published container port until it answers.
func waitHTTP(t *testing.T, container, port, path string) {
	t.Helper()
	hostPort := docker(t, "port", container, port)
	hostPort = strings.Split(hostPort, "\n")[0]
	url := "http://" + strings.Replace(hostPort, "0.0.0.0", "127.0.0.1", 1) + path
	deadline := time.Now().Add(120 * time.Second)
	for time.Now().Before(deadline) {
		if resp, err := http.Get(url); err == nil {
			resp.Body.Close()
			if resp.StatusCode < 500 {
				return
			}
		}
		time.Sleep(time.Second)
	}
	t.Fatalf("%s did not answer on %s within 120 s", container, url)
}

func TestUnityCatalogOSS_CatalogCommits(t *testing.T) {
	id := fmt.Sprintf("clavesa-ucoss-%d", os.Getpid())
	net, uc, moto := id+"-net", id+"-uc", id+"-moto"

	// The UC server vends the hard-coded S3 keys for its root bucket (the
	// "test only" session-token config), which moto accepts.
	props := docker(t, "run", "--rm", "--entrypoint", "cat", ucOSSImage, ucOSSPropsIn)
	for k, v := range map[string]string{
		"s3.bucketPath.0": "s3://uc-root", "s3.region.0": "us-east-1",
		"s3.accessKey.0": "testing", "s3.secretKey.0": "testing", "s3.sessionToken.0": "testing",
	} {
		if !strings.Contains(props, "\n"+k+"=") {
			t.Fatalf("%s has no %s line", ucOSSPropsIn, k)
		}
		props = strings.Replace(props, "\n"+k+"=", "\n"+k+"="+v+"\n#was ", 1)
	}
	propsFile := filepath.Join(t.TempDir(), "server.properties")
	if err := os.WriteFile(propsFile, []byte(props), 0o644); err != nil {
		t.Fatal(err)
	}

	docker(t, "network", "create", net)
	t.Cleanup(func() {
		_ = exec.Command("docker", "rm", "-f", uc, moto).Run()
		_ = exec.Command("docker", "network", "rm", net).Run()
	})
	docker(t, "run", "-d", "--name", moto, "--network", net, "-p", "127.0.0.1::5000", ucOSSMoto)
	docker(t, "run", "-d", "--name", uc, "--network", net, "-p", "127.0.0.1::8080",
		"-v", propsFile+":/home/unitycatalog/"+ucOSSPropsIn+":ro", ucOSSImage)
	waitHTTP(t, moto, "5000", "/")
	waitHTTP(t, uc, "8080", "/api/2.1/unity-catalog/catalogs")

	run := func(mode string) map[string]any {
		t.Helper()
		out, err := exec.Command("docker", "run", "--rm", "--network", net,
			"-e", "UC_URL=http://"+uc+":8080",
			"-e", "CLAVESA_S3_ENDPOINT=http://"+moto+":5000",
			"-e", "AWS_ACCESS_KEY_ID=testing", "-e", "AWS_SECRET_ACCESS_KEY=testing", "-e", "AWS_REGION=us-east-1",
			"-v", repoPath("tests/runner/uc_oss_driver.py")+":/drv/uc_oss_driver.py:ro",
			"--entrypoint", "python", image, "-I", "/drv/uc_oss_driver.py", mode).CombinedOutput()
		for _, line := range strings.Split(string(out), "\n") {
			if rest, ok := strings.CutPrefix(line, "RESULT "); ok {
				var res map[string]any
				if err := json.Unmarshal([]byte(rest), &res); err != nil {
					t.Fatalf("%s: bad RESULT line %q: %v", mode, rest, err)
				}
				return res
			}
		}
		t.Fatalf("%s: no RESULT line (%v)\n%s", mode, err, out)
		return nil
	}

	seed := run("seed")
	if seed["table_type"] != "MANAGED" || seed["catalog_managed"] != "supported" ||
		!strings.HasPrefix(fmt.Sprint(seed["storage_location"]), "s3://uc-root/") {
		t.Fatalf("seed: not a catalog-managed table on S3: %v", seed)
	}

	got := run("read")
	want := map[string]any{
		"path_read":                        "blocked",
		"writable_read":                    "refused",
		"catalog_registered_after_refusal": false,
		"by_name":                          true,
		"vended_by_clavesa":                false,
		"by_name_rows":                     float64(6),
		"bundle_view_rows":                 float64(6),
		"backticked_rows":                  float64(6),
		"delta":                            "4.4.1",
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s = %v, want %v", k, got[k], v)
		}
	}
	if fmt.Sprint(got["parsed_name"]) != "[te.am sales or`ders]" {
		t.Errorf("parsed_name = %v, want [te.am sales or`ders]", got["parsed_name"])
	}
	before, _ := got["compare_before"].(map[string]any)
	if before["pass"] != false || fmt.Sprint(before["status"]) != "map[2026-11-20:missing in shadow 2026-11-21:match 2026-11-22:match]" {
		t.Errorf("compare before the history copy: %v", before)
	}
	after, _ := got["compare_after"].(map[string]any)
	if after["pass"] != true || fmt.Sprint(after["status"]) != "map[2026-11-20:match 2026-11-21:match 2026-11-22:match]" {
		t.Errorf("compare after the history copy: %v", after)
	}
	if n, _ := got["oauth_token_calls"].(float64); n < 2 {
		// clavesa's REST client signs in once; the connector signs in too.
		t.Errorf("oauth_token_calls = %v, want the connector's OAuth sign-in as well", got["oauth_token_calls"])
	}
}
