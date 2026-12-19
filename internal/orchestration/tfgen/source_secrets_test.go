package tfgen

import (
	"strings"
	"testing"
)

// TestEmit_SourceSecretARNs: a search-console source with a Secrets
// Manager credential grants GetSecretValue on exactly that ARN; none, no
// statement.
func TestEmit_SourceSecretARNs(t *testing.T) {
	t.Parallel()
	off, err := Emit(twoTransforms())
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(off, "SourceSecrets") {
		t.Errorf("pipeline without source secrets has a SourceSecrets statement:\n%s", off)
	}
	p := twoTransforms()
	arn := "arn:aws:secretsmanager:eu-north-1:111122223333:secret:clavesa/ws/gsc-AbCdEf"
	p.SourceSecretARNs = []string{arn}
	out, err := Emit(p)
	if err != nil {
		t.Fatal(err)
	}
	want := `{ Sid = "SourceSecrets", Effect = "Allow", Action = ["secretsmanager:GetSecretValue"], Resource = [` + "\n" +
		`          "` + arn + `",` + "\n" + `      ]},`
	if !strings.Contains(out, want) {
		t.Errorf("Emit output missing\n%s\ngot:\n%s", want, out)
	}
	if strings.Contains(out, `secret:*`) || strings.Contains(out, `secret:clavesa/*`) {
		t.Error("source secret grant is wider than the one ARN")
	}
}
