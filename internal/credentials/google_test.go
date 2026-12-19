package credentials

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestGoogleOAuthValidation(t *testing.T) {
	t.Parallel()
	st := New(t.TempDir())
	for _, secret := range []string{"file:.clavesa/credentials/gsc.secret", "env:GSC", "arn:aws:secretsmanager:eu-north-1:1:secret:x"} {
		name := "g" + string(rune('a'+len(secret)%26))
		if err := st.Add(Spec{Name: name, Kind: KindGoogleOAuth, Secret: secret}); err != nil {
			t.Errorf("Add google-oauth %s: %v", secret, err)
		}
		_ = st.Delete(name)
	}
	for _, s := range []Spec{
		{Name: "x", Kind: KindGoogleOAuth},
		{Name: "x", Kind: KindGoogleOAuth, Secret: "plain"},
		{Name: "x", Kind: KindGoogleOAuth, Secret: "env:A", HeaderName: "Authorization"},
		{Name: "x", Kind: KindGoogleOAuth, Secret: "env:A", ClientID: "id"},
	} {
		if err := st.Add(s); err == nil {
			t.Errorf("Add %+v accepted", s)
		}
	}
	// Update replaces an existing credential and refuses a missing one.
	if err := st.Update(Spec{Name: "gsc", Kind: KindGoogleOAuth, Secret: "env:A"}); err == nil {
		t.Error("Update of a missing credential accepted")
	}
	if err := st.Add(Spec{Name: "gsc", Kind: KindGoogleOAuth, Secret: "env:A"}); err != nil {
		t.Fatal(err)
	}
	if err := st.Update(Spec{Name: "gsc", Kind: KindGoogleOAuth, Secret: "env:B"}); err != nil {
		t.Fatal(err)
	}
	if got, _ := st.Get("gsc"); got.Secret != "env:B" {
		t.Errorf("after Update secret = %q", got.Secret)
	}
}

func TestLocalRunnerDescriptor(t *testing.T) {
	t.Parallel()
	ws := "/ws"
	d := LocalRunnerDescriptor(ws, Spec{Kind: KindGoogleOAuth, Secret: "file:.clavesa/credentials/gsc.secret"})
	if d["secret"] != "file:"+filepath.Join(ws, ".clavesa/credentials/gsc.secret") || len(d) != 2 || d["kind"] != KindGoogleOAuth {
		t.Errorf("google descriptor = %v", d)
	}
	// Absolute file:, env: and arn: references pass through unchanged.
	for _, ref := range []string{"file:/abs/x.secret", "env:A", "arn:aws:secretsmanager:eu-north-1:1:secret:x"} {
		d := LocalRunnerDescriptor(ws, Spec{Kind: KindHeader, HeaderName: "Authorization", Secret: ref})
		if d["secret"] != ref || d["header_name"] != "Authorization" {
			t.Errorf("%s: descriptor = %v", ref, d)
		}
	}
	// A header credential's relative file: is made absolute too (the fix
	// that made workspace-relative file: secrets work inside the runner).
	d = LocalRunnerDescriptor(ws, Spec{Kind: KindHeader, HeaderName: "A", Secret: "file:.clavesa/credentials/k.secret"})
	if s, _ := d["secret"].(string); !strings.HasPrefix(s, "file:/ws/") {
		t.Errorf("header descriptor secret = %v", d["secret"])
	}
}
