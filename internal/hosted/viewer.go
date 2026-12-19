package hosted

import (
	"context"
	"strconv"
	"strings"
	"time"
)

// A Viewer is the signed-in user's groups (ADR-035): "all" sees every
// workspace, "ws-<name>" sees that one. The API's Cognito JWT authorizer
// has already verified the token whose claims these are.
type Viewer struct {
	Groups map[string]bool
	// Who names the user in an audit line: the email, else the Cognito
	// user name, else the subject. Never used to decide access.
	Who string
	// Sub is the token's subject: the one id of the person, which the
	// Google connect (ADR-044) compares between its start and callback.
	Sub string
	// AuthTime is the id token's auth_time: when the person signed in.
	// Cognito keeps it through a token refresh, so it is the sign-in and
	// not the last refresh. Zero when the claim is missing.
	AuthTime time.Time
}

// GroupAll is the group that sees every workspace.
const GroupAll = "all"

// WorkspaceGroup is the group of one workspace's viewers.
func WorkspaceGroup(name string) string { return "ws-" + name }

// Sees reports whether v may see workspace name. A nil viewer sees
// nothing.
func (v *Viewer) Sees(name string) bool {
	return v != nil && (v.Groups[GroupAll] || v.Groups[WorkspaceGroup(name)])
}

// All reports whether v is in the group that sees every workspace.
func (v *Viewer) All() bool { return v != nil && v.Groups[GroupAll] }

// viewerFromClaims reads cognito:groups from JWT claims as the HTTP API
// passes them: "[all ws-smoke2]" (space separated in brackets), with a
// comma-separated form accepted too. No claim gives a viewer with no
// groups, which sees nothing.
func viewerFromClaims(claims map[string]string) *Viewer {
	v := &Viewer{Groups: map[string]bool{}}
	for _, k := range []string{"email", "username", "cognito:username", "sub"} {
		if c := strings.TrimSpace(claims[k]); c != "" {
			v.Who = c
			break
		}
	}
	v.Sub = strings.TrimSpace(claims["sub"])
	v.AuthTime = unixClaim(claims["auth_time"])
	raw := strings.Trim(strings.TrimSpace(claims["cognito:groups"]), "[]")
	for _, g := range strings.FieldsFunc(raw, func(r rune) bool { return r == ' ' || r == ',' }) {
		if g = strings.Trim(g, `"`); g != "" {
			v.Groups[g] = true
		}
	}
	return v
}

// unixClaim reads a NumericDate claim as the HTTP API passes it: a
// decimal string ("1765876543"), possibly in float form. Zero when it is
// missing or not a number.
func unixClaim(raw string) time.Time {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}
	}
	if n, err := strconv.ParseInt(raw, 10, 64); err == nil && n > 0 {
		return time.Unix(n, 0)
	}
	if f, err := strconv.ParseFloat(raw, 64); err == nil && f > 0 {
		return time.Unix(int64(f), 0)
	}
	return time.Time{}
}

type viewerKey struct{}

// withViewer and viewerFrom carry the viewer on a request's context.
func withViewer(ctx context.Context, v *Viewer) context.Context {
	return context.WithValue(ctx, viewerKey{}, v)
}

func viewerFrom(ctx context.Context) *Viewer {
	v, _ := ctx.Value(viewerKey{}).(*Viewer)
	return v
}
