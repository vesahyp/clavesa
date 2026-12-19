package ui

import (
	"net"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"

	"github.com/vesahyp/clavesa/internal/httputil"
)

// AllowedOriginsEnv names extra origins, a comma list, that the local
// `clavesa ui` server takes writes from besides its own. `make dev` sets
// it to the Vite dev server's origin (scripts/dev.sh). The host of each
// origin is also a Host name the server answers to.
const AllowedOriginsEnv = "CLAVESA_UI_ALLOWED_ORIGINS"

// AllowedOriginsFromEnv reads AllowedOriginsEnv.
func AllowedOriginsFromEnv() []string {
	var out []string
	for _, o := range strings.Split(os.Getenv(AllowedOriginsEnv), ",") {
		if o = normalizeOrigin(o); o != "" {
			out = append(out, o)
		}
	}
	return out
}

func normalizeOrigin(o string) string {
	return strings.TrimRight(strings.ToLower(strings.TrimSpace(o)), "/")
}

// hostOnly is the host part of a Host header or an address, lower case,
// without the port and without the brackets of an IPv6 literal.
func hostOnly(hostport string) string {
	h := strings.ToLower(strings.TrimSpace(hostport))
	if host, _, err := net.SplitHostPort(h); err == nil {
		h = host
	}
	return strings.TrimSuffix(strings.TrimPrefix(h, "["), "]")
}

// SameOriginGuard is the request guard of the local `clavesa ui` server.
// It has two checks.
//
// The Host check applies to every request, reads too. The Host header,
// without its port, must be localhost, 127.0.0.1 or ::1, the host of an
// origin in extraOrigins, or the host the server was started on
// (listenHost, when it is not a loopback host). Else the answer is 403.
// This stops DNS rebinding: a page at attacker.example whose name
// resolves to 127.0.0.1 sends Host: attacker.example, so it can neither
// read nor write. When listenHost is an unspecified address (0.0.0.0 or
// ::, all interfaces), any IP literal and this machine's host name also
// pass: an IP literal involves no DNS, so it cannot be rebound.
//
// The Origin check applies to every state-changing request (any method
// but GET, HEAD and OPTIONS). An Origin header that is present must be
// the server's own origin (the scheme and the allowed Host) or one of
// extraOrigins, else the answer is 403. A request with no Origin header
// passes: curl, the CLI and the tests send none, and a browser always
// sends one on a cross-site POST.
//
// The local `clavesa ui` server wraps its whole handler in it, in both
// the one-workspace and the --workspaces mode. The hosted Lambda has its
// own checks (Cognito, and the Origin check of the Google connect).
func SameOriginGuard(next http.Handler, extraOrigins []string, listenHost string) http.Handler {
	allowed := map[string]bool{}
	hosts := map[string]bool{"localhost": true, "127.0.0.1": true, "::1": true}
	for _, o := range extraOrigins {
		if o = normalizeOrigin(o); o != "" {
			allowed[o] = true
			if u, err := url.Parse(o); err == nil && u.Host != "" {
				hosts[hostOnly(u.Host)] = true
			}
		}
	}
	anyIP := false
	if lh := hostOnly(listenHost); lh != "" {
		if ip := net.ParseIP(lh); ip != nil && ip.IsUnspecified() {
			anyIP = true
			if name, err := os.Hostname(); err == nil && name != "" {
				name = strings.ToLower(name)
				hosts[name] = true
				if !strings.Contains(name, ".") {
					hosts[name+".local"] = true
				}
			}
		} else {
			hosts[lh] = true
		}
	}
	hostAllowed := func(h string) bool {
		if hosts[h] {
			return true
		}
		return anyIP && net.ParseIP(h) != nil
	}
	// The refusal names the hosts this server really allows.
	names := make([]string, 0, len(hosts)+1)
	for h := range hosts {
		if strings.Contains(h, ":") {
			h = "[" + h + "]"
		}
		names = append(names, h)
	}
	sort.Strings(names)
	if anyIP {
		names = append(names, "any IP address")
	}
	allowedHosts := strings.Join(names, ", ")
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !hostAllowed(hostOnly(r.Host)) {
			httputil.WriteError(w, http.StatusForbidden,
				"refused: Host "+r.Host+" is not a name of this server; clavesa ui answers only to "+allowedHosts+
					" (a guard against DNS rebinding). To allow another name, add its origin to "+AllowedOriginsEnv)
			return
		}
		switch r.Method {
		case http.MethodGet, http.MethodHead, http.MethodOptions:
			next.ServeHTTP(w, r)
			return
		}
		origin := r.Header.Get("Origin")
		if origin == "" {
			next.ServeHTTP(w, r)
			return
		}
		scheme := "http"
		if r.TLS != nil {
			scheme = "https"
		}
		own := scheme + "://" + strings.ToLower(r.Host)
		if o := normalizeOrigin(origin); o == own || allowed[o] {
			next.ServeHTTP(w, r)
			return
		}
		httputil.WriteError(w, http.StatusForbidden,
			"refused: "+r.Method+" "+r.URL.Path+" comes from the page at "+origin+", not from this server's own page ("+own+
				"); clavesa ui takes changes only from its own page. To allow another origin, set "+AllowedOriginsEnv)
	})
}
