package api

import (
	"errors"
	"net/http"
	"os"
	"strings"

	"github.com/vesahyp/clavesa/internal/httputil"
)

// CredentialRegistry is the service-layer interface internal/api depends
// on for the credentials registry. Mirrors service.Service methods so
// internal/api stays free of an internal/service import.
type CredentialRegistry interface {
	AddCredential(spec CredentialSpec) (CredentialSpec, error)
	ListCredentials() ([]CredentialSpec, error)
	GetCredential(name string) (CredentialSpec, error)
	// DeleteCredential returns the ARN of an arn:aws:secretsmanager:
	// secret the delete leaves in AWS, or "".
	DeleteCredential(name string, force bool) (leftSecretARN string, err error)
	// StartGoogleConnect starts a Google connect: it binds the loopback
	// callback http://127.0.0.1:53682/callback, which finishes the connect
	// in the background, and returns the consent URL.
	StartGoogleConnect(req GoogleConnectRequest) (GoogleConnectStart, error)
	// GoogleConnectStatus reports a connect StartGoogleConnect began.
	GoogleConnectStatus(state string) (GoogleConnectStatus, bool)
}

// GoogleConnectRequest is the body of POST /credentials/google/start. The
// client fields are optional: the server falls back to its env
// (CLAVESA_GOOGLE_CLIENT_ID / CLAVESA_GOOGLE_CLIENT_SECRET).
type GoogleConnectRequest struct {
	Name            string `json:"name"`
	Store           string `json:"store,omitempty"`
	ClientID        string `json:"client_id,omitempty"`
	ClientSecretEnv string `json:"client_secret_env,omitempty"`
	ClientFile      string `json:"client_file,omitempty"`
}

// GoogleConnectStart is the answer of POST /credentials/google/start.
type GoogleConnectStart struct {
	AuthURL string `json:"auth_url"`
	State   string `json:"state"`
}

// GoogleConnectStatus is the answer of GET /credentials/google/status.
type GoogleConnectStatus struct {
	Status     string `json:"status"` // pending | done | error
	Credential string `json:"credential,omitempty"`
	Error      string `json:"error,omitempty"`
}

// ErrGooglePortBusy is what the bridge wraps a busy callback port in, so
// the handler answers 409 (a connect is already running).
var ErrGooglePortBusy = errors.New("google connect port busy")

// CredentialSpec mirrors credentials.Spec at the api boundary. The
// `secret` field carries only the *reference* (arn:/env:/file: prefix);
// secret material never crosses the API boundary.
type CredentialSpec struct {
	Name        string `json:"name"`
	Kind        string `json:"kind"`
	HeaderName  string `json:"header_name,omitempty"`
	ValuePrefix string `json:"value_prefix,omitempty"`
	// ClientID is the Databricks service principal application ID
	// (kind=databricks-oauth).
	ClientID string `json:"client_id,omitempty"`
	Secret   string `json:"secret"`
	// Backend is a derived discriminator (arn|env|file) the UI uses to
	// label the backend without re-parsing the prefix.
	Backend string `json:"backend,omitempty"`
}

// CredentialUsage names a source that references the credential.
type CredentialUsage struct {
	SourceName string `json:"source_name"`
}

// credentialInUseConflicter mirrors inUseConflicter for the credentials
// registry. The api cli bridge converts service.ErrCredentialInUse into
// an implementor of this interface.
type credentialInUseConflicter interface {
	error
	InUseUsages() []CredentialUsage
}

// CredentialsHandler serves the /credentials endpoints.
type CredentialsHandler struct {
	svc CredentialRegistry
}

// NewCredentialsHandler returns a handler wired to a service-layer registry.
func NewCredentialsHandler(svc CredentialRegistry) *CredentialsHandler {
	return &CredentialsHandler{svc: svc}
}

// RegisterRoutes mounts CRUD routes under the api mux.
func (h *CredentialsHandler) RegisterRoutes(mux httputil.Router) {
	mux.HandleFunc("GET /credentials", h.list)
	mux.HandleFunc("POST /credentials", h.register)
	mux.HandleFunc("GET /credentials/{name}", h.get)
	mux.HandleFunc("DELETE /credentials/{name}", h.delete)
	// Writes a credential: the read-only guard refuses it (ADR-032).
	mux.HandleFunc("POST /credentials/google/start", h.googleStart)
	mux.HandleFunc("GET /credentials/google/status", h.googleStatus)
}

func (h *CredentialsHandler) googleStart(w http.ResponseWriter, r *http.Request) {
	req, ok := httputil.DecodeJSON[GoogleConnectRequest](w, r)
	if !ok {
		return
	}
	if req.Name == "" {
		httputil.WriteError(w, http.StatusBadRequest, "name is required")
		return
	}
	start, err := h.svc.StartGoogleConnect(req)
	if err != nil {
		if errors.Is(err, ErrGooglePortBusy) {
			httputil.WriteError(w, http.StatusConflict, err.Error())
			return
		}
		httputil.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	httputil.WriteJSON(w, http.StatusOK, start)
}

func (h *CredentialsHandler) googleStatus(w http.ResponseWriter, r *http.Request) {
	state := r.URL.Query().Get("state")
	st, ok := h.svc.GoogleConnectStatus(state)
	if !ok {
		httputil.WriteError(w, http.StatusNotFound, "no Google connect with this state")
		return
	}
	httputil.WriteJSON(w, http.StatusOK, st)
}

type credentialsListResponse struct {
	Credentials []CredentialSpec `json:"credentials"`
}

func (h *CredentialsHandler) list(w http.ResponseWriter, r *http.Request) {
	list, err := h.svc.ListCredentials()
	if err != nil {
		httputil.WriteError(w, http.StatusInternalServerError, "list credentials: "+err.Error())
		return
	}
	httputil.WriteJSON(w, http.StatusOK, credentialsListResponse{Credentials: list})
}

func (h *CredentialsHandler) get(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	spec, err := h.svc.GetCredential(name)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			httputil.WriteError(w, http.StatusNotFound, "credential not found: "+name)
			return
		}
		httputil.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	httputil.WriteJSON(w, http.StatusOK, spec)
}

func (h *CredentialsHandler) register(w http.ResponseWriter, r *http.Request) {
	req, ok := httputil.DecodeJSON[CredentialSpec](w, r)
	if !ok {
		return
	}
	if req.Kind == "" {
		req.Kind = "header"
	}
	stored, err := h.svc.AddCredential(req)
	if err != nil {
		httputil.WriteServiceError(w, err, http.StatusBadRequest)
		return
	}
	httputil.WriteJSON(w, http.StatusOK, stored)
}

type deleteCredentialResponse struct {
	Usages []CredentialUsage `json:"usages,omitempty"`
	// LeftSecretARN is the Secrets Manager secret the delete left in
	// AWS; the UI's toast names it and the command that deletes it.
	LeftSecretARN string `json:"left_secret_arn,omitempty"`
}

func (h *CredentialsHandler) delete(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	force := r.URL.Query().Get("force") == "1"
	left, err := h.svc.DeleteCredential(name, force)
	if err == nil {
		if left != "" {
			httputil.WriteJSON(w, http.StatusOK, deleteCredentialResponse{LeftSecretARN: left})
			return
		}
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if errors.Is(err, os.ErrNotExist) {
		httputil.WriteError(w, http.StatusNotFound, "credential not found: "+name)
		return
	}
	if c, ok := err.(credentialInUseConflicter); ok {
		httputil.WriteJSON(w, http.StatusConflict, deleteCredentialResponse{Usages: c.InUseUsages()})
		return
	}
	if strings.Contains(err.Error(), "Databricks connection") {
		httputil.WriteError(w, http.StatusConflict, err.Error())
		return
	}
	httputil.WriteError(w, http.StatusInternalServerError, err.Error())
}
