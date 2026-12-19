/**
 * Credentials — workspace credentials registry (ADR-017 slice 2).
 *
 * Lists registered credentials with kind, header, and the secret-backend
 * discriminator. Inline form to register a new header credential. Detail
 * never shows the secret material itself, only the reference (per ADR).
 */

import { useReadOnly } from "@/hooks/useReadOnly";
import { useEffect, useMemo, useRef, useState } from "react";
import { useQueryClient } from "@tanstack/react-query";
import { KeyRound, LogIn, Plus, Trash2 } from "lucide-react";
import { toast } from "sonner";

import { useChrome } from "@/components/PageChrome";
import { Button } from "@/components/ui/button";
import { Card, CardContent } from "@/components/ui/card";
import { Input } from "@/components/ui/input";
import { NativeSelect } from "@/components/ui/native-select";
import { RegistryList } from "@/pages/RegistryList";
import {
  deleteCredential,
  googleConnectStatus,
  registerCredential,
  startGoogleConnect,
  useCredentials,
  type CredentialSpec,
} from "@/lib/queries";

export function Credentials() {
  const readOnly = useReadOnly();
  const list = useCredentials();
  const qc = useQueryClient();
  const [showForm, setShowForm] = useState(false);
  const [showGoogle, setShowGoogle] = useState(false);

  // Free-text filter — case-insensitive over name, kind, secret backend,
  // header, and the secret reference.
  const [query, setQuery] = useState("");
  const q = query.trim().toLowerCase();
  const allCredentials = list.data?.credentials ?? [];
  const filtered = useMemo(() => {
    if (!q) return allCredentials;
    return allCredentials.filter((c) =>
      [c.name, c.kind, c.backend, c.header_name, c.secret].some((f) =>
        (f ?? "").toLowerCase().includes(q),
      ),
    );
  }, [allCredentials, q]);

  useChrome(
    useMemo(
      () => ({
        breadcrumbs: [{ label: "Credentials", to: "/credentials" }],
        trailing: readOnly ? undefined : (
          <div className="flex gap-2">
            <Button
              size="sm"
              variant={showGoogle ? "secondary" : "outline"}
              onClick={() => setShowGoogle((v) => !v)}
              data-testid="connect-google"
            >
              <LogIn className="mr-1 h-4 w-4" />
              {showGoogle ? "Close" : "Connect Google"}
            </Button>
            <Button
              size="sm"
              variant={showForm ? "secondary" : "default"}
              onClick={() => setShowForm((v) => !v)}
            >
              <Plus className="mr-1 h-4 w-4" />
              {showForm ? "Cancel" : "Register credential"}
            </Button>
          </div>
        ),
      }),
      [showForm, showGoogle, readOnly],
    ),
  );

  return (
    <div className="mx-auto w-full max-w-6xl px-6 py-8">
        <div className="mb-6">
          <h1 className="font-mono text-2xl font-semibold tracking-tight">
            Credentials
          </h1>
          <p className="mt-1 text-sm text-muted-foreground">
            Named secrets for outbound auth. Sources reference credentials
            by name; the secret material itself is never stored here, only
            the reference (
            <code className="rounded bg-muted px-1 py-0.5 font-mono text-xs">
              env:VAR
            </code>
            ,{" "}
            <code className="rounded bg-muted px-1 py-0.5 font-mono text-xs">
              file:&lt;rel&gt;
            </code>
            , or{" "}
            <code className="rounded bg-muted px-1 py-0.5 font-mono text-xs">
              arn:aws:secretsmanager:…
            </code>
            ).
          </p>
        </div>

        {showGoogle && (
          <ConnectGoogleForm
            onConnected={() => {
              void qc.invalidateQueries({ queryKey: ["credentials"] });
            }}
          />
        )}

        {showForm && (
          <RegisterForm
            onDone={() => {
              setShowForm(false);
              void qc.invalidateQueries({ queryKey: ["credentials"] });
            }}
          />
        )}

        <RegistryList
          query={list}
          items={allCredentials}
          filtered={filtered}
          search={query}
          onSearchChange={setQuery}
          searchPlaceholder="Filter credentials…"
          noun="credentials"
          empty={<EmptyState onAdd={() => setShowForm(true)} />}
          showEmpty={!showForm}
          renderItem={(c) => (
            <CredentialRow
              key={c.name}
              spec={c}
              onDeleted={() =>
                qc.invalidateQueries({ queryKey: ["credentials"] })
              }
            />
          )}
        />
    </div>
  );
}

type ConnectState =
  | { phase: "idle" }
  | { phase: "pending"; authURL: string; state: string }
  | { phase: "done"; credential: string }
  | { phase: "error"; message: string };

// ConnectGoogleForm is the UI twin of `clavesa credential connect-google`
// (ADR-015): the server listens on http://127.0.0.1:53682/callback, the
// consent page opens in a new tab, and this form polls how it ended.
function ConnectGoogleForm({ onConnected }: { onConnected: () => void }) {
  const [name, setName] = useState("gsc");
  const [store, setStore] = useState<"file" | "aws">("file");
  const [clientFile, setClientFile] = useState("");
  const [clientId, setClientId] = useState("");
  const [clientSecretEnv, setClientSecretEnv] = useState("");
  const [st, setSt] = useState<ConnectState>({ phase: "idle" });
  const timer = useRef<number | null>(null);

  useEffect(() => {
    return () => {
      if (timer.current !== null) window.clearInterval(timer.current);
    };
  }, []);

  async function start() {
    try {
      const res = await startGoogleConnect({
        name,
        store,
        client_file: clientFile.trim() || undefined,
        client_id: clientId.trim() || undefined,
        client_secret_env: clientSecretEnv.trim() || undefined,
      });
      setSt({ phase: "pending", authURL: res.auth_url, state: res.state });
      window.open(res.auth_url, "_blank", "noopener");
      if (timer.current !== null) window.clearInterval(timer.current);
      timer.current = window.setInterval(async () => {
        try {
          const s = await googleConnectStatus(res.state);
          if (s.status === "pending") return;
          if (timer.current !== null) window.clearInterval(timer.current);
          timer.current = null;
          if (s.status === "done") {
            setSt({ phase: "done", credential: s.credential });
            onConnected();
          } else {
            setSt({ phase: "error", message: s.error });
          }
        } catch (e) {
          if (timer.current !== null) window.clearInterval(timer.current);
          timer.current = null;
          setSt({ phase: "error", message: e instanceof Error ? e.message : String(e) });
        }
      }, 1500);
    } catch (e) {
      setSt({ phase: "error", message: e instanceof Error ? e.message : String(e) });
    }
  }

  const busy = st.phase === "pending";
  return (
    <Card className="mb-6" data-testid="connect-google-form">
      <CardContent className="space-y-3 p-6">
        <p className="text-sm">
          Connect a Google account for a Search Console source. The consent
          page opens in a new tab; the refresh token is stored as a{" "}
          <code className="font-mono text-xs">google-oauth</code> credential.
        </p>
        <div className="grid gap-3 sm:grid-cols-2">
          <Input
            placeholder="credential name (e.g. gsc)"
            value={name}
            onChange={(e) => setName(e.target.value)}
            disabled={busy}
            data-testid="connect-google-name-input"
          />
          <NativeSelect
            aria-label="store"
            value={store}
            onChange={(e) => setStore(e.target.value as "file" | "aws")}
            disabled={busy}
            data-testid="connect-google-store-select"
          >
            <option value="file">file (.clavesa/credentials, local runs)</option>
            <option value="aws">aws (Secrets Manager, cloud deploys)</option>
          </NativeSelect>
          <Input
            placeholder="OAuth client JSON path (optional)"
            value={clientFile}
            onChange={(e) => setClientFile(e.target.value)}
            disabled={busy}
            className="font-mono text-xs sm:col-span-2"
            data-testid="connect-google-client-file-input"
          />
          <Input
            placeholder="client ID (optional)"
            value={clientId}
            onChange={(e) => setClientId(e.target.value)}
            disabled={busy}
            className="font-mono text-xs"
          />
          <Input
            placeholder="env var with the client secret (optional)"
            value={clientSecretEnv}
            onChange={(e) => setClientSecretEnv(e.target.value)}
            disabled={busy}
            className="font-mono text-xs"
          />
        </div>
        <div className="flex items-center justify-between gap-3">
          <p className="text-xs text-muted-foreground">
            Without a client file or ID, the server uses{" "}
            <code className="font-mono">CLAVESA_GOOGLE_CLIENT_ID</code> and{" "}
            <code className="font-mono">CLAVESA_GOOGLE_CLIENT_SECRET</code>.
          </p>
          <Button
            onClick={start}
            disabled={busy || !name}
            data-testid="connect-google-start"
          >
            {busy ? "Waiting for Google…" : "Connect"}
          </Button>
        </div>
        {st.phase !== "idle" && (
          <div
            className="rounded-md border border-border p-3 text-sm"
            data-testid="connect-google-status"
            data-status={st.phase}
          >
            {st.phase === "pending" && (
              <>
                Waiting for the consent (up to 5 minutes). If no tab opened,{" "}
                <a
                  href={st.authURL}
                  target="_blank"
                  rel="noreferrer"
                  className="underline"
                >
                  open the consent page
                </a>
                .
              </>
            )}
            {st.phase === "done" && (
              <>
                Connected <span className="font-mono">{st.credential}</span>.
                Next, on the Sources page, register a Google Search Console
                source with this credential, or{" "}
                <code className="font-mono text-xs">
                  clavesa source add &lt;name&gt; --kind search-console
                  --site-url sc-domain:&lt;domain&gt; --credentials{" "}
                  {st.credential}
                </code>
                .
              </>
            )}
            {st.phase === "error" && (
              <span className="text-destructive">Connect failed: {st.message}</span>
            )}
          </div>
        )}
      </CardContent>
    </Card>
  );
}

type CredentialKind = "header" | "databricks-oauth";

function RegisterForm({ onDone }: { onDone: () => void }) {
  const [kind, setKind] = useState<CredentialKind>("header");
  const [name, setName] = useState("");
  const [headerName, setHeaderName] = useState("Authorization");
  const [valuePrefix, setValuePrefix] = useState("Bearer ");
  const [clientId, setClientId] = useState("");
  const [secret, setSecret] = useState("");
  const [busy, setBusy] = useState(false);

  const isDatabricks = kind === "databricks-oauth";
  const ready = !!name && !!secret && (isDatabricks ? !!clientId : !!headerName);

  async function submit() {
    if (!ready) return;
    setBusy(true);
    try {
      const stored = await registerCredential(
        isDatabricks
          ? { name, kind, client_id: clientId, secret }
          : {
              name,
              kind,
              header_name: headerName,
              value_prefix: valuePrefix,
              secret,
            },
      );
      toast.success(`Registered ${stored.name} (${stored.backend})`);
      onDone();
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(false);
    }
  }

  return (
    <Card className="mb-6">
      <CardContent className="space-y-3 p-6">
        <div className="grid gap-3 sm:grid-cols-2">
          <NativeSelect
            aria-label="kind"
            data-testid="credential-kind-select"
            value={kind}
            onChange={(e) => setKind(e.target.value as CredentialKind)}
            disabled={busy}
          >
            <option value="header">header (source fetch)</option>
            <option value="databricks-oauth">
              databricks-oauth (Unity Catalog publish)
            </option>
          </NativeSelect>
          <Input
            placeholder={isDatabricks ? "name (e.g. dbx-sp)" : "name (e.g. stripe)"}
            data-testid="credential-name-input"
            value={name}
            onChange={(e) => setName(e.target.value)}
            disabled={busy}
          />
        </div>
        {isDatabricks ? (
          <div className="grid gap-3 sm:grid-cols-2">
            <Input
              placeholder="client ID (service principal application ID)"
              data-testid="credential-client-id-input"
              value={clientId}
              onChange={(e) => setClientId(e.target.value)}
              disabled={busy}
            />
            <Input
              placeholder="secret reference (env:DATABRICKS_CLIENT_SECRET)"
              data-testid="credential-secret-input"
              value={secret}
              onChange={(e) => setSecret(e.target.value)}
              disabled={busy}
            />
          </div>
        ) : (
          <>
            <div className="grid gap-3 sm:grid-cols-2">
              <Input
                placeholder="header (e.g. Authorization)"
                value={headerName}
                onChange={(e) => setHeaderName(e.target.value)}
                disabled={busy}
              />
              <Input
                placeholder='value prefix (e.g. "Bearer ")'
                value={valuePrefix}
                onChange={(e) => setValuePrefix(e.target.value)}
                disabled={busy}
              />
            </div>
            <Input
              placeholder="secret reference (env:STRIPE_KEY)"
              data-testid="credential-secret-input"
              value={secret}
              onChange={(e) => setSecret(e.target.value)}
              disabled={busy}
            />
          </>
        )}
        <div className="flex items-center justify-between">
          <p className="text-xs text-muted-foreground">
            Backends: <code className="font-mono">env:VAR</code>,{" "}
            <code className="font-mono">file:&lt;rel&gt;</code>, or{" "}
            <code className="font-mono">arn:aws:secretsmanager:…</code>.
            Local-only backends fail at orchestration emit for cloud
            deploys.
          </p>
          <Button
            data-testid="credential-register-button"
            onClick={submit}
            disabled={busy || !ready}
          >
            Register
          </Button>
        </div>
      </CardContent>
    </Card>
  );
}

function CredentialRow({
  spec,
  onDeleted,
}: {
  spec: CredentialSpec;
  onDeleted: () => void;
}) {
  const [busy, setBusy] = useState(false);
  const readOnly = useReadOnly();

  // A secret in Secrets Manager stays in AWS: the toast names it and the
  // command that deletes it, and stays until closed.
  function deleted(leftSecretARN?: string) {
    if (leftSecretARN) {
      toast.success(`Deleted ${spec.name}`, {
        description: `The secret ${leftSecretARN} stays in Secrets Manager. Delete it with: aws secretsmanager delete-secret --secret-id ${leftSecretARN}`,
        duration: Infinity,
        closeButton: true,
      });
    } else {
      toast.success(`Deleted ${spec.name}`);
    }
    onDeleted();
  }

  async function remove() {
    setBusy(true);
    try {
      const res = await deleteCredential(spec.name);
      if (res?.usages?.length) {
        const usedBy = res.usages.map((u) => u.source_name).join(", ");
        if (window.confirm(`In use by sources: ${usedBy}\n\nDelete anyway?`)) {
          const forced = await deleteCredential(spec.name, { force: true });
          deleted(forced?.left_secret_arn);
        }
      } else {
        deleted(res?.left_secret_arn);
      }
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(false);
    }
  }

  return (
    <li>
      <Card>
        <CardContent className="flex items-center gap-3 p-4">
          <KeyRound className="h-4 w-4 flex-shrink-0 text-muted-foreground" />
          <div className="min-w-0 flex-1">
            <div className="flex items-center gap-2">
              <span className="font-mono font-medium">{spec.name}</span>
              <span className="rounded bg-muted px-1.5 py-0.5 font-mono text-xs text-muted-foreground">
                {spec.kind}
              </span>
              {spec.backend && (
                <span className="rounded bg-muted px-1.5 py-0.5 font-mono text-xs text-muted-foreground">
                  {spec.backend}
                </span>
              )}
            </div>
            <code className="break-all font-mono text-xs text-muted-foreground">
              {spec.kind === "databricks-oauth"
                ? `client ${spec.client_id} → `
                : spec.kind === "google-oauth"
                  ? "Google refresh token → "
                  : `${spec.header_name}${spec.value_prefix ? `: ${spec.value_prefix}…` : ""} → `}
              {spec.secret}
            </code>
          </div>
          {!readOnly && (
            <Button
              variant="ghost"
              size="icon"
              onClick={remove}
              disabled={busy}
              aria-label={`Delete credential ${spec.name}`}
            >
              <Trash2 className="h-4 w-4" />
            </Button>
          )}
        </CardContent>
      </Card>
    </li>
  );
}

function EmptyState({ onAdd }: { onAdd: () => void }) {
  const readOnly = useReadOnly();
  return (
    <Card>
      <CardContent className="flex flex-col items-start gap-3 p-6 text-sm">
        <div className="flex items-center gap-2">
          <KeyRound className="h-5 w-5 text-muted-foreground" />
          <span className="font-medium">No credentials registered yet</span>
        </div>
        <p className="text-muted-foreground">
          Register a credential to authenticate outbound source fetches —
          API keys, Bearer tokens. The CLI equivalent is{" "}
          <code className="rounded bg-muted px-1 py-0.5 font-mono text-xs">
            clavesa credential register &lt;name&gt; --header
            Authorization --value-prefix "Bearer " --secret env:KEY
          </code>
          .
        </p>
        {!readOnly && (
          <Button size="sm" onClick={onAdd}>
            <Plus className="mr-1 h-4 w-4" />
            Register credential
          </Button>
        )}
      </CardContent>
    </Card>
  );
}
