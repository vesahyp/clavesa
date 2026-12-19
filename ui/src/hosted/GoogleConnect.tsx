/**
 * GoogleConnect — the hosted UI's Google connect (ADR-044). Hosted mode
 * only, lazy-loaded from main.tsx.
 *
 *   - ConnectGooglePanel, on a workspace's Credentials page: a credential
 *     name and "Connect Google". Shown only when the server says the
 *     connect is configured (GET /api/connect/google); the server checks
 *     the viewer's access to the workspace, the Origin and a sign-in
 *     from the last 5 minutes (else 403 with reauth, and the panel offers
 *     to sign in again).
 *   - GoogleConnectCallback, at /connect/google/callback (Google's
 *     redirect): forwards state and code to GET /api/connect/google/callback
 *     with the page's Bearer token, then shows the secret ARN and the two
 *     lines to run on the Mac. The token itself never reaches the page.
 */

import { useEffect, useState, type FormEvent } from "react";
import { useQuery } from "@tanstack/react-query";
import { Loader2 } from "lucide-react";
import { z } from "zod";

import { apiFetch, errorMessage } from "@/api/client";
import { CopyButton } from "@/components/CopyButton";
import { RootHeader, RootNav } from "@/components/RootNav";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { runtimeConfig } from "@/lib/runtimeConfig";

/** The SPA path Google redirects to; the OAuth client lists
 * https://<ui_domain> + this as its redirect URI. */
export const CONNECT_CALLBACK_PATH = "/connect/google/callback";

/** GET /api/connect/google: whether the server has an OAuth client. */
export function useGoogleConnectConfigured(): boolean {
  const { data } = useQuery({
    queryKey: ["connect-google-config"],
    queryFn: async () => {
      const res = await apiFetch("/connect/google", {}, "/api");
      if (!res.ok) return false;
      const j = (await res.json().catch(() => ({}))) as { configured?: unknown };
      return j.configured === true;
    },
    staleTime: 5 * 60_000,
    retry: false,
  });
  return data === true;
}

export function ConnectGooglePanel() {
  const configured = useGoogleConnectConfigured();
  const [name, setName] = useState("search-console");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [reauth, setReauth] = useState(false);

  if (!configured) return null;

  async function start(e: FormEvent) {
    e.preventDefault();
    setBusy(true);
    setError(null);
    setReauth(false);
    try {
      const res = await apiFetch("/connect/google/start", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ name: name.trim() }),
      });
      const text = await res.text();
      let j: { auth_url?: string; error?: string; reauth?: boolean } = {};
      try {
        j = JSON.parse(text);
      } catch {
        // not JSON: the raw text is the message
      }
      if (res.ok && j.auth_url) {
        window.location.assign(j.auth_url);
        return;
      }
      setReauth(j.reauth === true);
      setError(j.error ?? (text || `status ${res.status}`));
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    }
    setBusy(false);
  }

  async function signInAgain() {
    // Signing out shows the sign-in screen on this same page; once signed
    // in, the sign-in is fresh and Connect works.
    const auth = await import("./auth");
    auth.sessionLost();
  }

  return (
    <section
      data-testid="connect-google-panel"
      className="mx-auto w-full max-w-3xl px-4 pb-8 md:px-6"
      aria-labelledby="connect-google-title"
    >
      <form onSubmit={start} className="flex flex-col gap-3 rounded-md border border-border bg-card p-4">
        <h2 id="connect-google-title" className="text-sm font-semibold">
          Google Search Console
        </h2>
        <p className="text-sm text-muted-foreground">
          Connect a Google account for the search-console source of {runtimeConfig.workspace}. Google
          asks for read-only access to Search Console. The token goes straight into Secrets Manager
          in this AWS account; this page never sees it. You then run two lines on the Mac.
        </p>
        <div className="flex flex-col gap-2 sm:flex-row sm:items-end">
          <div className="flex flex-1 flex-col gap-1.5">
            <Label htmlFor="connect-google-name">Credential name</Label>
            <Input
              id="connect-google-name"
              data-testid="connect-google-name"
              value={name}
              onChange={(e) => setName(e.target.value)}
              required
              pattern="[a-z][a-z0-9_-]*"
              className="h-10 font-mono"
            />
          </div>
          <Button type="submit" data-testid="connect-google-start" disabled={busy} className="h-10">
            {busy && <Loader2 className="mr-2 h-4 w-4 animate-spin" />}
            Connect Google
          </Button>
        </div>
        {error && (
          <div data-testid="connect-google-start-error" role="alert" className="text-sm text-status-failed">
            {error}
          </div>
        )}
        {reauth && (
          <Button
            type="button"
            variant="outline"
            data-testid="connect-google-reauth"
            onClick={() => void signInAgain()}
            className="h-10 self-start"
          >
            Sign in again
          </Button>
        )}
      </form>
    </section>
  );
}

const ConnectResult = z.object({
  workspace: z.string(),
  credential: z.string(),
  secret_arn: z.string(),
  commands: z.array(z.string()),
});
type ConnectResult = z.infer<typeof ConnectResult>;

type CallbackState =
  | { kind: "working" }
  | { kind: "done"; result: ConnectResult }
  | { kind: "error"; message: string };

// One forward per page load, by state: StrictMode runs effects twice in
// development, and the server's state is one-shot.
const forwarded = new Map<string, Promise<CallbackState>>();

async function forward(query: string): Promise<CallbackState> {
  const res = await apiFetch(`/connect/google/callback?${query}`, {}, "/api");
  if (!res.ok) return { kind: "error", message: await errorMessage(res) };
  const parsed = ConnectResult.safeParse(await res.json().catch(() => null));
  if (!parsed.success) return { kind: "error", message: "The server's answer does not parse." };
  return { kind: "done", result: parsed.data };
}

export function GoogleConnectCallback() {
  const [state, setState] = useState<CallbackState>({ kind: "working" });

  useEffect(() => {
    const q = new URLSearchParams(window.location.search);
    const s = q.get("state") ?? "";
    // Only what the server needs; the code leaves the address bar and
    // the history at once.
    const keep = new URLSearchParams();
    for (const k of ["state", "code", "error"]) {
      const v = q.get(k);
      if (v !== null) keep.set(k, v);
    }
    if (window.location.search) window.history.replaceState(null, "", window.location.pathname);
    let p = forwarded.get(s);
    if (!p) {
      p = s
        ? forward(keep.toString())
        : Promise.resolve<CallbackState>({ kind: "error", message: "This page has no connect to finish. Start it again from the workspace's Credentials page." });
      forwarded.set(s, p);
    }
    let live = true;
    void p.then((st) => live && setState(st));
    return () => {
      live = false;
    };
  }, []);

  return (
    <div className="min-h-screen bg-background text-foreground">
      <RootHeader title="Connect Google" />
      <main
        data-testid="connect-google-callback"
        data-state={state.kind}
        className="mx-auto flex max-w-3xl flex-col gap-4 px-4 py-6 pb-[calc(4.75rem+env(safe-area-inset-bottom))] md:px-6 md:pb-6"
      >
        <h1 className="font-mono text-2xl font-semibold tracking-tight">Connect Google</h1>
        {state.kind === "working" && (
          <p className="flex items-center gap-2 text-sm text-muted-foreground">
            <Loader2 className="h-4 w-4 animate-spin" /> Storing the Google consent…
          </p>
        )}
        {state.kind === "error" && (
          <p data-testid="connect-google-error" role="alert" className="text-sm text-status-failed">
            {state.message}
          </p>
        )}
        {state.kind === "done" && <ConnectDone result={state.result} />}
      </main>
      <RootNav />
    </div>
  );
}

function ConnectDone({ result }: { result: ConnectResult }) {
  return (
    <div data-testid="connect-google-done" className="flex flex-col gap-4">
      <p className="text-sm">
        Google is connected for <span className="font-mono">{result.workspace}</span>. The token is in
        Secrets Manager:
      </p>
      <div className="flex items-start gap-2 rounded-md border border-border bg-card p-3">
        <code data-testid="connect-google-arn" className="min-w-0 flex-1 break-all font-mono text-xs">
          {result.secret_arn}
        </code>
        <CopyButton value={result.secret_arn} label="Copy the secret ARN" />
      </div>
      <p className="text-sm">
        Run these two lines on the Mac, in the workspace folder. In the second, put the Search Console
        property in place of <span className="font-mono">&lt;property&gt;</span> (for example{" "}
        <span className="font-mono">sc-domain:example.com</span>):
      </p>
      <ol className="flex flex-col gap-2">
        {result.commands.map((c) => (
          <li
            key={c}
            data-testid="connect-google-command"
            className="flex items-start gap-2 rounded-md border border-border bg-card p-3"
          >
            <code className="min-w-0 flex-1 break-all font-mono text-xs">{c}</code>
            <CopyButton value={c} label="Copy the command" />
          </li>
        ))}
      </ol>
      <a
        href={`/w/${encodeURIComponent(result.workspace)}/credentials`}
        data-testid="connect-google-back"
        className="text-sm text-muted-foreground underline-offset-4 hover:underline"
      >
        Back to {result.workspace}
      </a>
    </div>
  );
}
