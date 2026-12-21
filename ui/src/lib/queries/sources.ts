/**
 * sources.ts — the workspace source + credential registries (ADR-017
 * slices 1 and 2): list hooks, register/update mutations, attach, and the
 * guarded deletes.
 */

import { useQuery } from "@tanstack/react-query";
import { z } from "zod";

import { request } from "@/api/client";
import { requestDelete, requestParsed, requestVoid } from "./core";

// ---------------------------------------------------------------------------
// Sources — workspace input source registry (ADR-017 slice 1)
// ---------------------------------------------------------------------------

const SourceSpec = z.object({
  name: z.string(),
  kind: z.string(),
  url: z.string().optional().default(""),
  bucket: z.string().optional().default(""),
  prefix: z.string().optional().default(""),
  format: z.string().optional().default(""),
  credentials: z.string().optional().default(""),
  partitions: z.array(z.string()).optional().default([]),
  start_from: z.string().optional().default(""),
  manage_bucket_notifications: z.boolean().optional().default(false),
  no_trigger: z.boolean().optional().default(false),
  table: z.string().optional().default(""),
  stream: z.string().optional().default(""),
  region: z.string().optional().default(""),
  starting_position: z.string().optional().default(""),
  endpoint: z.string().optional().default(""),
  site_url: z.string().optional().default(""),
  search_type: z.string().optional().default(""),
  // kind=workspace (ADR-046 point 7): another workspace's output table.
  workspace: z.string().optional().default(""),
  producer_updated_at: z.string().optional().default(""),
});
export type SourceSpec = z.infer<typeof SourceSpec>;

// ---------------------------------------------------------------------------
// Credentials — workspace credentials registry (ADR-017 slice 2)
// ---------------------------------------------------------------------------

const CredentialSpec = z.object({
  name: z.string(),
  kind: z.string(),
  header_name: z.string().optional().default(""),
  value_prefix: z.string().optional().default(""),
  client_id: z.string().optional().default(""),
  secret: z.string(),
  backend: z.string().optional().default(""),
});
export type CredentialSpec = z.infer<typeof CredentialSpec>;

const CredentialsListResponse = z.object({
  credentials: z.array(CredentialSpec).default([]),
});

/** GET /api/credentials — registered credentials in this workspace. */
export function useCredentials() {
  return useQuery({
    queryKey: ["credentials"],
    queryFn: async () => {
      const raw = await request<unknown>("/credentials");
      return CredentialsListResponse.parse(raw);
    },
  });
}

/** POST /api/credentials — register a new credential. */
export async function registerCredential(spec: {
  name: string;
  kind?: string;
  header_name?: string;
  value_prefix?: string;
  client_id?: string;
  secret: string;
}): Promise<CredentialSpec> {
  return requestParsed("/credentials", CredentialSpec, {
    method: "POST",
    body: JSON.stringify({ kind: spec.kind ?? "header", ...spec }),
    errorLabel: "POST /credentials",
  });
}

const GoogleConnectStart = z.object({
  auth_url: z.string(),
  state: z.string(),
});
export type GoogleConnectStart = z.infer<typeof GoogleConnectStart>;

const GoogleConnectStatus = z.object({
  status: z.enum(["pending", "done", "error"]),
  credential: z.string().optional().default(""),
  error: z.string().optional().default(""),
});
export type GoogleConnectStatus = z.infer<typeof GoogleConnectStatus>;

/**
 * POST /api/credentials/google/start — start a Google connect. The server
 * listens on http://127.0.0.1:53682/callback (the redirect the OAuth
 * client registers) until the consent comes back or 5 minutes pass. The
 * client fields are optional: the server falls back to its env.
 */
export async function startGoogleConnect(body: {
  name: string;
  store?: "file" | "aws";
  client_id?: string;
  client_secret_env?: string;
  client_file?: string;
}): Promise<GoogleConnectStart> {
  return requestParsed("/credentials/google/start", GoogleConnectStart, {
    method: "POST",
    body: JSON.stringify(body),
    errorLabel: "POST /credentials/google/start",
  });
}

/** GET /api/credentials/google/status — how a started connect ended. */
export async function googleConnectStatus(
  state: string,
): Promise<GoogleConnectStatus> {
  const raw = await request<unknown>(
    `/credentials/google/status?state=${encodeURIComponent(state)}`,
  );
  return GoogleConnectStatus.parse(raw);
}

/**
 * DELETE /api/credentials/{name}. 409 carries `usages`; a delete that
 * leaves a Secrets Manager secret in AWS answers 200 with its ARN in
 * `left_secret_arn`.
 */
export async function deleteCredential(
  name: string,
  opts: { force?: boolean } = {},
): Promise<{ usages?: { source_name: string }[]; left_secret_arn?: string } | null> {
  const params = opts.force ? "?force=1" : "";
  return requestDelete(
    `/credentials/${encodeURIComponent(name)}${params}`,
    `DELETE /credentials/${name}`,
  );
}

const SourcesListResponse = z.object({
  sources: z.array(SourceSpec).default([]),
});

/** GET /api/sources — registered sources in this workspace. */
export function useSources() {
  return useQuery({
    queryKey: ["sources"],
    queryFn: async () => {
      const raw = await request<unknown>("/sources");
      return SourcesListResponse.parse(raw);
    },
  });
}

const ReadByResponse = z.object({
  tables: z.record(z.string(), z.array(z.string())).default({}),
});

/** GET /api/read-by: for each table of this workspace (<schema>.<table>),
 *  the workspaces whose kind=workspace sources read it (ADR-046 point 7). */
export function useReadBy() {
  return useQuery({
    queryKey: ["read-by"],
    queryFn: async () => ReadByResponse.parse(await request<unknown>("/read-by")).tables,
    staleTime: 60_000,
  });
}

/** POST /api/sources — register a new source. */
export async function registerSource(spec: {
  name: string;
  kind?: string;
  url?: string;
  bucket?: string;
  prefix?: string;
  format?: string;
  credentials?: string;
  partitions?: string[];
  start_from?: string;
  manage_bucket_notifications?: boolean;
  no_trigger?: boolean;
  table?: string;
  stream?: string;
  region?: string;
  starting_position?: string;
  endpoint?: string;
  site_url?: string;
  search_type?: string;
  workspace?: string;
}): Promise<SourceSpec> {
  // kind omitted on purpose — the server sniffs `s3://` vs `https://`
  // out of the URL field. Caller can still pass kind explicitly when
  // it knows.
  return requestParsed("/sources", SourceSpec, {
    method: "POST",
    body: JSON.stringify(spec),
    errorLabel: "POST /sources",
  });
}

/**
 * PUT /api/sources/{name} — overwrite an existing source's spec. The
 * name is the fixed registry key; renaming is a delete + re-register.
 */
export async function updateSource(
  name: string,
  spec: {
    name: string;
    kind?: string;
    url?: string;
    bucket?: string;
    prefix?: string;
    format?: string;
    credentials?: string;
    partitions?: string[];
    start_from?: string;
    manage_bucket_notifications?: boolean;
    no_trigger?: boolean;
    table?: string;
    stream?: string;
    region?: string;
    starting_position?: string;
    endpoint?: string;
    site_url?: string;
    search_type?: string;
    workspace?: string;
  },
): Promise<SourceSpec> {
  return requestParsed(`/sources/${encodeURIComponent(name)}`, SourceSpec, {
    method: "PUT",
    body: JSON.stringify(spec),
    errorLabel: `PUT /sources/${name}`,
  });
}

/**
 * POST /api/sources/{name}/attach — wire a registered source into a
 * transform's `inputs` map as `inputs[alias] = "sources.<name>"`. Returns
 * void (204 on success); body of the throw includes the server error
 * message on failure.
 */
export async function attachSource(
  name: string,
  body: { dir: string; to: string; alias?: string },
): Promise<void> {
  return requestVoid(`/sources/${encodeURIComponent(name)}/attach`, {
    method: "POST",
    body: JSON.stringify(body),
    errorLabel: `POST /sources/${name}/attach`,
    require204: true,
  });
}

/**
 * POST /api/pipeline/external-table/attach — wire a cross-pipeline or
 * external Glue table into a transform's `inputs` map as
 * `inputs[alias] = "<schema>.<table>"` (ADR-016 slice 2). HTTP twin of
 * the CLI `node connect --from-table` command. Returns the updated
 * graph on success.
 */
export async function attachExternalTable(body: {
  dir: string;
  ref: string;
  to: string;
  alias?: string;
}): Promise<void> {
  return requestVoid("/pipeline/external-table/attach", {
    method: "POST",
    body: JSON.stringify(body),
    errorLabel: "POST /pipeline/external-table/attach",
  });
}

/** DELETE /api/sources/{name}. Returns null on success, usage list on 409. */
export async function deleteSource(
  name: string,
  opts: { force?: boolean } = {},
): Promise<{ usages?: { pipeline_dir: string; node_ids: string[] }[] } | null> {
  const params = opts.force ? "?force=1" : "";
  return requestDelete(
    `/sources/${encodeURIComponent(name)}${params}`,
    `DELETE /sources/${name}`,
  );
}
