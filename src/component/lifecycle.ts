import { v } from "convex/values";
import { internal } from "./_generated/api.js";
import { action, internalAction, type ActionCtx } from "./_generated/server.js";
import {
  boat,
  BoatApiError,
  errorMessage,
  isNotFound,
  sandboxPath,
  summarize,
  TRANSITIONAL,
  type BoatSandbox,
} from "./boat.js";
import { publicRecord, sandboxRecord, toPublic } from "./sandboxes.js";

// Explicit types below break the cycle: this module's functions are part of `internal`'s type.
type SandboxRecord = typeof sandboxRecord.type;
type PublicRecord = typeof publicRecord.type;
type Linked = SandboxRecord & { sandboxId: string };

/** `xlarge` needs Boat's $100/month plan or higher, else 403 machine_class_plan_required. */
const machineType = v.optional(
  v.union(v.literal("small"), v.literal("default"), v.literal("large"), v.literal("xlarge")),
);
const ttlSeconds = v.optional(v.union(v.number(), v.null()));
const envVars = v.optional(v.record(v.string(), v.string()));

/** Shared by create and fork. Boat validates the values; see its CreateSandboxRequest. */
const newSandboxOptions = {
  /** Key-value labels, at most 20. A fork never takes the source's labels. */
  labels: v.optional(v.record(v.string(), v.string())),
  /** false: Boat keeps no command or process output, process list or CPU/RAM samples. */
  monitoring: v.optional(v.boolean()),
  /** What the sandbox may connect to, and who may connect to it. Omitted: the environment's (fork: the source's). */
  network: v.optional(
    v.object({
      mode: v.optional(v.union(v.literal("open"), v.literal("deny"), v.literal("allow"), v.literal("environment"))),
      allow: v.optional(v.array(v.string())),
      inbound: v.optional(v.union(v.literal("open"), v.literal("boat-only"))),
      inboundAllow: v.optional(v.array(v.string())),
    }),
  ),
};

export const createOptions = v.object({
  ...newSandboxOptions,
  name: v.optional(v.string()),
  type: machineType,
  ttlSeconds,
  env: envVars,
  environment: v.optional(v.string()),
  noEnv: v.optional(v.boolean()),
  setupScript: v.optional(v.string()),
  from: v.optional(v.string()),
  /** false: never snapshot. Cheaper, but stop erases the disk and it cannot be resumed or forked. */
  snapshots: v.optional(v.boolean()),
  /** true: answer in ~1.5 s, or throw 503 no_ready_machine with nothing created or billed. */
  failFast: v.optional(v.boolean()),
  /** Organization sandboxes: who can use it from the start. Omitted: the organization's default. */
  visibility: v.optional(v.union(v.literal("private"), v.literal("shared"))),
  /** Ports to host on public URLs at create, like `host`. Their URLs come back as `hostedPorts`. Not with failFast. */
  hostedPorts: v.optional(
    v.array(
      v.object({
        port: v.number(),
        public: v.optional(v.boolean()),
        localhost: v.optional(v.boolean()),
        title: v.optional(v.string()),
      }),
    ),
  ),
  /** Written before the sandbox reports ready, and before `setupScript`, at its first start only. At most 256 KB. */
  files: v.optional(
    v.array(
      v.object({
        path: v.string(),
        content: v.string(),
        encoding: v.optional(v.union(v.literal("utf8"), v.literal("base64"))),
      }),
    ),
  ),
});

export const resumeOptions = v.object({
  failFast: v.optional(v.boolean()),
  type: machineType,
  ttlSeconds,
  env: envVars,
  environment: v.optional(v.string()),
  noEnv: v.optional(v.boolean()),
});

export const forkOptions = resumeOptions.extend(newSandboxOptions);

/** Boat's answer per `hostedPorts` entry: its URL (token-gated unless public), or why that port was not hosted. */
const hostedPort = v.object({
  port: v.number(),
  url: v.optional(v.string()),
  error: v.optional(v.string()),
  message: v.optional(v.string()),
});
type HostedPort = typeof hostedPort.type;

const identity = { ownerId: v.string(), key: v.string() };

/** The linked record for (ownerId, key), or a clear error. */
export async function requireLinked(ctx: ActionCtx, ownerId: string, key: string): Promise<Linked> {
  const record: SandboxRecord | null = await ctx.runQuery(internal.sandboxes.find, { ownerId, key });
  if (!record) throw new Error(`No Boat sandbox for key ${JSON.stringify(key)}`);
  if (!record.sandboxId) throw new Error(`Boat sandbox ${JSON.stringify(key)} is still being created`);
  if (record.state === "cancelled") {
    throw new Error(`Boat sandbox ${JSON.stringify(key)} was cancelled: ${record.lastError}. Destroy it to start over`);
  }
  return record as Linked;
}

async function sync(ctx: ActionCtx, record: SandboxRecord, sandbox: BoatSandbox): Promise<PublicRecord> {
  const synced: SandboxRecord | null = await ctx.runMutation(internal.sandboxes.sync, {
    id: record._id,
    sandbox: summarize(sandbox, record.sandbox?.name),
  });
  if (!synced) throw new Error(`Boat sandbox ${JSON.stringify(record.key)} was deleted meanwhile`);
  if (TRANSITIONAL.has(synced.state)) {
    await ctx.scheduler.runAfter(2_000, internal.lifecycle.settle, { id: record._id, attempt: 0 });
  }
  return toPublic(synced);
}

/** Run a Boat call for a record; a failure is written to the record so reactive UIs see it. */
async function tracked<T>(ctx: ActionCtx, record: SandboxRecord, call: () => Promise<T>) {
  try {
    return await call();
  } catch (error) {
    const gone = isNotFound(error);
    await ctx.runMutation(internal.sandboxes.fail, { id: record._id, error: errorMessage(error), gone });
    throw error;
  }
}

/**
 * POST with Boat's Idempotency-Key, waiting out a concurrent first attempt. Boat can hold one for up to 60 s (a create
 * with hostedPorts waits that long for its machine), so this retries for 60 s.
 */
async function idempotentPost(path: string, token: string, body: unknown) {
  for (let attempt = 0; ; attempt++) {
    try {
      return await boat<{ sandbox: BoatSandbox; id?: string; hostedPorts?: HostedPort[] }>("POST", path, {
        body,
        headers: { "Idempotency-Key": token },
      });
    } catch (error) {
      const inProgress = error instanceof BoatApiError && error.code === "idempotency_in_progress";
      if (!inProgress || attempt >= 30) throw error;
      await new Promise((resolve) => setTimeout(resolve, 2_000));
    }
  }
}

async function getSandbox(sandboxId: string) {
  return (await boat<{ sandbox: BoatSandbox }>("GET", sandboxPath(sandboxId))).sandbox;
}

/**
 * Create (or fork) into the record for (ownerId, key). The record is reserved first and its token is
 * Boat's Idempotency-Key, so a retry after a lost response gets the same sandbox, never a second one.
 */
async function provision(
  ctx: ActionCtx,
  ownerId: string,
  key: string,
  path: string,
  body: object,
  name?: string,
): Promise<PublicRecord & { hostedPorts?: HostedPort[] }> {
  const record: SandboxRecord = await ctx.runMutation(internal.sandboxes.reserve, {
    ownerId,
    key,
    token: crypto.randomUUID(),
  });
  if (record.state === "cancelled") return toPublic(record); // Boat removed it and now answers 404
  if (record.sandboxId) {
    const sandboxId = record.sandboxId;
    return await tracked(ctx, record, async () => sync(ctx, record, await getSandbox(sandboxId)));
  }
  return await tracked(ctx, record, async () => {
    let { sandbox, hostedPorts } = await idempotentPost(path, record.token, body);
    if (name) {
      try {
        ({ sandbox } = await boat<{ sandbox: BoatSandbox }>("PATCH", sandboxPath(sandbox.id), { body: { name } }));
      } catch (error) {
        await sync(ctx, record, sandbox); // keep the link: the sandbox exists and bills
        throw error;
      }
    }
    const synced = await sync(ctx, record, sandbox);
    if (!hostedPorts) return synced;
    // Returned, not cached: a URL that is not public carries its access token.
    return {
      ...synced,
      hostedPorts: hostedPorts.map(({ port, url, error, message }) => ({ port, url, error, message })),
    };
  });
}

export const create = action({
  args: { ...identity, options: v.optional(createOptions) },
  returns: publicRecord.extend({ hostedPorts: v.optional(v.array(hostedPort)) }),
  handler: async (ctx, args): Promise<PublicRecord & { hostedPorts?: HostedPort[] }> => {
    const { name, ...body } = args.options ?? {};
    return await provision(ctx, args.ownerId, args.key, "/sandboxes", body, name);
  },
});

/** Disk-level copy of a sandbox into a new record under `newKey`. Safe to retry: same newKey, same fork. */
export const fork = action({
  args: { ...identity, newKey: v.string(), options: v.optional(forkOptions) },
  returns: publicRecord,
  handler: async (ctx, args): Promise<PublicRecord> => {
    const source = await requireLinked(ctx, args.ownerId, args.key);
    return await provision(ctx, args.ownerId, args.newKey, sandboxPath(source.sandboxId, "/fork"), args.options ?? {});
  },
});

export const refresh = action({
  args: identity,
  returns: publicRecord,
  handler: async (ctx, args): Promise<PublicRecord> => {
    const record = await requireLinked(ctx, args.ownerId, args.key);
    return await tracked(ctx, record, async () => sync(ctx, record, await getSandbox(record.sandboxId)));
  },
});

export const stop = action({
  args: { ...identity, force: v.optional(v.boolean()) },
  returns: publicRecord,
  handler: async (ctx, args): Promise<PublicRecord> => {
    const record = await requireLinked(ctx, args.ownerId, args.key);
    return await tracked(ctx, record, async () => {
      const { sandbox } = await boat<{ sandbox: BoatSandbox }>("POST", sandboxPath(record.sandboxId, "/stop"), {
        body: args.force ? { force: true } : {},
      });
      return await sync(ctx, record, sandbox);
    });
  },
});

export const resume = action({
  args: { ...identity, options: v.optional(resumeOptions) },
  returns: publicRecord,
  handler: async (ctx, args): Promise<PublicRecord> => {
    const record = await requireLinked(ctx, args.ownerId, args.key);
    return await tracked(ctx, record, async () => {
      const { sandbox } = await boat<{ sandbox: BoatSandbox }>("POST", sandboxPath(record.sandboxId, "/resume"), {
        body: args.options ?? {},
      });
      return await sync(ctx, record, sandbox);
    });
  },
});

/**
 * Let every member of the paying organization use this sandbox. The creator's logins are wiped at its next
 * start, for good. `restartRequired`: it was running, so it stays view-only for teammates until stop + resume.
 */
export const share = action({
  args: identity,
  returns: v.object({ sandbox: publicRecord, restartRequired: v.boolean() }),
  handler: async (ctx, args): Promise<{ sandbox: PublicRecord; restartRequired: boolean }> => {
    const record = await requireLinked(ctx, args.ownerId, args.key);
    return await tracked(ctx, record, async () => {
      const r = await boat<{ sandbox: BoatSandbox; restartRequired?: boolean }>(
        "POST",
        sandboxPath(record.sandboxId, "/share"),
      );
      return { sandbox: await sync(ctx, record, r.sandbox), restartRequired: Boolean(r.restartRequired) };
    });
  },
});

/** Make a shared organization sandbox private again, at once. Its files and environment stay as they are. */
export const unshare = action({
  args: identity,
  returns: publicRecord,
  handler: async (ctx, args): Promise<PublicRecord> => {
    const record = await requireLinked(ctx, args.ownerId, args.key);
    return await tracked(ctx, record, async () => {
      const { sandbox } = await boat<{ sandbox: BoatSandbox }>("POST", sandboxPath(record.sandboxId, "/unshare"));
      return await sync(ctx, record, sandbox);
    });
  },
});

/** Permanently delete the sandbox and its snapshots, then forget the record. */
export const destroy = action({
  args: identity,
  returns: v.null(),
  handler: async (ctx, args): Promise<null> => {
    const record: SandboxRecord | null = await ctx.runQuery(internal.sandboxes.find, args);
    if (!record) return null;
    if (record.sandboxId) {
      const sandboxId = record.sandboxId;
      await tracked(ctx, record, async () => {
        try {
          await boat("DELETE", sandboxPath(sandboxId), {
            headers: { "X-Ascii-Confirm-Delete": sandboxId },
          });
        } catch (error) {
          if (!isNotFound(error)) throw error;
        }
      });
    }
    await ctx.runMutation(internal.sandboxes.remove, { id: record._id });
    return null;
  },
});

/** Follows a sandbox through provisioning/archiving so `get` and `list` stay live without the app polling. */
export const settle = internalAction({
  args: { id: v.id("sandboxes"), attempt: v.number() },
  returns: v.null(),
  handler: async (ctx, args): Promise<null> => {
    const record: SandboxRecord | null = await ctx.runQuery(internal.sandboxes.byId, { id: args.id });
    if (!record?.sandboxId || !TRANSITIONAL.has(record.state)) return null;
    let state = record.state;
    try {
      const synced: SandboxRecord | null = await ctx.runMutation(internal.sandboxes.sync, {
        id: record._id,
        sandbox: summarize(await getSandbox(record.sandboxId), record.sandbox?.name),
      });
      state = synced?.state ?? "gone";
    } catch (error) {
      const gone = isNotFound(error);
      await ctx.runMutation(internal.sandboxes.fail, { id: record._id, error: errorMessage(error), gone });
      if (gone) return null; // polling cannot bring it back
    }
    if (TRANSITIONAL.has(state) && args.attempt < 120) {
      const delay = args.attempt < 30 ? 2_000 : 10_000;
      await ctx.scheduler.runAfter(delay, internal.lifecycle.settle, { id: args.id, attempt: args.attempt + 1 });
    }
    return null;
  },
});
