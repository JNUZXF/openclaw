import type { IncomingMessage, ServerResponse } from "node:http";
import { randomUUID } from "node:crypto";
import { createDefaultDeps } from "../cli/deps.js";
import { agentCommand } from "../commands/agent.js";
import { emitAgentEvent, onAgentEvent } from "../infra/agent-events.js";
import { defaultRuntime } from "../runtime.js";
import { authorizeGatewayConnect, type ResolvedGatewayAuth } from "./auth.js";
import {
  readJsonBodyOrError,
  sendJson,
  sendMethodNotAllowed,
  sendUnauthorized,
  setSseHeaders,
  writeDone,
} from "./http-common.js";
import { getBearerToken, resolveAgentIdForRequest, resolveSessionKey } from "./http-utils.js";

type AgentApiHttpOptions = {
  auth: ResolvedGatewayAuth;
  maxBodyBytes?: number;
  trustedProxies?: string[];
};

type AgentChatRequest = {
  message?: unknown;
  agentId?: unknown;
  sessionKey?: unknown;
  stream?: unknown;
};

function coerceRequest(val: unknown): AgentChatRequest {
  if (!val || typeof val !== "object") {
    return {};
  }
  return val as AgentChatRequest;
}

function writeSse(res: ServerResponse, data: unknown) {
  res.write(`data: ${JSON.stringify(data)}\n\n`);
}

export async function handleAgentApiHttpRequest(
  req: IncomingMessage,
  res: ServerResponse,
  opts: AgentApiHttpOptions,
): Promise<boolean> {
  const url = new URL(req.url ?? "/", `http://${req.headers.host || "localhost"}`);
  if (url.pathname !== "/api/chat") {
    return false;
  }

  if (req.method !== "POST") {
    sendMethodNotAllowed(res);
    return true;
  }

  const token = getBearerToken(req);
  const authResult = await authorizeGatewayConnect({
    auth: opts.auth,
    connectAuth: { token, password: token },
    req,
    trustedProxies: opts.trustedProxies,
  });
  if (!authResult.ok) {
    sendUnauthorized(res);
    return true;
  }

  const body = await readJsonBodyOrError(req, res, opts.maxBodyBytes ?? 1024 * 1024);
  if (body === undefined) {
    return true;
  }

  const payload = coerceRequest(body);
  const message = typeof payload.message === "string" ? payload.message.trim() : "";
  if (!message) {
    sendJson(res, 400, { ok: false, error: "Missing required field: `message`." });
    return true;
  }

  const stream = Boolean(payload.stream);
  const agentIdFromBody =
    typeof payload.agentId === "string" ? payload.agentId.trim() : undefined;
  const sessionKeyFromBody =
    typeof payload.sessionKey === "string" ? payload.sessionKey.trim() : undefined;

  const agentId = agentIdFromBody || resolveAgentIdForRequest({ req, model: undefined });
  const sessionKey =
    sessionKeyFromBody ||
    resolveSessionKey({ req, agentId, prefix: "agentapi" });

  const runId = `agentapi_${randomUUID()}`;
  const deps = createDefaultDeps();

  if (!stream) {
    try {
      const result = await agentCommand(
        {
          message,
          sessionKey,
          runId,
          deliver: false,
          messageChannel: "webchat",
          bestEffortDeliver: false,
        },
        defaultRuntime,
        deps,
      );

      const payloads = (result as { payloads?: Array<{ text?: string }> } | null)?.payloads;
      const content =
        Array.isArray(payloads) && payloads.length > 0
          ? payloads
              .map((p) => (typeof p.text === "string" ? p.text : ""))
              .filter(Boolean)
              .join("\n\n")
          : "";

      sendJson(res, 200, {
        ok: true,
        runId,
        content,
        sessionKey,
      });
    } catch (err) {
      sendJson(res, 500, { ok: false, error: String(err) });
    }
    return true;
  }

  // Streaming mode — SSE
  setSseHeaders(res);

  let closed = false;

  const unsubscribe = onAgentEvent((evt) => {
    if (evt.runId !== runId) {
      return;
    }
    if (closed) {
      return;
    }

    if (evt.stream === "assistant") {
      const delta = evt.data?.delta;
      const text = evt.data?.text;
      const content = typeof delta === "string" ? delta : typeof text === "string" ? text : "";
      if (!content) {
        return;
      }
      writeSse(res, { type: "delta", content, sessionKey });
      return;
    }

    if (evt.stream === "lifecycle") {
      const phase = evt.data?.phase;
      if (phase === "end" || phase === "error") {
        closed = true;
        unsubscribe();
        writeSse(res, { type: "done", sessionKey });
        writeDone(res);
        res.end();
      }
    }
  });

  req.on("close", () => {
    closed = true;
    unsubscribe();
  });

  void (async () => {
    try {
      const result = await agentCommand(
        {
          message,
          sessionKey,
          runId,
          deliver: false,
          messageChannel: "webchat",
          bestEffortDeliver: false,
        },
        defaultRuntime,
        deps,
      );

      if (closed) {
        return;
      }

      const payloads = (result as { payloads?: Array<{ text?: string }> } | null)?.payloads;
      const content =
        Array.isArray(payloads) && payloads.length > 0
          ? payloads
              .map((p) => (typeof p.text === "string" ? p.text : ""))
              .filter(Boolean)
              .join("\n\n")
          : "";

      if (content) {
        writeSse(res, { type: "delta", content, sessionKey });
      }
    } catch (err) {
      if (closed) {
        return;
      }
      writeSse(res, { type: "error", error: String(err), sessionKey });
      emitAgentEvent({
        runId,
        stream: "lifecycle",
        data: { phase: "error" },
      });
    } finally {
      if (!closed) {
        closed = true;
        unsubscribe();
        writeSse(res, { type: "done", sessionKey });
        writeDone(res);
        res.end();
      }
    }
  })();

  return true;
}
