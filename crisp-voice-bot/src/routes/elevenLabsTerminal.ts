import { timingSafeEqual } from "node:crypto";
import { setTimeout as wait } from "node:timers/promises";
import { Router, type Request, type Response } from "express";
import { assessElevenLabsTerminalPermission } from "../lib/elevenLabsTerminalPermission";
import { assessElevenLabsMailboxPermission, getMailboxQuietWaitMs } from "../lib/elevenLabsMailboxPermission";
import { getElevenLabsCallContextByConversationId } from "../lib/elevenLabsCallContext";
import { logger } from "../lib/logger";

export function createElevenLabsTerminalRouter(secret: string | undefined): Router {
  const router = Router();
  router.use((req: Request, res: Response, next) => {
    if (!secret) {
      res.status(503).json({ ok: false, permission: false, decision: "control_not_configured" });
      return;
    }
    const authorization = req.header("authorization");
    const provided = authorization?.startsWith("Bearer ") ? authorization.slice(7).trim() : req.header("x-crisp-elevenlabs-secret");
    const suppliedBytes = Buffer.from(provided ?? ""), expectedBytes = Buffer.from(secret);
    if (suppliedBytes.length !== expectedBytes.length || !timingSafeEqual(suppliedBytes, expectedBytes)) {
      res.status(401).json({ ok: false, permission: false, decision: "unauthorized" });
      return;
    }
    next();
  });
  router.post("/reset-ending", (_req: Request, res: Response) => {
    res.json({ ok: true, permission: false, decision: "reset" });
  });
  router.post("/validate-ending", (req: Request, res: Response) => {
    const result = assessElevenLabsTerminalPermission(req.body);
    res.status(result.ok ? 200 : 400).json(result);
  });
  router.post("/validate-mailbox", (req: Request, res: Response) => {
    const result = assessElevenLabsMailboxPermission(req.body, secret!);
    res.status(result.ok ? 200 : 400).json(result);
  });
  router.post("/wait-for-mailbox", async (req: Request, res: Response) => {
    const ms = getMailboxQuietWaitMs(req.body, secret!);
    if (ms === null) { res.status(409).json({ ok: false }); return; }
    const abort = new AbortController();
    res.once("close", () => abort.abort());
    try {
      await wait(ms, undefined, { signal: abort.signal });
      if (!abort.signal.aborted) res.json({ ok: true, recheck_required: true });
    } catch (error) {
      if (!abort.signal.aborted) throw error;
    }
  });
  router.post("/buyer-offer-review", async (req: Request, res: Response) => {
    const [{ config }, { captureMayaBuyerReview, mayaBuyerReviewResponse }] = await Promise.all([
      import("../lib/config"), import("../lib/mayaBuyerReview"),
    ]);
    const { conversation_id: conversationId, history } = req.body ?? {};
    const metadata = typeof conversationId === "string" ? getElevenLabsCallContextByConversationId(conversationId) : undefined;
    let saved = false;
    if (metadata && !config.testMode) {
      try {
        saved = await captureMayaBuyerReview({ conversationId, metadata }, history);
      } catch {
        logger.warn("Maya buyer offer review persistence unconfirmed", { rowNumber: metadata.rowNumber });
      }
    }
    res.json(mayaBuyerReviewResponse(saved));
  });
  router.get("/buyer-offer-review/status", async (_req, res, next) => {
    try {
      const { mayaBuyerReviewStatus } = await import("../lib/mayaBuyerReview");
      res.json({ ok: true, ...await mayaBuyerReviewStatus() });
    } catch (error) {
      next(error);
    }
  });
  return router;
}
