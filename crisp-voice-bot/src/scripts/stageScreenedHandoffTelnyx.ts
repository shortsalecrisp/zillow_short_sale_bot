import { createHash } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import path from "node:path";
import { RETURN_CALL_NUMBER } from "../lib/returnCallFlow";
import { screenedHandoffIngressKey } from "../lib/screenedLiveHandoff";

const NAME = "Crisp Maya Screened Cell Handoff";
const SUBDOMAIN = "crisp-maya-handoff-7e9a";
const HOST = SUBDOMAIN + ".sip.telnyx.com";
const BASE = "https://crisp-voice-bot.onrender.com";

async function main() {
  const [operation, output] = process.argv.slice(2);
  const apiKey = process.env.TELNYX_API_KEY;
  const secret = process.env.ELEVENLABS_TOOL_SECRET;
  const voiceProfile = process.env.TELNYX_OUTBOUND_VOICE_PROFILE_ID;
  if (!["plan", "stage"].includes(operation) || !output || !apiKey || !secret || secret.length < 32 || !voiceProfile) {
    throw new Error("Provide plan/stage, an evidence folder and the configured Telnyx and tool credentials");
  }
  const request = async (route: string, write?: unknown) => {
    const r = await fetch("https://api.telnyx.com/v2/" + route, { method: write ? "POST" : "GET",
      headers: { Authorization: "Bearer " + apiKey, ...(write ? { "Content-Type": "application/json" } : {}) },
      ...(write ? { body: JSON.stringify(write) } : {}), signal: AbortSignal.timeout(15_000) });
    if (!r.ok) throw new Error(`Telnyx HTTP ${r.status}; inspect account before repeating any write`);
    return await r.json();
  };
  const listing = async () => {
    const response = await request("texml_applications?page%5Bsize%5D=100");
    if (!Array.isArray(response.data) || Number(response.meta?.total_results) !== response.data.length) {
      throw new Error("A complete TeXML application listing is required");
    }
    return response.data as Array<{ id: string; friendly_name: string; inbound?: { sip_subdomain?: string } }>;
  };
  const currentNumber = async () => {
    const result = await request("phone_numbers?filter%5Bphone_number%5D=" + encodeURIComponent(RETURN_CALL_NUMBER));
    const matches = result.data.filter((item: { phone_number: string }) => item.phone_number === RETURN_CALL_NUMBER);
    if (matches.length !== 1 || !matches[0].connection_id) throw new Error("Cannot prove the existing return-call number binding");
    return { id: matches[0].id, connectionId: matches[0].connection_id };
  };
  const existing = await listing(), returnLine = await currentNumber();
  if (existing.some(app => app.friendly_name === NAME || app.inbound?.sip_subdomain === SUBDOMAIN)) {
    throw new Error("A screened-handoff app already exists; verify that resource instead of creating a duplicate");
  }
  const voiceUrl = new URL(BASE + "/live-handoffs/incoming");
  voiceUrl.searchParams.set("key", screenedHandoffIngressKey(secret, HOST));
  const specification = {
    friendly_name: NAME, active: false, voice_url: voiceUrl.toString(), voice_method: "post",
    first_command_timeout: true, first_command_timeout_secs: 15,
    inbound: { sip_subdomain: SUBDOMAIN, sip_subdomain_receive_settings: "only_my_connections", channel_limit: 1 },
    outbound: { outbound_voice_profile_id: voiceProfile, channel_limit: 1 },
  };
  const hash = createHash("sha256").update(JSON.stringify(specification)).digest("hex");
  const plan = { name: NAME, host: HOST, hash, active: false, existingReturnBinding: returnLine, numberPurchase: false, callsPlaced: false };
  await mkdir(output, { recursive: true, mode: 0o700 });
  const planPath = path.join(output, "texml-plan.json");
  if (operation === "plan") {
    await writeFile(planPath, JSON.stringify(plan, null, 2), { flag: "wx", mode: 0o600 });
    console.log(JSON.stringify(plan));
    return;
  }
  if (JSON.stringify(JSON.parse(await readFile(planPath, "utf8"))) !== JSON.stringify(plan)) throw new Error("Staged plan drift");
  await writeFile(path.join(output, "texml-create-attempt.json"), JSON.stringify({ hash, status: "attempted_do_not_repeat" }), { flag: "wx", mode: 0o600 });
  const response = await request("texml_applications", specification);
  const id = response.data?.id;
  if (typeof id !== "string" || !/^\d{10,30}$/.test(id) || id === returnLine.connectionId) throw new Error("Missing dedicated application receipt");
  await writeFile(path.join(output, "texml-created.json"), JSON.stringify({ id, status: "readback_required" }), { flag: "wx", mode: 0o600 });
  const { data: readback } = await request("texml_applications/" + id);
  const original = await currentNumber();
  if (readback.id !== id || readback.active !== false || readback.friendly_name !== NAME ||
      readback.voice_url !== specification.voice_url || readback.voice_method !== "post" ||
      readback.inbound?.sip_subdomain !== SUBDOMAIN ||
      readback.inbound?.sip_subdomain_receive_settings !== "only_my_connections" ||
      readback.inbound?.channel_limit !== 1 || readback.outbound?.channel_limit !== 1 ||
      readback.outbound?.outbound_voice_profile_id !== voiceProfile ||
      JSON.stringify(original) !== JSON.stringify(returnLine)) throw new Error("Dedicated staged app readback differed; do not activate");
  const receipt = { ...plan, applicationId: id, verifiedAt: new Date().toISOString(), returnLineUnchanged: true };
  await writeFile(path.join(output, "texml-receipt.json"), JSON.stringify(receipt, null, 2), { flag: "wx", mode: 0o600 });
  console.log(JSON.stringify(receipt));
}

void main().catch((error: unknown) => {
  console.error(error instanceof Error ? error.message : "Screened handoff staging failed");
  process.exitCode = 1;
});
