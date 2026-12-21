import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFile, writeFile } from "node:fs/promises";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { patchMayaInfoEntrypoints } from "./prepare-maya-info-email-approval.mjs";

const hash = value => createHash("sha256").update(JSON.stringify(value)).digest("hex");
const canonical = value => value.files.map(({ name, type, source }) => ({ name, type, source }))
  .sort((a, b) => a.name.localeCompare(b.name));
const releaseName = "Maya voice information email approvals; no SMS deployment changes";

async function main([mode, projectFile, receiptFile, startAt]) {
  assert.ok(["preflight", "publish", "verify"].includes(mode) && projectFile && receiptFile && startAt);
  assert.equal(new Date(startAt).toISOString(), startAt);
  if (mode !== "verify") assert.ok(Date.parse(startAt) > Date.now(), "Cutover must exclude all existing calls");
  const { scriptId } = JSON.parse(await readFile(projectFile, "utf8"));
  const data = JSON.parse(await readFile(resolve(process.env.HOME, ".clasprc.json"), "utf8"));
  const auth = data.tokens.default;
  const tokenResponse = await fetch("https://oauth2.googleapis.com/token", {
    method: "POST", signal: AbortSignal.timeout(20000),
    body: new URLSearchParams({ client_id: auth.client_id, client_secret: auth.client_secret,
      refresh_token: auth.refresh_token, grant_type: "refresh_token" }),
  });
  assert.ok(tokenResponse.ok, "Apps Script OAuth HTTP " + tokenResponse.status);
  const { access_token: accessToken } = await tokenResponse.json();
  const upstream = new URL(process.env.GOOGLE_APPS_SCRIPT_WEBHOOK_URL);
  assert.equal(upstream.origin, "https://script.google.com");
  const voiceId = upstream.pathname.match(/^\/macros\/s\/([A-Za-z0-9_-]+)\/exec$/)?.[1];
  assert.ok(voiceId);
  async function api(path, method = "GET", body) {
    const response = await fetch("https://script.googleapis.com/v1/projects/" + scriptId + path, {
      method, headers: { Authorization: "Bearer " + accessToken, "Content-Type": "application/json" },
      signal: AbortSignal.timeout(30000), ...(body && { body: JSON.stringify(body) }),
    });
    assert.ok(response.ok, "Apps Script " + method + " HTTP " + response.status);
    return response.json();
  }
  const [listed, liveVoice, baselineSms, head] = await Promise.all([
    api("/deployments"), api("/deployments/" + voiceId), api("/content?versionNumber=401"), api("/content"),
  ]);
  assert.equal(liveVoice.deploymentConfig.versionNumber, 278, "Voice deployment changed");
  assert.ok(listed.deployments.some(x => x.deploymentConfig.versionNumber === 401), "SMS deployment changed");
  assert.ok(!listed.nextPageToken, "Incomplete deployment inventory");
  const existing = listed.deployments.filter(x => x.deploymentConfig.description === releaseName);
  assert.equal(existing.length, mode === "verify" ? 1 : 0, "Unexpected release inventory; reconcile before retrying");
  const base = canonical(baselineSms);
  if (mode !== "verify" && hash(base) !== hash(canonical(head))) throw Error("Editable Apps Script source diverged from immutable v401");
  const smsSource = base.find(f => f.name === "sms_chatbot")?.source;
  const postSource = base.find(f => f.name === "zz_unified_post")?.source;
  assert.ok(smsSource && postSource);
  const settings = JSON.parse(base.find(f => f.name === "appsscript")?.source ?? "{}");
  if (JSON.stringify(settings.webapp) !== JSON.stringify(
    JSON.parse(canonical(await api("/content?versionNumber=278")).find(f => f.name === "appsscript")?.source ?? "{}").webapp)) {
    throw Error("Web app access or execution configuration diverged");
  }
  let approval = await readFile(new URL("./maya-info-email-approval.js", import.meta.url), "utf8");
  const anchor = 'const MAYA_INFO_RELEASE_START_AT_ = "";';
  assert.equal(approval.split(anchor).length, 2);
  approval = approval.replace(anchor, "const MAYA_INFO_RELEASE_START_AT_ = " + JSON.stringify(startAt) + ";");
  const { post, sms } = patchMayaInfoEntrypoints(postSource, smsSource);
  const candidate = canonical({ files: [
    ...base.map(file => ({ ...file,
      source: file.name === "sms_chatbot" ? sms : file.name === "zz_unified_post" ? post : file.source })),
    { name: "maya-info-email-approval", type: "SERVER_JS", source: approval },
  ] });
  const versionInfo = { before: 278, sms: 401, startAt, sourceHash: hash(candidate),
    additions: ["maya-info-email-approval"], changes: ["sms_chatbot", "zz_unified_post"] };
  if (mode === "preflight") {
    console.log(JSON.stringify(versionInfo));
    return;
  }
  const deploymentDigest = entries => hash(entries.map(x => [x.deploymentId, x.deploymentConfig]).sort());
  let release = existing[0], priorDigest;
  if (mode === "publish") {
    assert.ok(Date.parse(startAt) > Date.now() + 60000, "Insufficient time before prospective cutover");
    priorDigest = deploymentDigest(listed.deployments);
    await writeFile(receiptFile + ".attempt", JSON.stringify({ ...versionInfo, priorDigest }) + "\n", { mode: 0o600, flag: "wx" });
    await api("/content", "PUT", { files: candidate });
    assert.equal(hash(canonical(await api("/content"))), hash(candidate), "Editable source readback mismatch");
    const created = await api("/versions", "POST", { description: releaseName });
    assert.equal(hash(canonical(await api("/content?versionNumber=" + created.versionNumber))), hash(candidate), "Immutable readback mismatch");
    release = await api("/deployments", "POST", {
      versionNumber: created.versionNumber, manifestFileName: liveVoice.deploymentConfig.manifestFileName, description: releaseName,
    });
  } else {
    const attempt = JSON.parse(await readFile(receiptFile + ".attempt", "utf8"));
    assert.equal(attempt.sourceHash, versionInfo.sourceHash);
    priorDigest = attempt.priorDigest;
  }
  assert.notEqual(release.deploymentId, voiceId);
  const version = release.deploymentConfig.versionNumber;
  assert.equal(hash(canonical(await api("/content?versionNumber=" + version))), hash(candidate), "Immutable readback mismatch");
  const finalList = await api("/deployments");
  assert.ok(!finalList.nextPageToken);
  const final = finalList.deployments.find(x => x.deploymentId === release.deploymentId);
  assert.ok(final, "New deployment is not in independent inventory");
  assert.equal(final.deploymentConfig.versionNumber, version);
  const web = final.entryPoints?.find(e => e.entryPointType === "WEB_APP")?.webApp;
  const previousWeb = liveVoice.entryPoints?.find(e => e.entryPointType === "WEB_APP")?.webApp;
  assert.ok(web && previousWeb && /^https:\/\/script\.google\.com\/macros\/s\/[A-Za-z0-9_-]+\/exec$/.test(web.url));
  assert.deepEqual(web.entryPointConfig, previousWeb.entryPointConfig, "Execution account or access settings changed");
  const others = finalList.deployments.filter(x => x.deploymentId !== release.deploymentId);
  if (priorDigest) assert.equal(deploymentDigest(others), priorDigest, "Other deployment changed");
  else assert.deepEqual(others.map(x => x.deploymentConfig.versionNumber ?? "HEAD").sort(), [111, 278, 401, 53, "HEAD"]);
  const result = { ...versionInfo, version, url: web.url, unchangedExistingDeployments: true,
    verifiedAt: new Date().toISOString() };
  await writeFile(receiptFile, JSON.stringify(result) + "\n", { mode: 0o600, flag: "wx" });
  console.log(JSON.stringify({ ...result, url: undefined }));
}

if (process.argv[1] && pathToFileURL(process.argv[1]).href === import.meta.url) {
  await main(process.argv.slice(2)).catch(error => {
    console.error(error instanceof assert.AssertionError && !error.message.startsWith("Apps Script")
      ? "Publication verification failed: " + error.message.split("\n")[0] : error.message.split("\n")[0]);
    process.exitCode = 1;
  });
}
