import assert from "node:assert/strict";
import test from "node:test";
import type { sheets_v4 } from "googleapis";
import { createVoiceStartClaimStore, ownsVoiceStartClaim } from "../src/lib/voiceStartClaim";

function sharedSheets() {
  const records = new Map<number, sheets_v4.Schema$DeveloperMetadata>();
  let loseAcknowledgment = false;
  // Separate API clients use the same server, as two Render instances do.
  function client() {
    return {
      async batchUpdate(input: sheets_v4.Params$Resource$Spreadsheets$Batchupdate) {
        await new Promise(resolve => setImmediate(resolve));
        const requests = input.requestBody!.requests!;
        const creations = requests.map(body => body.createDeveloperMetadata?.developerMetadata);
        if (creations.every(Boolean)) {
          const ids = creations.map(record => record!.metadataId!);
          if (new Set(ids).size !== ids.length || ids.some(id => records.has(id))) throw { response: { status: 400 } };
          for (const record of creations) records.set(record!.metadataId!, structuredClone(record!));
          if (loseAcknowledgment) {
            loseAcknowledgment = false;
            throw new Error("synthetic lost acknowledgment after commit");
          }
          return { data: { replies: creations.map(developerMetadata => ({ createDeveloperMetadata: { developerMetadata } })) } };
        }
        return { data: { replies: requests.map(body => {
          const filter = body.deleteDeveloperMetadata!.dataFilter!.developerMetadataLookup!;
          const existing = records.get(filter.metadataId!);
          if (!existing || existing.metadataValue !== filter.metadataValue ||
              existing.metadataKey !== filter.metadataKey || existing.visibility !== filter.visibility) {
            return { deleteDeveloperMetadata: { deletedDeveloperMetadata: [] } };
          }
          records.delete(existing.metadataId!);
          return { deleteDeveloperMetadata: { deletedDeveloperMetadata: [existing] } };
        }) } };
      },
      developerMetadata: {
        async get({ metadataId }: { metadataId: number }) {
          const data = records.get(metadataId);
          if (!data) throw { response: { status: 404 } };
          return { data: structuredClone(data) };
        },
      },
    } as unknown as sheets_v4.Resource$Spreadsheets;
  }
  return { client, records, loseNextAck() { loseAcknowledgment = true; } };
}
const identity = { rowNumber: 500, attempt: 1, phone: "+12025550100" };

test("two independent instances, duplicate rows and attempt labels can send only one provider request for the phone", async () => {
  const sheet = sharedSheets();
  const first = createVoiceStartClaimStore(sheet.client(), "shared");
  const second = createVoiceStartClaimStore(sheet.client(), "shared");
  let providerCalls = 0;
  const send = async (store: typeof first, lead: typeof identity) => {
    const result = await store.acquire(lead);
    if (result.status === "won") providerCalls++;
    return result.status;
  };
  assert.deepEqual((await Promise.all([
    send(first, identity),
    send(second, { rowNumber: 501, attempt: 2, phone: "202-555-0100" }),
  ])).sort(), ["held", "won"]);
  assert.equal(providerCalls, 1);
  assert.equal(sheet.records.size, 2, "the losing batch must not leave an orphan row claim");
  assert.equal((await first.acquire({ ...identity, phone: "+12025550101" })).status, "held", "a changed phone cannot race an existing row");
  assert.equal((await first.acquire({ ...identity, rowNumber: 502, phone: "+12025550101" })).status, "won", "a different lead can proceed");
});

test("uncertain calls and lost claim acknowledgments stay held across restarts and clock changes", async () => {
  const sheet = sharedSheets();
  const first = createVoiceStartClaimStore(sheet.client(), "shared");
  sheet.loseNextAck();
  assert.equal((await first.acquire(identity, new Date("2026-12-18T19:00:00Z"))).status, "unavailable");
  const restarted = createVoiceStartClaimStore(sheet.client(), "shared");
  assert.equal((await restarted.acquire(identity, new Date("2027-01-18T19:00:00Z"))).status, "held");

  const separate = { ...identity, rowNumber: 502, phone: "+12025550102" };
  const owner = await first.acquire(separate);
  assert.equal(owner.status, "won");
  if (owner.status !== "won") throw new Error("expected ownership");
  assert.equal(await restarted.releaseResolved(separate, "different-request"), false);
  assert.equal((await restarted.acquire(separate)).status, "held");
  assert.equal(await restarted.releaseResolved(separate, owner.requestId), true);
  const next = await restarted.acquire({ ...separate, attempt: 2 });
  assert.equal(next.status, "won");
  assert.equal(await first.release(owner.claim), false, "stale release cannot erase the successor claim");
  assert.equal((await first.acquire(separate)).status, "held");
  assert.equal(ownsVoiceStartClaim(owner.claim, { ...separate, rowNumber: 501 }, owner.requestId), false);
});

test("the production probe uses an isolated record and leaves no metadata behind", async () => {
  const sheet = sharedSheets();
  const store = createVoiceStartClaimStore(sheet.client(), "shared");
  const result = await store.probe();
  assert.equal(result.ok, true);
  assert.equal(result.cleaned, true);
  assert.deepEqual(result.results.sort(), ["held", "won"]);
  assert.equal(sheet.records.size, 0);
});

test("a transient resolved-claim read retries and releases only the matching pair", async () => {
  const sheet = sharedSheets();
  const writer = createVoiceStartClaimStore(sheet.client(), "shared");
  const owner = await writer.acquire(identity);
  if (owner.status !== "won") throw new Error("expected ownership");

  const client = sheet.client();
  const get = client.developerMetadata.get;
  let reads = 0;
  Object.assign(client.developerMetadata, {
    get: async (...args: unknown[]) => {
      if (++reads === 1) throw { response: { status: 503 } };
      return Reflect.apply(get, client.developerMetadata, args);
    },
  });
  const recovery = createVoiceStartClaimStore(client, "shared");

  assert.equal(await recovery.releaseResolved(identity, owner.requestId), true);
  assert.equal(reads, 2);
  assert.equal(sheet.records.size, 0);
});
