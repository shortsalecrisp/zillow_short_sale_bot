import { createHash } from "node:crypto";
import { readWithSheetsQuota } from "./sheetsReadQuota";
import { config } from "./config";
import { getGoogleSheetsClient } from "./googleSheets";

let ensuredStateSheet: Promise<void> | undefined;

function quoteSheetName(name: string): string {
  return `'${name.replace(/'/g, "''")}'`;
}

async function ensureStateSheetExists(): Promise<void> {
  if (ensuredStateSheet) {
    return ensuredStateSheet;
  }

  ensuredStateSheet = (async () => {
    const sheets = await getGoogleSheetsClient();
    const spreadsheetId = config.googleSheets.sheetId;
    const title = config.gmailImporters.stateSheetName;
    const spreadsheet = await readWithSheetsQuota(() => sheets.spreadsheets.get({
      spreadsheetId,
      fields: "sheets.properties.title",
    }));
    const exists = (spreadsheet.data.sheets ?? []).some((sheet) => sheet.properties?.title === title);

    if (!exists) {
      await sheets.spreadsheets.batchUpdate({
        spreadsheetId,
        requestBody: {
          requests: [{ addSheet: { properties: { title } } }],
        },
      });
    }

    const range = `${quoteSheetName(title)}!A1:C1`;
    const header = await readWithSheetsQuota(() => sheets.spreadsheets.values.get({ spreadsheetId, range }));
    const first = header?.data.values?.[0] ?? [];
    if (first[0] !== "key" || first[1] !== "json" || first[2] !== "updated_at") {
      await sheets.spreadsheets.values.update({
        spreadsheetId,
        range,
        valueInputOption: "RAW",
        requestBody: { values: [["key", "json", "updated_at"]] },
      });
    }
  })();

  try {
    return await ensuredStateSheet;
  } catch (error) {
    ensuredStateSheet = undefined;
    throw error;
  }
}

async function readStateRows(): Promise<string[][]> {
  await ensureStateSheetExists();
  const sheets = await getGoogleSheetsClient();
  const response = await readWithSheetsQuota(() => sheets.spreadsheets.values.get({
    spreadsheetId: config.googleSheets.sheetId,
    range: `${quoteSheetName(config.gmailImporters.stateSheetName)}!A:C`,
  }));
  return (response.data.values ?? []) as string[][];
}

export function parseGmailImportState<T>(serialized: string, fallback: T, strict = false): T {
  try {
    return JSON.parse(serialized) as T;
  } catch {
    if (strict) throw new Error("Invalid persisted BotState JSON; manual review required");
    return fallback;
  }
}

export async function readGmailImportState<T>(key: string, fallback: T, strict = false): Promise<T> {
  const rows = await readStateRows();
  const matches = rows.filter((candidate) => candidate[0] === key);
  if (strict && matches.length > 1) throw new Error("Duplicate notification state; reconcile before delivery");
  const row = matches[0];
  if (!row) {
    return fallback;
  }
  return parseGmailImportState(row[1] ?? "", fallback, strict);
}

export async function listGmailImportStates<T>(prefix: string): Promise<Array<{ key: string; value: T }>> {
  if (!prefix) throw new Error("A bounded state prefix is required");
  const rows = (await readStateRows()).filter(row => row[0]?.startsWith(prefix));
  if (new Set(rows.map(row => row[0])).size !== rows.length) throw new Error("Duplicate notification state; reconcile before delivery");
  return rows.map(row => ({ key: row[0], value: parseGmailImportState<T>(row[1] ?? "", undefined as T, true) }));
}

export async function writeGmailImportState(key: string, value: unknown): Promise<void> {
  const rows = await readStateRows();
  const sheets = await getGoogleSheetsClient();
  const spreadsheetId = config.googleSheets.sheetId;
  const title = quoteSheetName(config.gmailImporters.stateSheetName);
  const payload = [[key, JSON.stringify(value), new Date().toISOString()]];
  const existingIndex = rows.findIndex((row) => row[0] === key);

  if (existingIndex >= 0) {
    await sheets.spreadsheets.values.update({
      spreadsheetId,
      range: `${title}!A${existingIndex + 1}:C${existingIndex + 1}`,
      valueInputOption: "RAW",
      requestBody: { values: payload },
    });
    return;
  }

  await sheets.spreadsheets.values.append({
    spreadsheetId,
    range: `${title}!A:C`,
    valueInputOption: "RAW",
    insertDataOption: "INSERT_ROWS",
    requestBody: { values: payload },
  });
}

/** A retry can recover this append, but cannot append another row with the same key. */
export async function appendGmailImportStateOnce<T>(key: string, value: T): Promise<T> {
  const existing = await readGmailImportState<T | undefined>(key, undefined, true);
  if (existing !== undefined) return existing;
  const sheets = await getGoogleSheetsClient();
  const spreadsheetId = config.googleSheets.sheetId;
  const { data } = await readWithSheetsQuota(() => sheets.spreadsheets.get({
    spreadsheetId, fields: "sheets.properties(sheetId,title)",
  }));
  const sheetId = data.sheets?.find(sheet => sheet.properties?.title === config.gmailImporters.stateSheetName)?.properties?.sheetId;
  if (sheetId === undefined || sheetId === null) throw new Error("BotState sheet identity was unavailable");

  const digest = createHash("sha256").update(key).digest();
  const metadataId = 1 + (digest.readUInt32BE() >>> 1) % 0x7ffffffe;
  const batch = sheets.spreadsheets.batchUpdate({
    spreadsheetId, requestBody: { requests: [
      { createDeveloperMetadata: { developerMetadata: {
        metadataId, metadataKey: "crisp_bot_state_once_v1", metadataValue: digest.toString("hex"),
        location: { spreadsheet: true }, visibility: "PROJECT",
      } } },
      { appendCells: { sheetId, fields: "userEnteredValue", rows: [{
        values: [key, JSON.stringify(value), new Date().toISOString()].map(stringValue => ({ userEnteredValue: { stringValue } })),
      }] } },
    ] },
  }, { timeout: 8_000, retry: false });

  // The marker and row commit together. On a conflict or lost response, only
  // exact row readback counts, including when the ID was occupied by another key.
  await batch.catch(() => undefined);
  const confirmed = await readGmailImportState<T | undefined>(key, undefined, true);
  if (confirmed === undefined) throw new Error("Durable BotState append was not confirmed");
  return confirmed;
}
