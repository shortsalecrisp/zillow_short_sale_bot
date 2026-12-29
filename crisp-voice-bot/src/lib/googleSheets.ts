import { sheets, type sheets_v4 } from "googleapis/build/src/apis/sheets";
import { getGoogleAuthClient } from "./googleAuth";

let sheetsClientPromise: Promise<sheets_v4.Sheets> | undefined;

export async function getGoogleSheetsClient(): Promise<sheets_v4.Sheets> {
  if (!sheetsClientPromise) {
    sheetsClientPromise = getGoogleAuthClient().then((auth) => sheets({ version: "v4", auth: auth as never }));
  }

  return sheetsClientPromise;
}
