import assert from "node:assert/strict";
import test from "node:test";
import { CALL_WINDOWS, getStartCallWindowBlockReason } from "../src/lib/callWindowGuard";
import { getOwnerCallBlackoutReason, isOwnerCallBlackoutDate } from "../src/lib/ownerContactCalendar";
import {
  buildVoiceBotDateInTimeZone, getNextVoiceBotFirstAttemptWindowStart, getNextVoiceBotFollowupAttemptWindowStart,
  getVoiceBotPreferredCallWindowName, WEEKEND_PILOT,
} from "../src/lib/voiceSheet";

const zones = ["America/New_York", "America/Chicago", "America/Denver", "America/Los_Angeles",
  "America/Anchorage", "Pacific/Honolulu"];

test("December 24 and 25 block every outbound window in the listing-local date", () => {
  for (const zone of zones) {
    for (const [date, reason] of [["2026-12-24", /Christmas Eve/], ["2026-12-25", /Christmas Day/]] as const) {
      for (const [scheduledWindow, window] of Object.entries(CALL_WINDOWS)) {
        const now = buildVoiceBotDateInTimeZone(date, window.startMinutes, zone);
        assert.match(getStartCallWindowBlockReason({ scheduledWindow, agentTimeZone: zone }, now) ?? "", reason);
        assert.equal(getVoiceBotPreferredCallWindowName(now, zone), "");
      }
    }
  }
  const differentDates = new Date("2026-12-24T05:15:00Z");
  assert.match(getOwnerCallBlackoutReason(differentDates, "America/New_York") ?? "", /Christmas Eve/);
  assert.equal(getOwnerCallBlackoutReason(differentDates, "Pacific/Honolulu"), null);
  assert.equal(isOwnerCallBlackoutDate("2027-12-24"), false);
});

test("holiday work keeps its normal eligible windows and Saturday resumes the existing first-attempt pilot", () => {
  for (const zone of zones) {
    const local = (date: string, minutes: number) => buildVoiceBotDateInTimeZone(date, minutes, zone);
    assert.equal(getVoiceBotPreferredCallWindowName(local("2026-12-23", 9 * 60 + 15), zone), "reach_morning_v1");
    const saturday = local("2026-12-26", WEEKEND_PILOT.saturday.startMinutes);
    assert.equal(getOwnerCallBlackoutReason(saturday, zone), null);
    assert.equal(getVoiceBotPreferredCallWindowName(saturday, zone), WEEKEND_PILOT.saturday.name);
    assert.equal(getStartCallWindowBlockReason({
      scheduledWindow: WEEKEND_PILOT.saturday.name, agentTimeZone: zone,
    }, saturday), null);
    assert.equal(getNextVoiceBotFirstAttemptWindowStart(local("2026-12-24", 8 * 60), zone,
      "+12025550100", "reach_morning_v1").toISOString(), local("2026-12-28", 9 * 60 + 15).toISOString());
    assert.equal(getNextVoiceBotFollowupAttemptWindowStart(local("2026-12-23", 15 * 60 + 5), zone).toISOString(),
      local("2026-12-28", 9 * 60 + 15).toISOString());
  }
});
