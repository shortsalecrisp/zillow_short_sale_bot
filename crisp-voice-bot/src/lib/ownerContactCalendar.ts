const OWNER_CALL_BLACKOUT_REASONS: Readonly<Record<string, string>> = Object.freeze({
  "2026-11-26": "Owner-approved Thanksgiving call blackout: November 26, 2026",
  "2026-12-24": "Owner-approved Christmas Eve call blackout: December 24, 2026",
  "2026-12-25": "Owner-approved Christmas Day call blackout: December 25, 2026",
});

export const OWNER_CALL_BLACKOUT_DATES = Object.freeze(Object.keys(OWNER_CALL_BLACKOUT_REASONS));

export function isOwnerCallBlackoutDate(dateKey: string): boolean {
  return OWNER_CALL_BLACKOUT_DATES.includes(dateKey);
}

export function getOwnerCallBlackoutReason(now: Date, timeZone: string): string | null {
  const parts = new Intl.DateTimeFormat("en-US", { timeZone, year: "numeric", month: "2-digit", day: "2-digit" }).formatToParts(now);
  const part = (type: string) => parts.find(value => value.type === type)?.value;
  const key = `${part("year")}-${part("month")}-${part("day")}`;
  return OWNER_CALL_BLACKOUT_REASONS[key] ?? null;
}
