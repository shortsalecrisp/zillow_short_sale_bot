import { WEEKEND_PILOT, weekendPilotWindow } from "./voiceSheet";
import type { StartCallRequest } from "../types";
import { getOwnerCallBlackoutReason } from "./ownerContactCalendar";

export const CALL_WINDOWS: Record<string, { startMinutes: number; endMinutes: number }> = {
  morning_probe: {
    startMinutes: 9 * 60,
    endMinutes: 10 * 60,
  },
  mid_afternoon: {
    startMinutes: 14 * 60,
    endMinutes: 16 * 60,
  },
  reach_morning_v1: { startMinutes: 9 * 60 + 15, endMinutes: 9 * 60 + 45 },
  reach_afternoon_v1: { startMinutes: 15 * 60, endMinutes: 15 * 60 + 45 },
};

const pilotWindows = WEEKEND_PILOT.sundayColdCallsEnabled
  ? [WEEKEND_PILOT.saturday, WEEKEND_PILOT.sunday]
  : [WEEKEND_PILOT.saturday];
for (const window of pilotWindows) {
  CALL_WINDOWS[window.name] = { startMinutes: window.startMinutes, endMinutes: window.endMinutes };
}

export function getConfiguredCallWindows() {
  return Object.entries(CALL_WINDOWS).map(([name, window]) => ({
    name,
    startMinutes: window.startMinutes,
    endMinutes: window.endMinutes,
  }));
}

function getLocalCallMinutes(date: Date, timeZone: string): number {
  const parts = new Intl.DateTimeFormat("en-US", {
    timeZone,
    hour: "2-digit",
    minute: "2-digit",
    hour12: false,
  }).formatToParts(date);

  const hour = Number(parts.find((part) => part.type === "hour")?.value);
  const minute = Number(parts.find((part) => part.type === "minute")?.value);

  if (!Number.isFinite(hour) || !Number.isFinite(minute)) {
    throw new Error("agentTimeZone could not be used to calculate the local call window");
  }

  return hour * 60 + minute;
}

export function getStartCallWindowBlockReason(
  payload: Pick<StartCallRequest, "agentTimeZone" | "scheduledWindow">,
  now = new Date(),
): string | null {
  const callWindow = payload.scheduledWindow ? CALL_WINDOWS[payload.scheduledWindow] : undefined;
  if (!callWindow || !payload.scheduledWindow) {
    return `scheduledWindow must be one of ${Object.keys(CALL_WINDOWS).join(", ")}`;
  }

  if (!payload.agentTimeZone) {
    return "agentTimeZone is required for local call-window enforcement";
  }

  let localMinutes: number;
  try {
    const holiday = getOwnerCallBlackoutReason(now, payload.agentTimeZone);
    if (holiday) return holiday;
    localMinutes = getLocalCallMinutes(now, payload.agentTimeZone);
    if (payload.scheduledWindow.endsWith("_pilot")) {
      if (weekendPilotWindow(now, payload.agentTimeZone)?.name !== payload.scheduledWindow)
        return "Outside the approved weekend pilot dates or day";
    } else if (payload.scheduledWindow.startsWith("reach_")) {
      const day = new Intl.DateTimeFormat("en-US", { timeZone: payload.agentTimeZone, weekday: "short" }).format(now);
      if (day === "Sat" || day === "Sun") return "Cold outreach is restricted to listing-local weekdays";
    }
  } catch (error) {
    if (error instanceof RangeError) {
      return "agentTimeZone must be a valid IANA time zone";
    }

    throw error;
  }

  if (localMinutes < callWindow.startMinutes || localMinutes >= callWindow.endMinutes) {
    return `current listing-local time is outside the ${payload.scheduledWindow} call window`;
  }

  return null;
}
