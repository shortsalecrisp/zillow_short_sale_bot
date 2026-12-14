import { MAYA_LISTING_CHECK, MAYA_SERVICE_CHECK } from "./elevenLabsMayaTurns";
export type RecordingStateTranscriptItem = {
  role?: string;
  message?: string | null;
};

export function isAutomatedMessageTakerConversation(
  transcript: RecordingStateTranscriptItem[],
): boolean {
  const messages = transcript
    .filter((item) => item.role === "user" && typeof item.message === "string")
    .map((item) => normalizeText(item.message!))
    .filter(Boolean);
  const offerIndex = messages.findIndex((text) =>
    /\b(?:would you like me to|i can|may i)\s+(?:pass along|pass|take|leave)\s+(?:a|the|your)?\s*message\b/.test(text) &&
    /\b(?:best|callback|phone|direct)?\s*(?:number|way)\s+to\s+(?:reach|contact)\b/.test(text),
  );
  if (offerIndex < 0) return false;
  const confirmationIndex = messages.findIndex((text, index) => index > offerIndex &&
    /\b(?:just to confirm|let me confirm|to confirm)\b/.test(text) &&
    /\b(?:you want me to|i should|i will)\b.{0,100}\b(?:let|tell|notify|message|pass)\b/.test(text),
  );
  if (confirmationIndex < 0) return false;
  const completionIndex = messages.findIndex((text, index) => index > confirmationIndex &&
    /\b(?:i(?:'ll| will) pass (?:that message|this message|that|this|it|the message) along|i(?:'ll| will) let .{1,60} know|message (?:has been|is) recorded)\b/.test(text) &&
    /\b(?:someone from .{1,80} will get back to you if needed|thanks for calling|have a (?:good|great|nice) day|goodbye|take care)\b/.test(text),
  );
  if (completionIndex < 0) return false;
  const latest = messages.at(-1) ?? "";
  return completionIndex === messages.length - 1 ||
    /^(?:(?:thank you|thanks|goodbye|bye|take care|have a (?:good|great|nice) day|if you need anything else|feel free to (?:call|reach out))[.!?, ]*)+$/.test(latest);
}

function normalizeText(value: string): string {
  return value.toLowerCase().replace(/[\u2018\u2019]/g, "'").replace(/\s+/g, " ").trim();
}

// ElevenLabs emits this as a user-role event, even though no one spoke.
export function isRecordingTimerEvent(message: string): boolean {
  return /^\[skip_turn_wait_elapsed\]$/i.test(message.trim());
}

export function isRecordingSilenceCommentary(message: string): boolean {
  const text = normalizeText(message).replace(/[()]/g, "");
  return /^no action needed[.!,:; -]+waiting silently[.!,:; -]+as this is a recording and not a live person[.! ]*$/.test(text) ||
    /^understood[.!,:; -]+i(?:'ll| will) remain silent and wait for a live person or further instructions[.! ]*$/.test(text);
}

export function isUnaddressedFinancialBroadcast(message: string): boolean {
  const text = normalizeText(message);
  const topics = ["basis points", "crude", "brent", "nvidia", "nasdaq", "dow jones", "s&p"];
  return text.split(/\s+/).length >= 45 && topics.filter(topic => text.includes(topic)).length >= 3 &&
    !text.includes("?") && !/\b(?:your call|you(?:'re| are) calling|can you|could you|call (?:me|us)|do not call|take (?:me|us) off|i(?:'m| am) (?:here|the listing agent))\b/.test(text);
}

export function hasTerminalVoicemailManagementMenu(transcript: RecordingStateTranscriptItem[]): boolean {
  const messages = transcript.filter(item => item.role === "user" && typeof item.message === "string")
    .map(item => normalizeText(item.message!));
  const menu = (text: string) =>
    (/\b(?:listen to|review) (?:your |the )?message\b/.test(text) &&
      /\b(?:erase|rerecord|re-record)\b/.test(text) && /\bpress (?:one|two|three|four|[1-4])\b/.test(text)) ||
    (/\b(?:volver a )?escuchar (?:su|el) mensaje\b/.test(text) &&
      /\b(?:borrar|volver a grabar)\b/.test(text) && /\b(?:oprima|presione|pulse) (?:uno|dos|tres|cuatro|[1-4])\b/.test(text));
  const index = messages.findIndex(menu);
  if (index < 0) return false;
  // Only the exact canned completion can follow the menu without establishing
  // a human pickup. Any other substantive later speech remains authoritative.
  return messages.slice(index + 1).every(text => !text || text === "..." || menu(text) ||
    /^(?:sorry you(?:'re| are) having trouble[.! ]*)?your message has been sent[.! ]*(?:please try again later[.! ]*)?(?:goodbye[.! ]*)?$/.test(text) ||
    /^su mensaje (?:ha sido|fue) enviado[.! ]*(?:adi[oó]s[.! ]*)?$/.test(text));
}

export function hasTerminalGoogleCallAssistUnavailable(transcript: RecordingStateTranscriptItem[]): boolean {
  const caller = transcript.filter(item => item.role === "user" && typeof item.message === "string")
    .map(item => normalizeText(item.message!)).filter(text => /[\p{L}\p{N}]/u.test(text));
  const opening = caller.findIndex(text => /\bcall assist by google\b/.test(text));
  if (opening < 0 || caller.slice(0, opening).some(text => !/^(?:hi|hello)[.!? ]*$/.test(text))) return false;
  const ending = /^(?:unfortunately[, ]+)?the person you(?:'re| are) calling (?:cannot|can't) (?:take|answer) your call(?: right now| at this time)?[.! ]*(?:have a (?:nice|good|great) day[.! ]*)?$/;
  return ending.test(caller.at(-1) ?? "") && caller.slice(opening + 1, -1).every(text =>
    /^hello[.!? ]*$/.test(text) ||
    /^(?:hello[.!? ]+)?before i try to connect you[, ]+could you please give me a quick description of why you(?:'re| are) calling[.!? ]*$/.test(text) ||
    isGoogleCallAssistContinuation(text));
}

export function isRecordedNoVoicemailGreeting(message: string): boolean {
  const text = normalizeText(message);
  const refusal = /\b(?:do not|don't|dont|never) leave (?:me |us )?(?:a |any )?(?:voice ?mail(?: message)?s?|messages?)\b/.test(text) ||
    /\b(?:text me|send me (?:a )?text(?: message)?)\b.{0,60}\b(?:instead of|rather than)\b.{0,30}\b(?:voice ?mail|leaving (?:a )?message)\b/.test(text);
  const greeting = /^(?:(?:hi|hello|hola|good (?:morning|afternoon|evening))[.!?, ]+)?(?:thank you for calling|thanks for calling|you(?:'ve| have) reached|this is)\b/.test(text) ||
    /\byour call has been forwarded\b/.test(text);
  const unavailable = /\b(?:not (?:able|available)|unable|can't|cannot)\b.{0,45}\b(?:take|answer|call|phone)\b/.test(text) ||
    /\bsorry i missed your call\b/.test(text);
  const liveOrQuoted = /\b(?:my (?:greeting|recording|voicemail) (?:says|said)|i(?:'m| am) (?:here|on the line)|what(?:'s| is) this about|who is this|how (?:can|may) i help|can you hear me)\b/.test(text) || text.includes("?");
  return refusal && greeting && unavailable && !liveOrQuoted;
}

export function isRecordedTextOnlyGreeting(message: string): boolean {
  const text = normalizeText(message);
  if (text.includes("?") || /\b(?:my (?:greeting|recording|voicemail) (?:says|said)|i(?:'m| am) (?:here|on the line)|what(?:'s| is) this about|who is this|can you hear me)\b/.test(text)) return false;
  const greeting = /^(?:(?:hi|hello)[.!?, ]+)?(?:thank you for calling|thanks for calling|you(?:'ve| have) reached|this is)\b/.test(text);
  const textInstruction = /\b(?:please )?(?:send me a text(?: message)?|text me)\b/.test(text);
  const recordedContext = /\b(?:thank you for (?:calling|your interest)|thanks for calling)\b/.test(text) &&
    /\b(?:fastest|faster|quickest|quicker)\b.{0,70}\b(?:response|respond|get (?:back|you))\b/.test(text);
  const farewell = /\b(?:bye(?:-bye)?|goodbye|have a (?:good|great|nice) day)[.! ]*$/.test(text);
  const messageInvitation = /\bleave\b.{0,40}\b(?:voice ?mail|message|name|number)\b/.test(text);
  return greeting && textInstruction && recordedContext && farewell && !messageInvitation;
}

export function isCompletedRecordedMailboxGreeting(message: string): boolean {
  return isRecordedNoVoicemailGreeting(message) || isRecordedTextOnlyGreeting(message) ||
    isCarrierMailboxUnavailableNotice(message) || isCarrierMailboxInvitation(message) || isCompletedPersonalVoicemailGreeting(message);
}

const MAILBOX_OPENING = /^(?:(?:hi|hello|hey)(?:,? there)?[.!?, ]+)?(?:(?:thanks|thank you)(?: so much)? for calling\b|this is\b|it's\b|you(?:'ve| have) reached\b|your call has been forwarded\b|the google subscriber\b|(?:i'm sorry[,. ]+)?the person (?:you are|you're) trying to reach\b)/;
const MAILBOX_JOIN_BARRIER = /\?|\.{2,}|\u2026|\b(?:my (?:greeting|recording|voicemail) (?:says|said)|who is this|what(?:'s| is) this about|can you hear me|i(?:'m| am) (?:here|listening|on the line)|please (?:hold|wait)|hold on|(?:call|text|email) me back|(?:don't|do not) (?:call|transfer|connect)|never mind|take me off)\b/;
const MAILBOX_JOIN_END = /\b(?:thanks|thank you(?: very much)?|thank you for calling|goodbye|bye(?:-bye)?|have a (?:good|great|nice|wonderful|blessed) day|gracias|as soon as (?:possible|i can)|call you back|(?:after|at) the (?:tone|beep)|you may hang up|(?:set up|initialized)(?: yet)?|accept (?:any )?messages|full)[.!]$/;

export function completedMailboxGreetings(
  transcript: readonly RecordingStateTranscriptItem[],
  matches = isCompletedRecordedMailboxGreeting,
): Map<number, { text: string; indexes: number[] }> {
  const completed = new Map<number, { text: string; indexes: number[] }>();
  let parts: { index: number; text: string }[] = [];
  transcript.forEach((turn, index) => {
    const text = normalizeText(turn.message ?? "");
    if (turn.role !== "user") {
      if (/[\p{L}\p{N}]/u.test(text)) parts = [];
      return;
    }
    if (!/[\p{L}\p{N}]/u.test(text) || isRecordingTimerEvent(text)) return;
    const single = matches(text);
    if (MAILBOX_JOIN_BARRIER.test(text) || /^(?:hi|hello|hey|yes|yeah|no|nope|go ahead|speaking)[.! ]*$/.test(text)) {
      if (single) completed.set(index, { text, indexes: [index] });
      parts = [];
      return;
    }
    parts = [...parts.slice(-3), { index, text }];
    if (MAILBOX_JOIN_END.test(text)) {
      // Do not stitch separate speakers or an unanchored invitation together.
      for (let start = parts.length - 2; start >= 0; start -= 1) {
        if (!MAILBOX_OPENING.test(parts[start].text)) continue;
        const window = parts.slice(start);
        const combined = window.map(part => part.text).join(" ");
        if (combined.length > 1_000 || !matches(combined)) continue;
        completed.set(index, { text: combined, indexes: window.map(part => part.index) });
        parts = [];
        return;
      }
    }
    if (single) {
      completed.set(index, { text, indexes: [index] });
      parts = [];
    }
  });
  return completed;
}

export function isCarrierMailboxUnavailableNotice(message: string): boolean {
  const text = normalizeText(message);
  if (!/[.!]$/.test(text) || /\?|\.{2,}|…|\b(?:if|says|said|your mailbox|i'm here|i am here|speaking now)\b/.test(text)) return false;
  // A carrier may use "box that has not been set up" rather than a direct
  // subject/verb. Require a service announcement, not a caller's report.
  const mailbox = "(?:voice ?mail box|mailbox)";
  const unavailable = "(?:(?:has not|hasn't) been (?:set up|initialized)(?: yet)?|(?:is not|isn't) (?:set up|initialized)(?: yet)?|(?:is )?(?:currently )?full|(?:cannot|can't) accept (?:any )?messages)";
  const notice = new RegExp(`^(?:(?:i'm sorry|sorry)[,. ]+)?(?:(?:(?:this|the) )?${mailbox} ${unavailable}|the person (?:you are|you're) trying to reach has a ${mailbox} that ${unavailable})\\b`);
  return notice.test(text);
}

export function isCarrierMailboxRecordingRejected(message: string): boolean {
  const text = normalizeText(message);
  if (/\?|\.{2,}|…/.test(text)) return false;
  return /^(?:we (?:didn't|did not) (?:get|receive|record)|we (?:couldn't|could not) (?:hear|record)) your message (?:either )?because (?:you (?:were not|weren't) speaking(?: or because of a bad connection)?|of a bad connection)(?:[.! ]*$|[.! ]+(?:to (?:disconnect|record your message)|please (?:try again|record your message))\b)/.test(text);
}

export function hasTerminalScreeningMailbox(transcript: readonly RecordingStateTranscriptItem[]): boolean {
  const messages = transcript.filter(turn => turn.role === "user" &&
      /\p{L}/u.test(turn.message ?? "") && !isRecordingTimerEvent(turn.message ?? ""))
    .map(turn => normalizeText(turn.message ?? ""));
  const latest = messages.at(-1) ?? "";
  const opening = messages.findIndex(text =>
    /\bif you record your name and reason for calling,? i'll see if this person is available\b/.test(text));
  return opening >= 0 && messages.slice(0, opening).every(text => /^(?:hi|hello)[.! ]*$/.test(text)) &&
    messages.slice(opening + 1, -1).every(text =>
      /^(?:(?:thanks|thank you)(?:,? maya)?[.! ]+)?please stay on the line[.! ]*$/.test(text)) &&
    /^(?:i'm sorry[,. ]+)?this person is not available[.! ]+if you would like to leave an additional message,? please (?:reply|speak|record your message) after the (?:tone|beep)[.! ]*$/.test(latest);
}

export function hasTerminalCarrierUnavailable(transcript: readonly RecordingStateTranscriptItem[]): boolean {
  const lastCallerTurn = transcript.filter(item => item.role === "user" && /\d|\p{L}/u.test(item.message ?? "")).at(-1);
  return /^(?:telephone number[, ]+)?(?:\+?1[ .-]?)?\(?\d{3}\)?[ .-]?\d{3}[ .-]?\d{4} (?:is not available|(?:can't|cannot) take your call now)[.! ]*$/.test(normalizeText(lastCallerTurn?.message ?? ""));
}

export function hasScreeningMailboxHandoff(transcript: readonly RecordingStateTranscriptItem[]): boolean {
  const caller = transcript.filter(item => item.role === "user" && /\p{L}/u.test(item.message ?? ""))
    .map(item => normalizeText(item.message ?? ""));
  return caller.length === 3 &&
    /\bif you record your name and reason for calling,? i'll see if this person is available\b/.test(caller[0]) &&
    /^(?:thanks|thank you),? maya[.! ]+please stay on the line[.! ]*$/.test(caller[1]) &&
    /^it said[, ]+["“]?please leave a text[.! ]+you can leave a message after the tone[.! ]*["”]?[.! ]*$/.test(caller[2]);
}

export function hasReciprocalListingConversation(transcript: readonly RecordingStateTranscriptItem[]): boolean {
  const answeredTopics = new Set<string>();
  let topic: string | undefined;
  for (const turn of transcript) {
    const message = normalizeText(turn.message ?? "");
    if (!/\p{L}/u.test(message)) continue;
    if (turn.role === "assistant" || turn.role === "agent") {
      topic = MAYA_LISTING_CHECK.test(message) || /\bis .{1,120} your listing\?$/.test(message) ? "listing" :
        /\bare you representing the seller\b.*\?$/.test(message) ? "representation" :
        MAYA_SERVICE_CHECK.test(message) || /\bwould help with lender paperwork\b.*\?$/.test(message) ? "lender help" : undefined;
    } else if (turn.role === "user") {
      if (topic && /^(?:i\s*[-–—]+\s*)?(?:yes|yeah|yep|it is|that's mine|i am|no|nope)[.! ]*$/.test(message)) {
        answeredTopics.add(topic);
      }
      topic = undefined;
    }
  }
  return answeredTopics.size >= 2;
}

function isCarrierMailboxInvitation(message: string): boolean {
  const text = normalizeText(message);
  if (/^(?:your call has been forwarded to (?:an automated (?:voice messaging|voicemail) system|voice ?mail)[.! ]+(?:the person you're trying to reach is not available[.! ]+)?|the google subscriber you have called is not available[.! ]+)(?:(?:at the (?:tone|beep),? please record your message|please leave (?:a|your) message (?:at|after) the (?:tone|beep))[.! ]*)(?:when you have finished recording,? you may hang up[.! ]*)?$/.test(text)) return true;
  return /^please leave your message for (?:\+?[\d ()-]{7,}|[a-z][a-z' -]{1,60})[.! ]*$/.test(text) ||
    /^(?:(?:nothing has been recorded[.! ]+)?(?:please )?record your message after the tone|(?:please )?leave your message at the tone)(?:[.! ]*$|[.! ]+(?:simply hang up|press (?:#|pound)|when you have finished recording)\b|[.! ]+press #)/.test(text);
}

export function isCompletedPersonalVoicemailGreeting(message: string): boolean {
  const text = normalizeText(message);
  if (text.includes("?") || /\b(?:my (?:greeting|recording|voicemail) (?:says|said)|i(?:'m| am) (?:here|on the line)|what(?:'s| is) this about|who is this|how (?:can|may) i help|can you hear me)\b/.test(text)) return false;
  const personalStart = text.replace(/^(?:hi|hello)[.!?, ]+(?:and )?(?:thank you|thanks)(?: so much)? for calling(?: me)?[.!?, ]+/, '');
  const textOrVoicemail = /^(?:(?:hi|hello)[.!?, ]+)?this is\b/.test(text) &&
    /\b(?:text me|send me (?:a )?text) or leave me a (?:voice ?mail|message)\b/.test(text) &&
    /\b(?:i(?:'ll| will) get back to you|i(?:'ll| will) return your call)\b/.test(text) &&
    /\b(?:have a (?:good|great|nice) day|thank you|goodbye)[.! ]*$/.test(text);
  const officeGreeting = /^(?:thank you(?: so much)?|thanks) for calling\b/.test(text) &&
    /\b(?:sorry (?:that )?we missed your call|we are (?:not available|on the other line))\b/.test(text) &&
    /\bleave (?:us |me )?your (?:name|phone number|number|message)\b/.test(text) &&
    /\bwe(?:'ll| will) (?:return your call|get back to you|call you back)\b/.test(text);
  const standardPersonal = /^(?:(?:hi|hello)[.!?, ]+)?(?:this is|you(?:'ve| have) reached)\b/.test(personalStart) &&
    /\b(?:thank (?:you|you so much)|thanks)\b.{0,30}\b(?:for calling|for your call)\b|\b(?:sorry i missed your call|unable to (?:answer|take)|can't (?:answer|take)|away from (?:my |the )?phone)\b/.test(text) &&
    /\b(?:please (?:feel free to )?)?leave (?:me |us )?(?:a |your )?(?:(?:quick|brief|detailed) )?(?:message|voicemail|name|number)\b/.test(text) &&
    /\b(?:call (?:you )?back|give you a call back|return your call|get back to you)\b/.test(text) &&
    /\b(?:thank you|thanks|have a (?:good|great|nice) day|bye(?:-bye)?|goodbye)\b/.test(text);
  const returnGreetingOpening = /^(?:(?:hi|hello|hey)[.!?, ]+)?(?:thank you for calling|thanks for calling|thanks for your contact|you(?:'ve| have) reached)\b/.test(text) ||
    (/^(?:(?:hi|hello|hey)[.!?, ]+)?this is\b/.test(text) && /\bsorry i missed your call\b/.test(text));
  const completedReturnGreeting = returnGreetingOpening &&
    /\b(?:please|if you) leave (?:me )?(?:your |a )?(?:detailed |brief )?(?:message|name|phone number|number)\b/.test(text) &&
    /\b(?:i(?:'ll| will) (?:return your (?:phone )?call|get back (?:to|with) you|call you)|i(?:'m| am) sorry that i missed your call)\b/.test(text) &&
    /\b(?:as soon as (?:possible|it(?:'s| is) possible|i(?:'m| am) able|i can)|have a (?:good|great|nice) day|thank you|thanks)\b(?:[.! ]*(?:gracias|you can also text this line)[.! ]*)?$/.test(text.replace(/[.! ]+$/, ""));
  const awayFromPhoneGreeting = /\b(?:i(?:'m| am) away from my phone|i(?:'m| am) helping another client)\b/.test(text) &&
    /\bplease leave (?:me )?(?:your |a )?(?:message|name|phone number|number)\b/.test(text) &&
    /\bi(?:'ll| will) (?:get back to you|return your call|give you a call back|call you back)\b/.test(text);
  // Recognize complete mailbox utterances by structure, including informal
  // greetings, contact-detail lists, and optional texting or bilingual tails.
  const structuredOpening = /^(?:(?:hi|hello|hey)(?:,? there)?[.!?, ]+)?(?:(?:thanks|thank you)(?: so much)? for calling[.!?, ]+)?(?:this is|it's|you(?:'ve| have) reached)\b/.test(text);
  const recordedInvitation = /\b(?:please (?:do |feel free to )?|feel free to |if you (?:would|will|wanna|want to) )?leave (?:me |us )?(?:a |your )?(?:(?:brief|quick|detailed) )?(?:voice ?mail|message|name|number)\b/.test(text);
  const hasAwayContext = /\b(?:sorry.{0,14}missed (?:you|your call)|away from (?:my |the )?(?:phone|desk)|unable to (?:answer|take|come to)|with a client|not answering your call|not (?:at the office|available)|can't (?:answer|take))\b/.test(text);
  const hasReturnContext = /\b(?:i(?:'ll| will|'m gonna)|we(?:'ll| will)) (?:call you back|get back (?:to|with) you|return your call|give you a call back|talk soon)\b/.test(text);
  const hasEnding = /\b(?:thank you for calling|thanks|thank you|bye(?:-bye)?|goodbye|gracias|as soon as (?:possible|i can)|talk soon|call you back)[.! ]*$/.test(text);
  const compactGreeting = /^(?:hi|hello|hey)[,.! ]+(?:it's|this is) [a-z][a-z'-]+[.! ]+leave a message[.! ]+i(?:'ll| will) call you back[.! ]*$/.test(text);
  const reachedMailbox = /^(?:(?:hi|hello|hey)[.!?, ]+)?you(?:'ve| have) reached\b/.test(text) &&
    /\b(?:please |feel free to )?(?:send me a text or leave me a voicemail|leave me a voicemail or send me a text)\b/.test(text) && hasEnding;
  const recordedAtTone = /\b(?:leave (?:me |us )?(?:a |your )?(?:(?:brief|detailed|quick) )?(?:message|voicemail)(?: (?:at|after) the (?:tone|beep)|,? please do so (?:at|after) the (?:tone|beep)))\b/.test(text);
  const recordedSignoff = /\b(?:bye(?:-bye)?|goodbye|thanks for calling|thank you(?: very much)?|have a (?:good|great|nice|wonderful) day)[.! ]*$/.test(text);
  const namedReturnGreeting =
    /^(?:(?:hi|hello|hey)[.!?, ]+(?:and )?)?(?:(?:thank you|thanks)(?: so much)? for (?:calling|choosing)|you(?:'ve| have) reached)\s+[a-z]/.test(text) &&
    recordedInvitation &&
    /\bi(?:'ll| will) (?:call you back|return your call|get back to you)\b/.test(text) &&
    /\b(?:missed your call|(?:cannot|can't|unable to) come to the phone|as soon as (?:i(?:'m| am) able|possible))\b/.test(text) &&
    /\b(?:as soon as (?:possible|i(?:'m| am) able)|thanks|(?:have|make it) a (?:good|great|nice|fantastic) day)[.! ]*$/.test(text);
  return textOrVoicemail || officeGreeting || standardPersonal || completedReturnGreeting || awayFromPhoneGreeting ||
    compactGreeting || reachedMailbox || namedReturnGreeting || (structuredOpening && !/\.{2,}|…/.test(text) &&
      ((recordedInvitation && hasAwayContext && hasReturnContext && hasEnding) || (recordedAtTone && recordedSignoff)));
}

const MAILBOX_FAILURE_TAIL = /^(?:(?:to (?:disconnect|record your message|review your message|rerecord your message),? (?:please )?press (?:one|two|three|four|[1-4])|thank you for calling|goodbye|your message has been sent)[.!]+ *)+$/;

export function hasTerminalMailboxDeliveryFailure(
  transcript: readonly RecordingStateTranscriptItem[], includeReadiness = true,
): boolean {
  let tail = false;
  for (let index = transcript.length - 1; index >= 0; index -= 1) {
    const turn = transcript[index];
    const text = normalizeText(turn.message ?? "");
    if (!/[\p{L}\p{N}]/u.test(text) || isRecordingTimerEvent(text)) continue;
    if (turn.role !== "user") {
      // New spoken activity before a subsequent provider confirmation is not
      // part of the same canned failure sequence.
      if (tail) return false;
      continue;
    }
    if (isCarrierMailboxUnavailableNotice(text) || isCarrierMailboxRecordingRejected(text)) return true;
    if (includeReadiness && !tail && (/\b(?:mailbox|voice ?mail box) (?:is )?(?:currently )?full\b/.test(text) ||
        /^nothing has been recorded[.! ]*(?:$|record your message after the tone\b)/.test(text))) return true;
    if (!MAILBOX_FAILURE_TAIL.test(text)) return false;
    tail = true;
  }
  return false;
}

export function hasTerminalRecordedMailbox(transcript: readonly RecordingStateTranscriptItem[]): boolean {
  if (hasTerminalMailboxDeliveryFailure(transcript) || hasTerminalVoicemailManagementMenu([...transcript])) return true;
  const caller = transcript.filter(turn => turn.role === "user" && /[\p{L}\p{N}]/u.test(turn.message ?? "") &&
    !isRecordingTimerEvent(turn.message ?? "")).map(turn => normalizeText(turn.message ?? ""))
    .filter(text => !/^(?:\[?beep\]?|\[?tone\]?)[.! ]*$/.test(text));
  const officeInvitation = /^(?:please )?leave (?:a |your )?(?:brief but detailed |brief |detailed )?message[, .]+(?:and )?(?:someone|we) will return your call as soon as possible[.! ]+(?:thank you|thanks)[,. ]+(?:and )?have a (?:good|great|nice) day[.! ]*$/;
  const completedOfficeMailbox = (text: string) =>
    /^(?:thank you|thanks) for calling\b/.test(text) && !text.includes("?") &&
    /\b(?:unavailable to take your call|away from the phone)\b/.test(text) &&
    /\bplease leave your name,? (?:phone )?number,? and (?:a )?(?:brief )?message\b/.test(text) &&
    /\b(?:he|she|we|a member of our team)(?:'ll| will) return your call\b/.test(text) &&
    /\b(?:goodbye|have a (?:good|great|nice|wonderful) day)[.! ]*$/.test(text);
  const carrierPrompt = /^(?:(?:i couldn't hear you[.! ]+please try again|nothing has been recorded)[.! ]+)?(?:at the (?:tone|beep),? please record your message|record your message after the (?:tone|beep))[.! ]+(?:when you(?:'ve| have) finished recording[, ]+simply hang up or press (?:#|pound) for further options|simply hang up when done,? or for delivery options,? press the pound sign)[.! ]*$/;
  const carrierRetry = /^we didn't get your message either because you were not speaking or because of a bad connection[.! ]+to disconnect,? press one[.! ]+to record your message,? press two[.! ]*$/;
  const carrierFarewell = /^(?:sorry you(?:'re| are) having trouble[.! ]+please try again(?: later[.! ]+goodbye)?|unfortunately,? the system cannot process your entries[.! ]+please try again later[.! ]+goodbye|thank you for calling[.! ]+good(?:bye)?)[.! ]*$/;
  const firstOffer = caller.findIndex(text => carrierPrompt.test(text) || officeInvitation.test(text) || completedOfficeMailbox(text));
  // A later substantive turn can be a live pickup. Only the carrier's own
  // repeat prompts and canned farewell may follow this terminal evidence.
  return firstOffer >= 0 && caller.slice(firstOffer + 1).every(text =>
    carrierPrompt.test(text) || carrierRetry.test(text) || carrierFarewell.test(text));
}

// A clipped screening instruction is automation evidence, not evidence that
// its greeting finished or that a live person hung up.
export function isClippedScreeningInstruction(message: string): boolean {
  return /^(?:(?:hi|hello)[.!?, ]+)?if you record your(?:\s+name)?[ .\u2026\u2014-]*$/i.test(normalizeText(message));
}

// Callers can speak after screening. Only the exact echo of Maya's submitted
// name with a bare hello is treated as part of an already established screener.
export function isScreeningNameEcho(message: string): boolean {
  return /^(?:thanks|thank you)[, ]+maya[.! ]+hello[.!? ]*$/.test(normalizeText(message));
}

function isAutomatedMessage(message: string): boolean {
  const text = normalizeText(message);

  return (
    isCompletedRecordedMailboxGreeting(message) || isCarrierMailboxRecordingRejected(message) || isClippedScreeningInstruction(message) ||
    /\b(?:automated (?:system|attendant)|recording|pre-?recorded|call screening|screening service|phone tree|ivr|virtual assistant)\b/.test(
      text,
    ) ||
    /\b(?:record|state)\s+(?:your\s+)?name(?:\s+and\s+(?:the\s+)?reason)?\b/.test(text) ||
    /\b(?:press|dial)\s+(?:zero|one|two|three|four|five|six|seven|eight|nine|[0-9])\b/.test(text) ||
    /\bif you know (?:(?:your )?party'?s )?extension(?: number)?\b/.test(text) ||
    /\b(?:please\s+)?stay on the line\b/.test(text) ||
    /\bplease hold while (?:i|we) (?:try to )?connect you\b/.test(text) ||
    /\b(?:the )?call could not be connected\b/.test(text) ||
    /\b(?:the )?(?:system|service|call)?\s*(?:cannot|can't|could not|is unable to)\s+(?:process (?:your )?(?:entry|entries|selection|response)|connect (?:you|your call|the call))(?: at this time)?\b/.test(text) ||
    /\b(?:invalid|no) (?:entry|selection|input)\b/.test(text) ||
    /\b(?:we|the system) (?:did not|didn't) receive (?:a |your )?(?:response|selection|entry|input)\b/.test(text) ||
    /\bone moment while\b/.test(text) ||
    /\bi(?:'|’)ll see if (?:this person|they|he|she) is available\b/.test(text)
    || /\bcall assist by google\b/.test(text)
  );
}

function isGoogleCallAssistContinuation(message: string): boolean {
  const text = normalizeText(message);
  return /\bchecking with the person you called\b/.test(text) ||
    /\bcan you tell me more about the details\b/.test(text) ||
    /\b(?:person|party) you(?:'re| are) (?:calling|trying to reach)\b.{0,45}\b(?:cannot|can't|could not|is not|isn't) (?:take|answer) (?:your |the )?call\b/.test(text);
}

function isCannedFragment(message: string): boolean {
  const text = normalizeText(message).replace(/[.!?,]+/g, " ").replace(/\s+/g, " ").trim();
  return (
    /^(?:(?:as soon as possible|thank you|thanks|goodbye|not available|please hold)\s*)+$/.test(text) ||
    text === "as soon as possible" ||
    text === "thank you" ||
    text === "thanks" ||
    text === "goodbye" ||
    text === "good day" ||
    text === "not available" ||
    text === "please hold"
  );
}

function isLikelyHumanMessage(message: string): boolean {
  const text = normalizeText(message);
  return text !== "" && text !== "..." && !isAutomatedMessage(text) && !isCannedFragment(text);
}

export function isRepeatedPhoneMenuFragment(message: string, earlierMessages: string[]): boolean {
  const words = (value: string) => normalizeText(value).replace(/[^\p{L}\p{N}']+/gu, " ").trim();
  const text = words(message);
  if (!text.startsWith("thank you for calling")) return false;
  const menus = earlierMessages.filter(value => /\b(?:press|dial)\s+(?:one|two|three|four|five|six|seven|eight|nine|zero|[0-9])\b/i.test(value));
  return menus.length > 0 && (menus.some(value => words(value).startsWith(text)) ||
    /^thank you for calling(?: good(?:bye| day)?)?$/.test(text));
}

export function isRecordingOrScreeningArtifact(
  transcript: RecordingStateTranscriptItem[],
  summary = "",
): boolean {
  if (hasTerminalRecordedMailbox(transcript)) return true;
  if (hasTerminalScreeningMailbox(transcript)) return true;
  if (isAutomatedMessageTakerConversation(transcript)) return true;
  const mailbox = completedMailboxGreetings(transcript);
  const messages = transcript
    .flatMap((item, index) => {
      const message = item.role === "user" ? item.message?.trim() : undefined;
      if (!message || isRecordingTimerEvent(message)) return [];
      return [mailbox.get(index)?.text ?? message];
    });
  const combined = normalizeText(`${summary} ${messages.join(" ")}`);
  const hasGoogleCallAssist = /\bcall assist by google\b/.test(combined);
  const hasAutomationSignal =
    messages.some(message => isAutomatedMessage(message) || isUnaddressedFinancialBroadcast(message)) ||
    /\b(?:automated (?:system|attendant)|recording|pre-?recorded|call screening|screening service|phone tree|ivr|virtual assistant)\b/.test(
      combined,
    );

  if (!hasAutomationSignal) {
    return false;
  }

  let lastAutomationIndex = -1;
  for (let index = messages.length - 1; index >= 0; index -= 1) {
    if (isAutomatedMessage(messages[index]) || isUnaddressedFinancialBroadcast(messages[index]) ||
        isRecordingSilenceCommentary(messages[index])) {
      lastAutomationIndex = index;
      break;
    }
  }
  const humanAfterAutomation = messages.slice(lastAutomationIndex + 1).some((message, offset) =>
    isLikelyHumanMessage(message) &&
    !(lastAutomationIndex >= 0 && isCarrierMailboxInvitation(messages[lastAutomationIndex]) &&
      /^(?:thank you|thanks) for calling[.! ]+(?:goodbye|bye)[.! ]*$/.test(normalizeText(message))) &&
    !(isScreeningNameEcho(message) && messages.slice(0, lastAutomationIndex + 1).some(earlier =>
      isClippedScreeningInstruction(earlier) || /\b(?:record|state) (?:your )?name\b/i.test(earlier))) &&
    !isRepeatedPhoneMenuFragment(message, messages.slice(0, lastAutomationIndex + 1 + offset)) &&
    !(hasGoogleCallAssist && isGoogleCallAssistContinuation(message)),
  );
  return !humanAfterAutomation;
}
