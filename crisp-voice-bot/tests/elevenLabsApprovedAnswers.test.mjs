import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';

const source = await readFile(new URL('../docs/elevenlabs-agent-prompt.md', import.meta.url), 'utf8');
const prompt = source.split('## Prompt\n')[1].trim();
const from = prompt.indexOf('# Answer library\n');
const to = prompt.indexOf('\n# Contact preferences and endings', from);
assert.ok(from >= 0 && to > from);
const library = prompt.slice(from, to);
const repair = prompt.split('# Listening and repair\n')[1].split('\n# Intro only')[0];
const postIntro = prompt.split('# Post-intro conversation\n')[1].split('\n# Answer library')[0];

// Consolidation changes structure, not approved facts. These static checks
// preserve the answer inventory; they are not provider or human-listening tests.
test('all meaningful approved identity, purpose and property answers survive consolidation', () => {
  const expected = [
    "I'm {{assistantName}}, an AI assistant with Crisp Short Sales.",
    "I'm already an AI assistant with Crisp Short Sales.",
    "I'm with Crisp Short Sales. I work with Yoni Kutler, our short sale specialist.",
    "We help prepare the short-sale paperwork and follow up with the lender.",
    "No, we're a separate short-sale processing service.",
    "The one at {{streetAddress}}.",
    "Yes. We help prepare the short-sale paperwork and follow up with the lender.",
    "We can help with paperwork, lender follow-up, document collection, and title coordination through the short-sale approval process.",
  ];
  for (const text of expected) assert.ok(library.includes(text), text);
  assert.match(library, /Why are you calling \/ what do you want from me: use the specific purpose answer in Listening and repair, then wait/);
  assert.match(library, /AI identity plus purpose[\s\S]*?identify yourself as AI, then answer the purpose\. Answer both points, then wait/);
  assert.ok(repair.includes("We help listing agents with short-sale lender paperwork and calls."));
  assert.ok(repair.includes("I'm calling about the short-sale listing at {{streetAddress}}."));
});

test('the single listing-agent check is answerable while other compound answers defer disposition', () => {
  assert.match(prompt, /A plain "yes" to the single live listing-agent check clearly confirms listing ownership at \{\{streetAddress\}\}/);
  assert.match(prompt, /Yes\/no after a compound property or identity question is ambiguous: record no contact outcome, wrong-person result, rejection, callback or transfer/);
  assert.match(prompt, /Do you have the listing at \{\{streetAddress\}\}\?/);
  assert.match(prompt, /Later clear confirmation overrides the earlier ambiguity or wrong-listing inference/);
  assert.match(prompt, /answer their latest question, and leave any obsolete ending, waiting or contact-outcome path/);
  assert.match(postIntro, /A clear yes confirms listing ownership only, not interest in help, a transfer or callback/);
  assert.match(postIntro, /Would help with lender paperwork or calls be useful for this listing\?/);
  assert.match(postIntro, /If the caller confirms they have the listing and asks what the call is about, answer only the purpose from the answer library and wait/);
  assert.match(postIntro, /Do not attach the needs question to that answer/);
  assert.doesNotMatch(postIntro, /Are you handling those yourself\?/);
  assert.match(prompt, /Their confirmed listing ownership cancels an earlier ambiguous "no" or wrong-listing inference/);
});

test('existing provider coverage closes without the self-handler value pitch', () => {
  assert.match(postIntro, /A negotiator, attorney, specialist, provider or team is existing coverage/);
  assert.match(postIntro, /"I already have a team" is a covered-service refusal/);
  assert.match(postIntro, /A clear no to the exact needs question is a terminal service refusal/);
  assert.match(postIntro, /Do not re-pitch, ask another question, or offer Yoni, callback or transfer/);
  assert.match(postIntro, /For that statement alone say only: "Understood\. Thanks for letting me know\."/);
  assert.match(postIntro, /Do not re-pitch, ask another question, or offer Yoni, callback or transfer/);
  assert.match(postIntro, /Answer any substantive question or requested action first/);
});

test('compound negative needs answers cannot enter the self-handler pitch', () => {
  assert.ok(postIntro.includes("No, I've already got it handled"));
  assert.match(postIntro, /The negative answer wins over the self-handling detail; never route it to the self-handler pitch/);
  assert.match(postIntro, /this path is forbidden after a clear negative answer to the needs question or an existing-coverage\/refusal statement/);
  assert.match(postIntro, /Answer an accompanying substantive question or explicit requested action without restarting qualification/);
  assert.match(postIntro, /future opt-out or takeover still wins/);
});

test('first-person mailbox callback wording waits for recording completion, never creates live consent', () => {
  const voicemail = prompt.split('# Voicemail and recorded exits\n')[1];
  assert.ok(voicemail.includes('Sorry I missed your call. I will call you back. Thank you'));
  assert.match(voicemail, /Wait through ambiguous greetings; never promise to wait or invoke contact-request tools/);
  assert.match(voicemail, /review\/rerecord\/send-message menu confirms voicemail/);
  assert.match(voicemail, /Follow the attempt-specific path; its canned "message has been sent" goodbye is not human contact or substantive-message proof/);
  assert.match(voicemail, /A later actual live question, callback, opt-out or takeover supersedes recordings/);
  assert.ok(voicemail.includes("Sorry I missed your call--what's this about?"));
});

test('explicit no-contact wording has priority over earlier callback or transfer intent', () => {
  assert.match(prompt, /"do not contact me," "do not reach out to me,"/);
  assert.match(prompt, /has priority over every pitch and action, including an earlier callback or transfer request/);
});
test('fee answers give the approved amount, payer and closing contingency without a handoff pitch', () => {
  for (const text of [
    "You and the seller pay nothing, and your commission stays yours. The key is disclosing the fee up front so buyers can factor it into their offer. It’s a flat $5,000 paid by the buyer at closing, only if the sale closes.",
    "The buyer typically pays the flat fee, only if the deal closes.",
    "It can affect the buyer's total budget. Yoni can explain the fee and offer structure before you decide.",
  ]) assert.ok(library.includes(text), text);
  assert.match(library, /Never describe the service simply as free/);
  assert.match(library, /Do not promise an unchanged offer, lender net, commission, or approval/);
  assert.match(library, /Give this complete answer, then wait\. Do not append a Yoni offer, qualification question, or transfer pitch/);
});
test('responsibility, experience, proof, buyer sourcing, seller and location answers remain bounded', () => {
  for (const text of [
    "I don't have the exact responsibility split for your file. Yoni can go through that with you.",
    "I understand why you'd want to check the scope and terms first. What would you need to see?",
    "Yoni Kutler has worked on short sales for more than fifteen years.",
    "I don't have a verified answer on that. Yoni can confirm what he can handle for your file.",
    "I'm calling about short-sale processing help, not with a buyer offer.",
    "What would help you explain it to your seller?",
    "We're based in Atlanta, but we work all across the US.",
    "He's our short sale specialist here at Crisp. He's been doing this for over fifteen years.",
  ]) assert.ok(library.includes(text), text);
  assert.match(library, /Experience is not a license or certification/);
  assert.match(library, /Do not invent duties or promise no work remains/);
  assert.match(library, /do not invent documents, references or success rates/);
  assert.match(library, /Do not infer seller consent or a callback/);
  assert.match(library, /Do not imply an existing relationship/);
});
test('general scope and timing keep every approved material fact without a file guarantee', () => {
  for (const fact of ['paperwork', 'bank calls', 'title coordination', 'buyer and seller document collection',
    'liens', 'mortgages', 'backend approval process']) assert.ok(library.includes(fact), fact);
  assert.match(library, /Timing depends on the lender and the file\. Yoni can assess where this one stands/);
  assert.match(library, /Do not offer a 60-to-90-day estimate as though this file has been assessed/);
  assert.match(library, /These facts guarantee neither results nor file-specific duties/);
  assert.match(library, /The approved flat fee is \$5,000\. Never invent other fees/);
  assert.doesNotMatch(library, /approval process end to end/);
});
test('answer and repair contracts retain complete questions without repeated handoff pitches', () => {
  assert.match(library, /A clarification answer is a complete turn/);
  assert.match(library, /Answer all questions asked, then wait/);
  assert.match(library, /Do not attach a qualification, anything-else question, or transfer pitch/);
  assert.ok(repair.includes("I'm {{assistantName}} with Crisp Short Sales. We help listing agents with short-sale lender paperwork."));
  assert.match(repair, /Answer the specific missing point, then wait; do not append permission, qualification or a handoff offer/);
  assert.match(repair, /If the next turn specifies a missing point, answer only that point/);
  assert.match(repair, /Did you miss who I am, or what we help with\?/);
  assert.match(repair, /A second clarification never authorizes goodbye/);
  assert.match(repair, /For an audio problem say only "Sorry, can you hear me now\?" and wait/);
  assert.match(repair, /Do not claim the connection or volume was fixed/);
  assert.match(prompt, /No declines only that offer; follow the stated email, later-callback or other preference/);
  assert.doesNotMatch(prompt, /then pivot to Yoni|Then pivot back to Yoni|Treat that as re-engagement and offer Yoni once/);
});
test('all AI-status questions receive the exact answer without an unsolicited explanation', () => {
  assert.match(prompt, /AI\/robot\/computer questions/);
  assert.match(prompt, /disclose truthfully in the caller's current language/);
  assert.match(prompt, /English: "I'm already an AI assistant with Crisp Short Sales\."/);
  assert.match(prompt, /Spanish: "Sí\. Ya soy una asistente de inteligencia artificial de Crisp Short Sales\."/);
  assert.match(prompt, /Never deny AI status/);
  assert.match(prompt, /Answer an accompanying substantive question in the same language; otherwise wait/);
  assert.match(prompt, /Do not add a service explanation, listing check or Yoni offer without a new clear request/);
  assert.doesNotMatch(prompt, /Are you AI: "Yes,/);
});
test('background noise never causes a location instruction', () => {
  assert.match(repair, /Never tell callers to move because of background noise/);
  assert.match(repair, /If speech is unintelligible, ask once: "Sorry, could you repeat that\?"/);
});
test('explicit opt-out and current-call ending markers remain verbatim', () => {
  for (const marker of [
    'DO NOT CALL: caller explicitly requested no further calls.',
    'CALL ENDED BY REQUEST: caller asked to end the current call only.',
    'DEFERRED CONTACT: caller said they will initiate future contact.',
  ]) assert.ok(prompt.includes(marker), marker);
  assert.match(prompt, /remove me from your list/);
  assert.match(prompt, /standalone "STOP,?"/);
  assert.match(prompt, /A declined transfer, time, channel, or appointment is not a rejection of all service/);
  assert.match(prompt, /I don't have a verified reason for that label. Thanks for correcting it/);
});
test('attempt-one voicemail remains backend-owned and cannot be recited on attempt two', async () => {
  const expected = "Hi, this is {{assistantName}} with Crisp Short Sales calling about the short sale listing at {{streetAddress}}. We specialize in helping agents with the short sale process and can handle the paperwork, phone calls, and the whole process with the lender to take that work off your shoulders. Yoni is our short sale specialist, and he can answer any questions you have. Give him a call back at 404-300-9526 when you get a chance. Thanks.";
  const lines = prompt.split('\n').filter(line => line.startsWith('"Hi, this is {{assistantName}} with Crisp Short Sales calling about'));
  assert.deepEqual(lines, []);
  const backend = await readFile(new URL('../src/lib/elevenLabs.ts', import.meta.url), 'utf8');
  assert.ok(backend.includes(expected.replace('{{assistantName}}', '${assistantName}').replace('{{streetAddress}}', '${streetAddress}')));
  assert.match(prompt, /Attempt 2: a completed mailbox greeting/);
  assert.match(prompt, /goes directly to recorded_no_voicemail_exit, silently, before skip_turn/);
  assert.match(prompt, /Never use voicemail_detection, speak, leave a message or wait for another beep/);
  assert.match(prompt, /Wrong-person voicemail protection applies only to a recording, not a live admin/);
});
