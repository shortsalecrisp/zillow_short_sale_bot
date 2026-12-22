import assert from "node:assert/strict";
import test, { after } from "node:test";
import axios from "axios";

process.env.BASE_URL = "https://example.com";
process.env.TEST_MODE = "true";
process.env.TELNYX_API_KEY = "test";
process.env.TELNYX_CALLER_ID = "+12175550100";
process.env.TELNYX_CONNECTION_ID = "test";
process.env.TELNYX_OUTBOUND_VOICE_PROFILE_ID = "test";
process.env.TEST_DESTINATION_NUMBER = "+12175550101";
process.env.ELEVENLABS_API_KEY = "synthetic-test-key";
process.env.ELEVENLABS_BASE_URL = "https://elevenlabs.invalid/measurement-post-call-test";
process.env.GOOGLE_APPS_SCRIPT_WEBHOOK_URL = "https://sheet.invalid/measurement-post-call-test";
process.env.GOOGLE_APPS_SCRIPT_TOKEN = "fictional-voice-token";
process.env.GOOGLE_SHEETS_SPREADSHEET_ID = "synthetic-measurement-sheet";
process.env.GOOGLE_SHEETS_TAB_NAME = "SyntheticMeasurementLeads";
process.env.CALL_TRANSCRIPT_EMAILS_ENABLED = "false";
process.env.SMTP_HOST = "";
process.env.SMTP_USER = "";
process.env.SMTP_PASS = "";
process.env.ALERT_EMAIL_TO = "";

const originalAdapter = axios.defaults.adapter;

test("named professional office and acknowledged live identity mismatch are distinct from agent hangups", async () => {
  const { getAuthoritativeTerminalCallResult } = await import("../src/lib/elevenLabsPostCall");
  const expected = { firstName: "Alex", lastName: "Sample", fullName: "Alex Sample" };
  const user = (message: string) => ({ role: "user", message });
  const agent = (message: string) => ({ role: "agent", message });
  const terminal = (transcript: Array<{ role: string; message: string }>, has_user_audio = true) =>
    getAuthoritativeTerminalCallResult({ status: "done", has_user_audio, transcript }, 1, expected);
  const office = user("Metro Professionals, this is Casey. Hello?");
  const opener = agent("Hi, this is Maya with Crisp Short Sales.");
  const wrong = agent("Sorry, I reached the wrong contact. Thanks for correcting...");
  assert.equal(terminal([office, opener]), "gatekeeper_admin_early_exit");
  assert.notEqual(terminal([office, opener], false), "gatekeeper_admin_early_exit");
  assert.notEqual(terminal([user("Metro Professionals, this is Alex. Hello?"), opener]), "gatekeeper_admin_early_exit");
  assert.notEqual(terminal([office, agent("Is this Alex?"), user("Yes."), opener]), "gatekeeper_admin_early_exit");
  assert.equal(terminal([user("Alec Rutherford."), wrong]), "wrong_contact");
  assert.notEqual(terminal([user("Alec Sampel."), wrong]), "wrong_contact");
  assert.notEqual(terminal([user("Alec Rutherford."), wrong], false), "wrong_contact");
  assert.notEqual(terminal([user("Alec Rutherford."), wrong, user("No, this is Alex Sample.")]), "wrong_contact");
});

test("named mailbox variants and clear office and listing corrections survive generic hangup labels", async () => {
  const { getAuthoritativeTerminalCallResult } = await import("../src/lib/elevenLabsPostCall");
  const expected = { firstName: "Alex", lastName: "Sample", fullName: "Alex Sample" };
  const user = (message: string) => ({role: "user", message});
  const agent = (message: string) => ({role: "agent", message});
  const terminal = (transcript: Array<{role: string; message: string}>, attempt = 1) =>
    getAuthoritativeTerminalCallResult({status: "done", has_user_audio: true, transcript}, attempt, expected);
  for (const msg of [
    "Hello, and thank you for calling Alex Sample, your Realtor. I'm sorry that I've missed your call, but if you leave me a message, I'll return your call as soon as possible.",
    "Hello, and thank you so much for choosing the Alex Sample Team. Please leave me a message, and I will call you back as soon as I'm able. Make it a fantastic day.",
    "Hi, you've reached Alex Sample. I can't come to the phone right now. Leave me a message and I'll call you back. Thanks.",
  ]) {
    assert.equal(terminal([user(msg)]), "voicemail_reached");
    assert.equal(terminal([user(msg)], 2), "voicemail_reached_final_attempt");
    assert.notEqual(terminal([user(msg),agent("Hello?"),user("Yes, I'm here. What is this about?")]), "voicemail_reached");
  }
  const opener = agent("Hi, this is Maya with Crisp Short Sales. We help with...");
  assert.equal(terminal([user("Example Selling Houses, this is Casey."),opener]), "gatekeeper_admin_early_exit");
  assert.notEqual(terminal([user("Hello, this is Casey."),opener]), "gatekeeper_admin_early_exit");
  const question = agent("Do you have the listing at that address?");
  const correction = agent("Sorry, I reached the wrong contact. Thanks for correcting me.");
  assert.equal(terminal([question,user("Uh, no, I do not."),correction]), "wrong_contact");
  assert.notEqual(terminal([question,user("No, I do not need your help."),correction]), "wrong_contact");
});

test("final screening, mailbox, carrier, and reciprocal conversation evidence controls outcome and metrics", async () => {
  const { getAuthoritativeTerminalCallResult, getExplicitCallbackConsent, buildVoiceResponseStatus } =
    await import("../src/lib/elevenLabsPostCall");
  const { buildVoicePerformanceLog } = await import("../src/lib/elevenLabsPerformanceLog");
  const user = (message: string) => ({ role: "user", message });
  const agent = (message: string) => ({ role: "agent", message });
  const screen = [
    user("Hi. If you record your name and reason for calling, I'll see if this person is available."),
    agent("Maya with Crisp Short Sales, about the short-sale listing."),
    user("Thanks, Maya. Please stay on the line."),
  ];
  const delivered = {
    role: "agent",
    tool_results: [{ tool_name: "voicemail_detection", is_error: false, result: { voicemail_message: "Voicemail message" } }],
  };
  const cases = [
    { attempt: 1, result: "voicemail_reached", bucket: "voicemail", transcript: [
      ...screen, user('It said, "Please leave a text. You can leave a message after the tone."'),
    ] },
    { attempt: 2, result: "voicemail_reached_final_attempt", bucket: "voicemail", transcript: [
      user("Hi. Thanks for your contact. Unfortunately, I'm not available at this moment, but if you leave a brief message, I will call you as soon as it's possible. Gracias."),
    ] },
    { attempt: 2, result: "voicemail_reached_final_attempt", bucket: "voicemail", transcript: [
      user("Hello. Please state your name after the tone, and Google Voice will try to connect you."),
      agent("Maya with Crisp Short Sales, about the short-sale listing."),
      user("Hello. You've reached the office for Alex Sample. Please leave me your name, number, and message, and I will return your phone call as soon as I am able. You can also text this line."),
    ] },
    { attempt: 2, result: "identity_mismatch_voicemail", bucket: "voicemail", transcript: [
      user("Thank you for calling Alec Placeholder with Example Realty. I can't make it to the phone right now, but if you leave me your name and number, I will return your phone call just as soon as I can."),
    ] },
    { attempt: 2, result: "voicemail_reached_final_attempt", bucket: "voicemail", transcript: [
      user("Hey, this is Alex. Sorry I missed your call, but please leave me a message and I'll get back to you shortly. Thank you."),
    ] },
    { attempt: 1, result: "voicemail_left", bucket: "voicemail", transcript: [
      ...screen, user("I'm sorry, this person is not available. If you would like to leave an additional message, please reply after the tone."),
      delivered,
    ] },
    { attempt: 1, result: "agent_not_available", bucket: "recorded_screener", transcript: [
      ...screen, user("I'm sorry, this person is not available. If you would like to leave an additional message, please reply after the tone."),
    ] },
    { attempt: 1, result: "no_answer_first_attempt", bucket: "ivr", transcript: [
      agent("Sorry, could you ..."), user("440-555-0100 is not available."),
    ] },
    { attempt: 1, result: "apparent_human_early_exit", bucket: "apparent_human", transcript: [
      user("Eight."), agent("Is 123 Main Street your listing?"), user("I-- yes."),
      agent("Would help with lender paperwork or calls be useful for this listing?"), user("I might be a cash buyer."),
      agent("Are you representing the seller for the house at 123 Main Street?"), user("Yeah."),
      agent("Would help with lender paperwork or calls be useful for this listing?"), user("Now?"),
      agent("Would you like me to check if he's available to speak with you?"),
    ] },
  ];
  for (const { attempt, result, bucket, transcript } of cases) {
    const conversation = { status: "done", transcript };
    const classification = getAuthoritativeTerminalCallResult(conversation, attempt, {
      firstName: "Alex", lastName: "Sample", fullName: "Alex Sample",
    });
    assert.equal(classification, result, transcript.map(turn => "message" in turn ? turn.message : "").join("\n"));
    assert.equal(getExplicitCallbackConsent(conversation), undefined);
    const metrics = JSON.parse(buildVoicePerformanceLog({
      conversation, conversationId: "conv_synthetic", outcome: buildVoiceResponseStatus(result),
      metadata: { rowNumber: 123, fullName: "Alex Sample", callAttemptNumber: attempt },
      summary: "", transcript: "", terminalCallResult: classification,
    }).split("\n").slice(1).join("\n"));
    assert.equal(metrics.contactEvidence.reviewBucket, bucket);
    assert.equal(metrics.flags.voicemailDetected, bucket === "voicemail");
    assert.equal(metrics.handoffEvidence.clearLiveTransferConsent, false);
  }
});

test("carrier record prompts and clipped office greetings share a terminal voicemail decision with metrics", async () => {
  const { getAuthoritativeTerminalCallResult } = await import("../src/lib/elevenLabsPostCall");
  const { buildVoicePerformanceLog } = await import("../src/lib/elevenLabsPerformanceLog");
  const cases = [
    ["The person you've dialed can't take your call now.",
      "At the tone, please record your message. When you've finished recording, simply hang up or press # for further options.",
      "I couldn't hear you. Please try again. At the tone, please record your message. When you've finished recording, simply hang up or press pound for further options.",
      "Sorry you're having trouble. Please try again later. Goodbye."],
    ["Please leave your message for 904-555-0100.",
      "Nothing has been recorded. Record your message after the tone. Simply hang up when done, or for delivery options, press the pound sign.",
      "Thank you for calling. Good"],
    ["Please leave a brief but detailed message, and someone will return your call as soon as possible. Thank you, and have a great day."],
  ];
  for (const turns of cases) {
    const transcript = turns.map(message => ({ role: "user", message }));
    const conversation = { status: "done", has_user_audio: true, transcript };
    assert.equal(getAuthoritativeTerminalCallResult(conversation, 1), "voicemail_reached");
    assert.equal(getAuthoritativeTerminalCallResult(conversation, 2), "voicemail_reached_final_attempt");
    const metrics = JSON.parse(buildVoicePerformanceLog({
      conversation, conversationId: "conv_synthetic", outcome: "", summary: "", transcript: "",
      metadata: { rowNumber: 123, fullName: "Alex Sample", callAttemptNumber: 2 },
    }).split("\n").slice(1).join("\n"));
    assert.equal(metrics.contactEvidence.reviewBucket, "voicemail");
    const resumed = { ...conversation, transcript: [...transcript, { role: "user", message: "Hello, this is Alex. How can I help you?" }] };
    assert.doesNotMatch(getAuthoritativeTerminalCallResult(resumed, 2) ?? "", /^voicemail_/);
  }
});

test("brief refusals close a specific lender-help offer without consuming later requests", async () => {
  const { getAuthoritativeTerminalCallResult } = await import("../src/lib/elevenLabsPostCall");
  const user = (message: string) => ({ role: "user", message });
  const agent = (message: string) => ({ role: "agent", message });
  const screen = [user("If you record your name and reason for calling, I'll see if this person is available."),
    agent("Maya with Crisp Short Sales."), user("Thanks, Maya. Please stay on the line."), user("Good morning. This is Alex.")];
  const listing = agent("Hi, this is Maya with Crisp Short Sales. We help with short-sale lender paperwork. Is 123 Main Street your listing?");
  const help = agent("Would help with lender paperwork or calls be useful for this listing?");
  const terminal = (transcript: typeof screen) => getAuthoritativeTerminalCallResult({ status: "done", transcript }, 2, { firstName: "Alex" });
  assert.equal(terminal([...screen, listing, user("Don't need the help. Thank you.")]), "answered_not_interested");
  assert.equal(terminal([...screen, listing, user("Yes."), help, user("I don't think so."),
    agent("Understood. Thanks for letting me know.")]), "answered_not_interested");
  for (const turns of [[listing, user("I don't think so.")],
    [help, user("I don't think so. Can you email me the details?")],
    [help, user("I don't think so."), user("Actually, could you explain what you do first?")]]) {
    assert.notEqual(terminal([...screen, ...turns]), "answered_not_interested");
  }
});

test("carrier and office mailboxes override generic disconnects, not a later live exchange", async () => {
  const api = await import("../src/lib/elevenLabsPostCall");
  const user = (message: string) => ({role:"user", message});
  const agent = (message: string) => ({role:"agent", message});
  const receipt = (transcript: ReturnType<typeof user>[]) => ({
    status:"done", metadata:{ termination_reason:"Client disconnected: 1000" }, transcript,
  });
  for (const turns of [
    [user("..."), user("Please leave your message for 812-896-7809.")],
    [user("Please leave your message for 812-896-7809."), user("Nothing has been recorded. Record your message after the tone. Simply hang up when done, or for delivery options, press the pound sign."), user("Thank you for calling. Goodbye.")],
    [user("Thank you so much for calling the Example Group, brokered by Example Realty, LLC, and the office of Alex Example. We are so sorry that we missed your call, but your call is very important to us. So if you would be so kind as to leave your name, phone number, purpose of your call, and property information, we will get back to you as soon as possible. Thank you so much, and have a great day."), user("Leave your message at the tone. Press # when finished.")],
    [user("Hi, this is Marian. For a quick answer, please send me a text or leave me a voicemail, and I will get back to you as soon as possible. Have a great day.")],
  ]) {
    const final = receipt(turns);
    assert.equal(api.getAuthoritativeTerminalCallResult(final, 1), "voicemail_reached");
    assert.equal(api.getAuthoritativeTerminalCallResult(final, 2), "voicemail_reached_final_attempt");
    assert.equal(api.shouldTreatAsAgentHungUp(final), false);
    assert.equal(api.getExplicitCallbackConsent(final), undefined);
    const human = receipt([...turns,user("Hello, this is the listing agent. What is this about?"),
      agent("Could Yoni call you back?"),user("Yes, please call me back.")]);
    assert.equal(api.shouldTreatAsVoicemail(human), false);
    assert.ok(api.getExplicitCallbackConsent(human));
    assert.equal(api.getAuthoritativeTerminalCallResult(receipt([...turns,user("Hello, this is the listing agent. Take me off your call list.")]),2),"do_not_call");
  }
});

test("a concise answer to the lender-help question wins over generic disconnect", async () => {
  const api = await import("../src/lib/elevenLabsPostCall");
  const classify = (answer: string, question = "Would help with lender paperwork or calls be useful for this listing?") =>
    api.getAuthoritativeTerminalCallResult({
      status: "done",
      metadata: {termination_reason: "Client disconnected: 1000"},
      transcript: [
        {role: "user", message: "Hello. This is Alex."},
        {role: "agent", message: "Hi, this is Maya with Crisp Short Sales. We help with short-sale lender paperwork. Is 123 Main Street your listing?"},
        {role: "user", message: "Yes."},
        {role: "agent", message: question},
        {role: "user", message: answer},
        {role: "agent", message: "Understood. Thanks for letting me know."},
        {role: "user", message: "..."},
        {role: "user", message: "Can I clean up the"},
      ],
    }, 1, {firstName: "Alex"});
  assert.equal(classify("No, it's fine."), "answered_not_interested");
  assert.notEqual(classify("No, it's fine, but can you tell me what you charge?"), "answered_not_interested");
  assert.notEqual(classify("No, it's fine.", "Can you hear me?"), "answered_not_interested");
});

test("final opt-out and the carrier's recording result control terminal disposition", async () => {
  const { getAuthoritativeTerminalCallResult } = await import("../src/lib/elevenLabsPostCall");
  const classify = (messages: string[], attempt = 1) => getAuthoritativeTerminalCallResult({
    status: "done",
    transcript: messages.map(message => ({ role: "user", message })),
  }, attempt);
  assert.equal(classify(["Hello?", "Take me off of your call list."]), "do_not_call");
  assert.notEqual(classify(["Please don't take me off of your call list."]), "do_not_call");
  assert.equal(classify(["I apologize, I am away from my phone or helping another client. If you will, please leave your name and number and a brief message, and I will get back to you as soon as possible."], 2), "voicemail_reached_final_attempt");
  assert.equal(classify(["Please leave your message. Sorry, mailbox is full. To send an SMS notification, press five."], 2), "voicemail_reached_final_attempt");
  assert.equal(classify(["Nothing has been recorded. Record your message after the tone. Simply hang up when done, or for delivery options, press the pound sign."]), "voicemail_reached");
  assert.notEqual(classify(["Nothing has been recorded about this listing."]), "voicemail_reached");
});

test("carrier recording rejection outranks native voicemail success and intended speech", async () => {
  const {getAuthoritativeTerminalCallResult, getVoicemailOrNoAnswerCallResult} = await import("../src/lib/elevenLabsPostCall");
  const greeting = {role:"user", message:"You've reached the voicemail box for Alex Owner. Please leave me a message and I'll return your call promptly. Thank you."};
  const rejected = {role:"user", message:"We didn't get your message either because you were not speaking or because of a bad connection"};
  const assistant = {role:"agent", message:"Hi, this is Maya with Crisp Short Sales. Give him a call back at 404-300-9526 when you get a chance. Thanks.",
    agent_metadata:{workflow_node_id:"first_attempt_voicemail"},
    tool_results:[{tool_name:"voicemail_detection",is_error:false,is_blocked:false,result_value:JSON.stringify({result_type:"voicemail_detection_success",status:"success",voicemail_message:"Hi, this is Maya with Crisp Short Sales."})}]};
  for(const transcript of [[greeting, rejected, assistant], [greeting, assistant, rejected],
    [greeting, assistant, rejected, {role:"user",message:"[skip_turn_wait_elapsed]"}],
    [greeting, assistant, rejected, {role:"user", message:"To disconnect, press one. To record your message, press two."},
      {role:"user", message:"Your message has been sent. Goodbye."}]]) {
    const call = {status:"done",transcript,metadata:{call_duration_secs:48,termination_reason:"voicemail_detection tool was called."}};
    assert.equal(getAuthoritativeTerminalCallResult(call,1),"voicemail_reached");
    assert.equal(getVoicemailOrNoAnswerCallResult(call,1),"voicemail_reached");
    assert.equal(getAuthoritativeTerminalCallResult(call,2),"voicemail_reached_final_attempt");
  }
  assert.equal(getAuthoritativeTerminalCallResult({status:"done",transcript:[greeting,rejected,
    {role:"user",message:"I'm here. Please do not call me again."}]},1),"do_not_call");
});

test("split final mailbox is voicemail, but does not erase a later live request", async () => {
  const { getAuthoritativeTerminalCallResult, shouldTreatAsVoicemail } = await import("../src/lib/elevenLabsPostCall");
  const transcript = [
    "Hi, this is Alex Owner. I can't answer your call right now.",
    "Please leave me a message.",
    "I will get back to you as soon as possible. Thank you.",
  ].map(message => ({ role: "user", message }));
  assert.equal(getAuthoritativeTerminalCallResult({ status: "done", transcript }, 2), "voicemail_reached_final_attempt");
  assert.equal(shouldTreatAsVoicemail({ status: "done", transcript: [
    ...transcript, { role: "user", message: "This is Alex. Can you call me back later?" },
  ] }), false);
});

test("terminal menu, Google screening and a final service refusal win over provisional labels", async () => {
  const api = await import("../src/lib/elevenLabsPostCall");
  const user = (message: string) => ({role:"user", message});
  const agent = (message: string) => ({role:"agent", message});
  const classify = (transcript: Array<{role:string;message:string}>, attempt = 1) =>
    api.getAuthoritativeTerminalCallResult({status:"done", transcript}, attempt, {firstName:"Taylor"});
  const menu = user("Para volver a escuchar su mensaje, oprima uno. Para borrar y volver a grabar su mensaje, oprima tres.");
  assert.equal(classify([user("Hola, mi nombre es Taylor."), agent("Hola Taylor."), menu], 2), "voicemail_reached_final_attempt");
  assert.notEqual(classify([menu, user("This is Taylor, the listing agent.")], 2), "voicemail_reached_final_attempt");
  const google = [
    user("Hi. I'm call assist by Google, recording this call for the person you're trying to reach."),
    agent("Maya."),
    user("Hello? Before I try to connect you, could you please give me a quick description of why you're calling?"),
    agent("Maya with Crisp Short Sales."),
    user("Unfortunately, the person you're calling cannot take your call right now. Have a nice day."),
  ];
  assert.equal(classify(google), "agent_not_available");
  const decline = [
    user("Hello?"), agent("Is 123 Example Lane your listing?"), user("Yes."),
    agent("Would help with lender paperwork or calls be useful for this listing?"), user("Yes."),
    agent("No, we're a separate short-sale processing service, not the bank. Do you still..."),
    user("No. No, thank you. N- no, we don't need it. Thank you so much."),
    agent("Understood. Thanks for letting me know."), user("Oh, okay."),
  ];
  assert.equal(classify(decline), "answered_not_interested");
  assert.notEqual(classify([...decline, user("Actually, please call me tomorrow at one.")]), "answered_not_interested");
});

test("a confirmed appointment and matching final callback receipt count as captured, never completed", async () => {
  const {getCallbackAppointmentTimeForPerformance} = await import("../src/lib/elevenLabsPostCall");
  const {buildVoicePerformanceLog} = await import("../src/lib/elevenLabsPerformanceLog");
  const transcript = [
    {role:"user",message:"Taylor."},
    {role:"agent",message:"Hi, is 123 Example Lane your listing?"},
    {role:"user",message:"Yes."},
    {role:"agent",message:"Would you like me to see if Yoni, our short-sale specialist, can join this call now?"},
    {role:"user",message:"Oh, is there anything that I can set an appointment for tomorrow around 1 o'clock?"},
    {role:"agent",message:"Sure, I can request a callback from Yoni for tomorrow around one o'clock. Is this the best number for him to reach you?"},
    {role:"user",message:"Yes."},
    {role:"agent",message:"Thanks. I've received your callback request.",tool_results:[
      {tool_name:"callback_requested",result_value:JSON.stringify({requestCaptured:true,callbackTime:"tomorrow around one o'clock"})},
    ]},
    {role:"user",message:"Thank you. Thank you."},
  ];
  const callbackAppointmentTime = getCallbackAppointmentTimeForPerformance({status:"done",transcript});
  assert.equal(callbackAppointmentTime, "tomorrow around 1 o'clock");
  assert.equal(getCallbackAppointmentTimeForPerformance({status:"done",transcript:[...transcript,{role:"user",message:"Cancel that callback."}]}), undefined);
  const parse = (conversationId: string, useReceipt = true) => JSON.parse(buildVoicePerformanceLog({
    conversationId, callbackAppointmentTime, callbackConsent:null, metadata:{rowNumber:4, fullName:"Taylor Sample",callAttemptNumber:1},
    conversation:{conversation_id:"appointment",status:"done",transcript:useReceipt ? transcript : transcript.map(({tool_results,...turn})=>turn)},
    outcome:"Callback requested",summary:"",transcript:"",
  }).split("\n").slice(1).join("\n")).handoffEvidence;
  assert.equal(parse("appointment").callbackRequested, true);
  assert.equal(parse("appointment").callbackRequestCaptured, true);
  assert.equal(parse("appointment").callbackCompleted, null);
  assert.equal(parse("other").callbackRequestCaptured, false);
  assert.equal(parse("appointment", false).callbackRequestCaptured, false);
});

test('completed broker mailbox never becomes a gatekeeper, delivery proof or callback request', async () => {
  const api = await import('../src/lib/elevenLabsPostCall');
  const greeting = "This is Lee Synthetic, associate broker with Synthetic Realty. Thank you so much for your call today. Please feel free to leave a message, send me a text, and your phone number, and I'll certainly give you a call back as soon as possible. You have a great day. Bye-bye.";
  const c = {status:'done',has_user_audio:true,transcript:[{role:'user',message:'...'},{role:'agent',message:'Sorry, could you ...'},{role:'user',message:greeting}]};
  assert.equal(api.getAuthoritativeTerminalCallResult(c,1,{firstName:'Lee'}),'voicemail_reached');
  assert.equal(api.getAuthoritativeTerminalCallResult(c,2,{firstName:'Lee'}),'voicemail_reached_final_attempt');
  assert.equal(api.getExplicitCallbackConsent(c),undefined);
  assert.equal(api.hasLiveHumanGatekeeperEvidence(c),false);
  const live={...c,transcript:[...c.transcript,{role:'user',message:"I'm Lee. Please call me tomorrow at ten."}]};
  assert.equal(api.shouldTreatAsVoicemail(live),false);assert.ok(api.getExplicitCallbackConsent(live));
});

test("final screen, accepted admin message and lender-side decline outrank generic outcomes", async () => {
  const api = await import("../src/lib/elevenLabsPostCall");
  const classify = (items: string[], firstName: string, attempt = 1) => api.getAuthoritativeTerminalCallResult({
    status: "done", has_user_audio: true,
    transcript: items.map((message, index) => ({ role: index % 2 === 0 ? "user" : "agent", message })),
  }, attempt, { firstName });
  const recorded = ["Hi, if you record your...", "I'm Maya with Crisp Short Sales. How can I help?", "..."];
  assert.equal(classify(recorded, "Andrew", 2), "agent_not_available");
  assert.notEqual(classify([...recorded.slice(0, 2), "This is Andrew. How can I help?"], "Andrew", 2), "agent_not_available");
  const gatekeeper = ["Zara's phone, this is Jen.", "Hi, Maya with Crisp Short Sales.",
    "Zara is unavailable, but I'm her assistant, Jen. Could you please leave your contact details?",
    "Yoni is our short sale specialist and his direct number is four zero four.",
    "Got it. I will pass those details about Yoni to Zara for review.", "Thank you, Jen.", "I will let Zara know."];
  assert.equal(classify(gatekeeper, "Zara"), "gatekeeper_admin_early_exit");
  assert.equal(api.hasCompletedGatekeeperMessage({ transcript: gatekeeper.slice(0, 4).map((message, index) => ({
    role: index % 2 === 0 ? "user" : "agent", message,
  })) }), false);
  const decline = ["Hello?", "Is Thirty Five East 1225 South your listing?", "Yes, it is.",
    "Would help with lender paperwork or calls be useful for this listing?",
    "No, I've already got contacts with the bank. I think I'm, I think I'm okay. We'll wait and see, but so far, so good.",
    "Understood. Thanks for letting me know.", "Okay. Yep. Thanks."];
  assert.equal(classify(decline, "Mindi"), "answered_not_interested");
  const screened = ["Hi. If you record your name and reason for calling, I'll see if this person is available.",
    "Maya with Crisp Short Sales, about the short-sale listing.", "Thanks, Maya. Hello?", "Hi, this is Maya with Crisp Short Sales."];
  assert.equal(classify(screened, "Pedro", 2), "agent_not_available");
  assert.notEqual(classify([...screened, "This is Pedro. What can I help with?"], "Pedro", 2), "agent_not_available");
  const namedCoverage = [...screened.slice(0, 2), "Thanks, Maya. Please stay on the line.", "...",
    "Hi, this is Catherine. Hello.", "Hi, this is Maya with Crisp Short Sales. Is Fourteen Oh Eight Solar your listing?",
    "Yes.", "Would help with lender paperwork or calls be useful for this listing?", "I am using shortsale.co.",
    "Understood. Thanks for letting me know."];
  assert.equal(classify(namedCoverage, "Catharine"), "answered_not_interested");
  namedCoverage[8] = "I am using shortsale.co. Could you call me tomorrow at ten?";
  assert.notEqual(classify(namedCoverage, "Catharine"), "answered_not_interested");
});

test("approved plural opt-out wins and filler timing never invents or overrides consent", async () => {
  const api = await import('../src/lib/elevenLabsPostCall');
  const optout={status:'done',transcript:[{role:'agent',message:'Would help with lender paperwork or calls be useful for this listing?'},{role:'user',message:'No, we already got it. Take us off your list.'}]};
  assert.equal(api.shouldTreatAsDoNotCall(optout),true);
  assert.equal(api.getVoiceContactRequestResult(optout),'do_not_call');
  const timing=[{role:'agent',message:'Would you like me to request a callback?'},{role:'user',message:'Yes.'},{role:'agent',message:'What time would you like to request?'},{role:'user',message:'Mm. Today at 4:00 p.m.'}];
  assert.equal(api.getExplicitCallbackConsent({transcript:timing})?.callbackTime,'Today at 4:00 p.m');
  assert.equal(api.getExplicitCallbackConsent({transcript:timing.slice(2)}),undefined);
  assert.equal(api.getExplicitCallbackConsent({transcript:[...timing,{role:'user',message:'Cancel the callback.'}]}),undefined);
  assert.equal(api.getExplicitCallbackConsent({transcript:[...timing,{role:'user',message:'Take us off your list.'}]}),undefined);
});

test("terminal IVR meta-commentary remains unavailable, not a live contact request", async () => {
  const api = await import('../src/lib/elevenLabsPostCall');
  const c={status:'done',transcript:[
    {role:'user',message:"Thank you for calling our mortgage office. If you know your party's extension, dial it now. For assistance dial zero."},
    {role:'agent',message:"Understood. I'll remain silent and wait for a live person or further instructions."},
    {role:'user',message:"Understood. I'll remain silent and wait for a live person or further instructions."},
  ]};
  assert.equal(api.getAuthoritativeTerminalCallResult(c,1),'agent_not_available');
  assert.equal(api.getExplicitCallbackConsent(c),undefined);
  assert.equal(api.getVoiceContactRequestResult(c),undefined);
  assert.equal(api.getVoiceContactRequestResult({...c,transcript:[...c.transcript,{role:'user',message:'Please call me back tomorrow at ten.'}]}),undefined);
  assert.equal(api.getExplicitCallbackConsent({...c,transcript:[...c.transcript,{role:'user',message:'Please call me back tomorrow at ten.'}]})?.callbackTime,'tomorrow at ten');
});

test('Compass first live office pickup after IVR outranks identity-mismatch voicemail', async () => {
  const api = await import('../src/lib/elevenLabsPostCall');
  const c = {status:'done', has_user_audio:true, transcript:[
    {role:'user',message:'Thank you for calling Compass. Press one to speak to our front desk, press two for a dial-by-name directory, and press zero to leave a voicemail.'},
    {role:'user',message:'Thank you for calling Compass. This is Allie. How can I help you?'},
    {role:'agent',message:"Hi, this is Maya with Crisp Short Sales. We help with short-sale lender paperwork. I'm calling about..."},
  ]};
  assert.equal(api.shouldTreatAsIdentityMismatchVoicemail(c,'Emily'),false);
  assert.equal(api.getAuthoritativeTerminalCallResult(c,1,{firstName:'Emily'}),'gatekeeper_admin_early_exit');
  const recording = {...c,transcript:[c.transcript[0],{role:'user',message:'This is Allie. Please leave a message after the tone.'}]};
  assert.equal(api.getAuthoritativeTerminalCallResult(recording,1,{firstName:'Emily'}),'identity_mismatch_voicemail');
});

test("recorded no-voicemail greeting silently reaches voicemail without inventing delivery or contact consent", async () => {
  const api = await import("../src/lib/elevenLabsPostCall");
  const greeting = "Hola. Thank you for calling Jana. I am so sorry I'm not able to take your call. Please do not leave me a voicemail; please send me a text and I'll get back to you. Have a great day.";
  const c = { status: "done", has_user_audio: true, transcript: [{ role: "user", message: greeting }] };
  assert.equal(api.shouldTreatAsVoicemail(c), true);
  assert.equal(api.getAuthoritativeTerminalCallResult(c, 1, { firstName: "Jana" }), "voicemail_reached");
  assert.equal(api.getVoicemailOrNoAnswerCallResult(c, 2), "voicemail_reached_final_attempt");
  assert.equal(api.shouldTreatAsDoNotCall(c), false);
  assert.equal(api.getExplicitCallbackConsent(c), undefined);
  assert.equal(api.getVoiceContactRequestResult(c), undefined);
  const later = { ...c, transcript: [...c.transcript, { role: "user", message: "This is Jana. Please call me back tomorrow at 10." }] };
  assert.equal(api.shouldTreatAsVoicemail(later), false);
  assert.ok(api.getExplicitCallbackConsent(later));
  const optout = { ...c, transcript: [...c.transcript, { role: "user", message: "Please do not call me again." }] };
  assert.equal(api.shouldTreatAsDoNotCall(optout), true);
  assert.equal(api.getVoiceContactRequestResult(optout), "do_not_call");
  const actuallyDelivered = { ...c, transcript: [...c.transcript, { role: "agent", message: "Hi, this is Maya with Crisp Short Sales. Call back at 404-300-9526." }] };
  assert.equal(api.getVoicemailOrNoAnswerCallResult(actuallyDelivered, 1), "voicemail_left");
});
const measurementConversations = new Map<string, Record<string, unknown>>();
const measurementWrites: Array<Record<string, unknown>> = [];
const requestQueueRefill = async () => { measurementWrites.push({ action: "backend_queue_refill" }); };
const unexpectedRequests: string[] = [];
axios.defaults.adapter = async (request) => {
  if (request.method === "get" && request.baseURL === "https://elevenlabs.invalid/measurement-post-call-test") {
    const match = request.url?.match(/^\/v1\/convai\/conversations\/(conv_(?:measurement_[a-z_]+|fictionalemail[a-z]+))$/);
    const conversation = match && measurementConversations.get(match[1]);
    if (conversation) return { data: structuredClone(conversation), status: 200, statusText: "OK", headers: {}, config: request };
  }
  if (request.method === "post" && request.url === "https://sheet.invalid/measurement-post-call-test") {
    const body = JSON.parse(request.data);
    if (body.action === "request_maya_info_email_approval_v1") {
      measurementWrites.push(body);
      return { data: { ok: true, approval_id: "f645697d-ee0b-40c8-a3dd-0aee4e3892cb", approval_state: "pending",
        conversation_id: body.conversation_id, row: body.row }, status: 200, statusText: "OK", headers: {}, config: request };
    }
    if (body.action === "process_voice_queue" || (body.rowNumber === 123 && body.callAttemptNumber === 1)) {
      measurementWrites.push(body);
      const data = body.action === "process_voice_queue" ? { ok: true } : {
        ok: true, rowNumber: 123,
        fieldsWritten: ["synthetic:callResult", "synthetic:call_eligible", "synthetic:call_time_bucket", "synthetic:call_scheduled_for"],
      };
      return { data, status: 200, statusText: "OK", headers: {}, config: request };
    }
  }
  unexpectedRequests.push(`${request.method} ${request.baseURL ?? ""}${request.url ?? ""}`);
  throw new Error("Unexpected network request in measurement post-call test");
};
after(() => {
  axios.defaults.adapter = originalAdapter;
  assert.deepEqual(unexpectedRequests, []);
});

test("only the final successful Maya information tool receipt queues an approval for the confirmed recipient", async () => {
  const { processPostCallOutcomeFromConversationId } = await import("../src/lib/elevenLabsPostCall");
  for (const [tag, scenario] of [["ready", "ready"], ["cancelled", "cancelled"], ["unconfirmed", "unconfirmed"], ["test", "test"]]) {
    const id = "conv_fictionalemail" + tag;
    const email = "fictional@example.invalid";
    const receipt = { role: "agent", tool_results: [{ tool_name: "information_requested", request_id: "request-one",
      is_error: false, is_blocked: false, result_value: JSON.stringify({ ok: true, requestCaptured: true, email }) }] };
    measurementConversations.set(id, {
      conversation_id: id, status: "done", has_user_audio: true,
      metadata: { start_time_unix_secs: 1797850000, call_duration_secs: 50 },
      conversation_initiation_client_data: { dynamic_variables: {
        rowNumber: 123, callAttemptNumber: 1, agentName: "Alex Example", listingAddress: "2 Fictional Street",
        phone: "+12175550101", email: "different@example.invalid", testMode: scenario === "test",
      } },
      transcript: [
        { role: "agent", message: "Are you the listing agent for Fictional Street?" },
        { role: "user", message: "Yes, please email me more information." },
        { role: "agent", message: "Is fictional@example.invalid the best email?" },
        { role: "user", message: "Yes, that is my email." },
        { role: "agent", tool_calls: [{ tool_name: "information_requested", request_id: "request-one", parameters: { email } }] },
        ...(scenario === "unconfirmed" ? [] : [receipt]),
        ...(scenario === "cancelled" ? [{ role: "user", message: "Never mind, please don't send that." }] : []),
      ],
    });
    try {
      const before = measurementWrites.length;
      assert.equal(await processPostCallOutcomeFromConversationId(id, {
        requestQueueRefill, postSheetUpdate: async () => {},
      }), true);
      const approvals = measurementWrites.slice(before).filter(body => body.action === "request_maya_info_email_approval_v1");
      assert.equal(approvals.length, scenario === "ready" ? 1 : 0);
      if (scenario === "ready") assert.equal(approvals[0].email, email);
    } finally {
      measurementConversations.delete(id);
    }
  }
});

const rodrigoConversation = {
  status: "done",
  metadata: {
    termination_reason: "client disconnected",
  },
  analysis: {
    transcript_summary:
      "Rodrigo clarified that the listing was not a short sale and he was unavailable to talk.",
  },
  transcript: [
    { role: "assistant", message: '<break time="1.0s" /> Hi, is this Rodrigo?' },
    { role: "user", message: "This is Rodrigo. Yes, who's calling?" },
    {
      role: "assistant",
      message: "Hi Rodrigo, this is Emmy with Crisp Short Sales about your listing at 3720 Royal Crest. Got a quick second?",
    },
    { role: "user", message: "Uh, no, I don't, and it's not a short sale." },
    {
      role: "assistant",
      message:
        "Ok, thanks for letting me know. If anything ever changes in the future and you're looking for some additional help with these deals, please just keep us in mind. Thanks.",
    },
    { role: "user", message: "Thank you." },
  ],
} as const;

const taniaConversation = {
  status: "done",
  metadata: {
    termination_reason: "end_call tool was called.",
  },
  analysis: {
    transcript_summary:
      "An agent from Crisp Short Sales contacted Tania. Tania informed the agent that she already has a short sale negotiator, leading the agent to conclude the call.",
  },
  transcript: [
    { role: "assistant", message: "What's your plan for handling the short sale with the bank?" },
    { role: "user", message: "I have a short sale negotiator." },
    {
      role: "assistant",
      message:
        "Ok, well thanks for letting me know. If anything changes in the future and you're looking for some additional help, please just keep me in mind. Thanks!",
    },
  ],
} as const;

const danielConversation = {
  status: "done",
  metadata: {
    termination_reason: "Client disconnected: 1000",
  },
  analysis: {
    transcript_summary:
      "Dan clarified that he had already purchased the property from the bank and was not involved in a short sale.",
  },
  transcript: [
    { role: "assistant", message: "What's your plan for handling the short sale with the bank?" },
    { role: "user", message: "Uh, I don't have a short sale. I bought it from the bank." },
  ],
} as const;

const cinthiaFullMailboxConversation = {
  status: "done",
  metadata: {
    termination_reason: "Client disconnected: 1000",
    call_duration_secs: 22,
  },
  analysis: {
    transcript_summary:
      "The agent, Finn from Crisp Short Sales, attempted to contact the user regarding a short sale listing. The call went to voicemail, which indicated the user was unavailable. However, the voicemail system then stated that the mailbox was full and could not accept any messages, ending the call without the agent being able to leave a message.",
  },
  transcript: [
    { role: "agent", message: "Hi, this is Finn with Crisp Short Sales. I'm calling about your short sale listing." },
    {
      role: "user",
      message:
        "... not able to take your call right now. Please leave me a message and I will get back to you. Hola, se ha comunicado con Cynthia Martínez. Ahorita no está disponible para recibir su llamada. Por favor, de-dejar un mensaje. Gracias. The mailbox is full and cannot accept any messages at this time. Goodbye.",
    },
  ],
} as const;

const summerVoicemailConversation = {
  status: "done",
  metadata: {
    termination_reason: "voicemail_detection tool was called.",
    call_duration_secs: 43,
    features_usage: { voicemail_detection: { used: true } },
  },
  analysis: {
    transcript_summary:
      "The agent, Maya from Crisp Short Sales, attempted to discuss a short sale listing. Upon encountering an automated voicemail greeting, the agent left a detailed message.",
  },
  transcript: [
    { role: "agent", message: "Hi, this is Maya with Crisp Short Sales. I'm calling about your short sale listing." },
    {
      role: "user",
      message:
        "So your message is very important to me. Leave your name, number, and a brief message, and I'll get back to you shortly. Have a great day.",
    },
    {
      role: "agent",
      message:
        "Hi, this is Maya with Crisp Short Sales calling about the short sale listing at Ninety Five Oh Six One Waikalani. We specialize in helping agents with the short sale process and can handle the paperwork, phone calls, and the whole process with the lender to take that work off your shoulders. Yoni is our short sale specialist, and he can answer any questions you have. Give him a call back at 404-300-9526 when you get a chance. Thanks.",
      tool_calls: [{ tool_name: "voicemail_detection" }],
    },
  ],
} as const;

const parvanehGatekeeperHoldConversation = {
  status: "done",
  metadata: {
    termination_reason: "Client disconnected: 1000",
    call_duration_secs: 42,
  },
  analysis: {
    transcript_summary:
      "Maya contacted a receptionist regarding Parvaneh's short sale listing. The receptionist asked for Maya's name and reason for calling, then asked Maya to stay on the line while they checked availability.",
  },
  transcript: [
    {
      role: "assistant",
      message:
        "Hi Parvaneh, this is Maya with Crisp Short Sales about your short sale listing. Are you handling the bank side yourself?",
    },
    { role: "user", message: "Hi, if you record your name and reason for calling I'll see if this person is available." },
    {
      role: "assistant",
      message: "Hi, this is Maya with Crisp Short Sales, calling about Parvaneh's short sale listing at Thirteen Thirty Five Opechee.",
    },
    { role: "user", message: "Thanks. Please stay on the line." },
    { role: "assistant", message: "Sure, I'll wait." },
    { role: "user", message: "..." },
  ],
} as const;

const parvanehLiveSummaryGatekeeperHoldConversation = {
  status: "done",
  metadata: {
    termination_reason: "Client disconnected: 1000",
    call_duration_secs: 42,
  },
  analysis: {
    transcript_summary:
      "An agent from Crisp Short Sales contacted the recipient regarding Parvaneh's short sale listing. After the agent identified herself and the purpose of the call, the recipient requested the agent's name and reason for calling, then placed the agent on hold.",
  },
  transcript: [
    {
      role: "assistant",
      message:
        "Hi Parvaneh, this is Maya with Crisp Short Sales about your short sale listing. Are you handling the bank side yourself?",
    },
    { role: "user", message: "Hi, if you record your name and reason for calling I'll see if this person is available." },
    {
      role: "assistant",
      message: "Hi, this is Maya with Crisp Short Sales, calling about Parvaneh's short sale listing at Thirteen Thirty Five Opechee.",
    },
    { role: "user", message: "Thanks. Please stay on the line." },
    { role: "assistant", message: "Sure, I\u2019ll wait." },
    { role: "user", message: "..." },
  ],
} as const;

const lorettaMisfiredTransferConversation = {
  status: "done",
  metadata: {
    termination_reason: "Client disconnected: 1000",
    call_duration_secs: 69,
  },
  analysis: {
    transcript_summary:
      "The agent agreed to a call with Yoni Kutler, a short sale specialist, but the call ended during the attempted transfer.",
  },
  transcript: [
    {
      role: "agent",
      message:
        "Hi Loretta, Maya calling for Yoni Kutler about your short sale listing. Are you handling the bank side yourself?",
    },
    { role: "user", message: "Um, no, I'm not. Um, who is this?" },
    {
      role: "agent",
      message:
        "I'm with Crisp Short Sales, working with Yoni Kutler, our short sale specialist. We help agents with short sale bank paperwork and lender calls. Are you handling the bank side yourself?",
    },
    { role: "user", message: "No, we're not." },
    {
      role: "agent",
      message:
        "Got it. We can take the lender paperwork and follow-up off your plate at no cost to you or the seller. Would you rather have Yoni give you a quick call, or should I send over info?",
    },
    { role: "user", message: "Yeah, sure." },
    { role: "agent", message: "Ok, hold on, let me see if he's available one second." },
    { role: "agent", tool_calls: [{ tool_name: "live_transfer_requested" }] },
    {
      role: "agent",
      tool_results: [
        {
          tool_name: "live_transfer_requested",
          result_value: "Tool execution was abandoned because the call ended before the tool could complete",
        },
      ],
    },
  ],
} as const;

const pattyAcceptedTransferFallbackConversation = {
  status: "done",
  metadata: {
    termination_reason: "Client disconnected: 1000",
    call_duration_secs: 84,
  },
  analysis: {
    transcript_summary:
      "The agent agreed to be connected with Yoni. The transfer attempt failed, so Maya offered to have Yoni call the agent back.",
  },
  transcript: [
    { role: "assistant", message: "Yoni can explain the details better than I can. Want me to see if he's available now?" },
    { role: "user", message: "Okay." },
    { role: "assistant", message: "Would you like me to bring him in to the call?" },
    { role: "user", message: "Yes." },
    { role: "assistant", message: "Ok, hold on, let me see if he's available one second." },
    { role: "assistant", tool_calls: [{ tool_name: "live_transfer_requested" }] },
    {
      role: "assistant",
      message:
        "Sorry, I am having trouble patching him in, but I will text him and ask him to call you back ASAP. Is that ok?",
    },
  ],
} as const;

const providerQuotaFailureConversation = {
  status: "failed",
  metadata: {
    termination_reason: "error",
    error: {
      code: 1002,
      reason: "This request exceeds your quota limit.",
    },
  },
  analysis: {
    transcript_summary: "The conversation begins with Maya introducing herself before the provider failed.",
  },
  transcript: [{ role: "assistant", message: "Hi Celeste, this is Maya with Crisp Short Sales..." }],
} as const;

const providerLlmFailureConversation = {
  status: "failed",
  metadata: {
    termination_reason: "All LLMs have failed",
    error: {
      code: 1002,
      reason: "LLM Cascade Error: ",
      error_type: "llm_error",
    },
  },
  analysis: {
    transcript_summary:
      "The agent, identifying as Finn from Crisp Short Sales, reached a call screening assistant before the LLM failed.",
  },
  transcript: [
    { role: "agent", message: "This is Finn with Crisp Short Sales." },
    {
      role: "user",
      message: "Can you record your name and reason for calling? I'll see if this person is available.",
    },
    { role: "agent", tool_calls: [{ tool_name: "skip_turn" }] },
  ],
} as const;

const telnyxD17FailureConversation = {
  status: "failed",
  metadata: {
    termination_reason: "error",
    error: {
      code: 403,
      reason: "SIP status: 403. Account is disabled. D17",
    },
  },
  transcript: [],
} as const;

const georgeNetworkBlockedConversation = {
  status: "failed",
  metadata: {
    termination_reason: "error",
    error: {
      code: 603,
      reason: "SIP status: 603. Network Blocked",
    },
  },
  analysis: {
    transcript_summary: "The outbound call failed before the agent connected.",
  },
  transcript: [],
} as const;

test("post-call fallback detects ElevenLabs quota failures as provider quota and not a prospect outcome", async () => {
  const {
    buildVoiceResponseStatus,
    shouldTreatAsElevenLabsLlmFailure,
    shouldTreatAsProviderQuotaExceeded,
  } = await import("../src/lib/elevenLabsPostCall");

  assert.equal(shouldTreatAsProviderQuotaExceeded(providerQuotaFailureConversation), true);
  assert.equal(shouldTreatAsElevenLabsLlmFailure(providerQuotaFailureConversation), false);
  assert.equal(
    buildVoiceResponseStatus("provider_quota_exceeded"),
    "ElevenLabs quota exceeded - call not counted",
  );
});

test("post-call fallback separates ElevenLabs LLM cascade failures from quota", async () => {
  const {
    buildVoiceResponseStatus,
    shouldTreatAsElevenLabsLlmFailure,
    shouldTreatAsProviderQuotaExceeded,
    shouldTreatAsTelnyxD17Failure,
  } = await import("../src/lib/elevenLabsPostCall");

  assert.equal(shouldTreatAsElevenLabsLlmFailure(providerLlmFailureConversation), true);
  assert.equal(shouldTreatAsProviderQuotaExceeded(providerLlmFailureConversation), false);
  assert.equal(shouldTreatAsTelnyxD17Failure(providerLlmFailureConversation), false);
  assert.equal(
    buildVoiceResponseStatus("provider_llm_failure"),
    "ElevenLabs LLM cascade failure - call not counted",
  );
});

test("post-call fallback detects Telnyx D17 as a provider failure and not a prospect outcome", async () => {
  const { buildVoiceResponseStatus, shouldTreatAsProviderQuotaExceeded, shouldTreatAsTelnyxD17Failure } = await import(
    "../src/lib/elevenLabsPostCall"
  );

  assert.equal(shouldTreatAsTelnyxD17Failure(telnyxD17FailureConversation), true);
  assert.equal(shouldTreatAsProviderQuotaExceeded(telnyxD17FailureConversation), false);
  assert.equal(
    buildVoiceResponseStatus("provider_d17_failure"),
    "Telnyx account disabled (D17) - call not counted",
  );
});

test("post-call fallback gives SIP 603 Network Blocked a durable terminal outcome", async () => {
  const { buildVoiceResponseStatus, getTerminalFailedConversationCallResult } = await import(
    "../src/lib/elevenLabsPostCall"
  );

  const callResult = getTerminalFailedConversationCallResult(georgeNetworkBlockedConversation);
  assert.equal(callResult, "call_failed_before_completion");
  assert.equal(buildVoiceResponseStatus(callResult), "Call failed before completion");
});

test("post-call fallback retries only verified zero-duration 1011 pre-connection failures", async () => {
  const {
    buildVoiceResponseStatus,
    getTerminalFailedConversationCallResult,
    shouldRetryFailedConversationBeforeConnection,
  } = await import("../src/lib/elevenLabsPostCall");
  const failure = {
    status: "failed",
    has_audio: false,
    has_user_audio: false,
    has_response_audio: false,
    phone_call: { sip_call_id: "" },
    metadata: { call_duration_secs: 0, error: { code: 1011, reason: "update room failed: could not connect after timeout" } },
    transcript: [],
  } as const;
  assert.equal(shouldRetryFailedConversationBeforeConnection(failure), true);
  assert.equal(getTerminalFailedConversationCallResult(failure), "call_failed_before_completion_retryable");
  assert.equal(buildVoiceResponseStatus("call_failed_before_completion_retryable"),
    "Call failed before completion - one retry scheduled");
  assert.equal(shouldRetryFailedConversationBeforeConnection({ ...failure, phone_call: { sip_call_id: "sip-1" } }), false);
  assert.equal(shouldRetryFailedConversationBeforeConnection({ ...failure, transcript: [{ role: "user", message: "Hello" }] }), false);
  assert.equal(shouldRetryFailedConversationBeforeConnection(georgeNetworkBlockedConversation), false);
});

test("post-call fallback classifies an agent saying it is not a short sale as not_short_sale", async () => {
  const { buildVoiceResponseStatus, shouldTreatAsAgentHungUp, shouldTreatAsNotShortSale } = await import(
    "../src/lib/elevenLabsPostCall"
  );

  assert.equal(shouldTreatAsNotShortSale(rodrigoConversation), true);
  assert.equal(shouldTreatAsAgentHungUp(rodrigoConversation), false);
  assert.equal(buildVoiceResponseStatus("not_short_sale"), "Not a short sale");
});

test("post-call fallback classifies no short sale ownership explanations as not_short_sale", async () => {
  const { shouldTreatAsAgentHungUp, shouldTreatAsNotShortSale } = await import("../src/lib/elevenLabsPostCall");

  assert.equal(shouldTreatAsNotShortSale(danielConversation), true);
  assert.equal(shouldTreatAsAgentHungUp(danielConversation), false);
});

test("post-call fallback marks existing short sale help as already working with negotiator", async () => {
  const { buildVoiceResponseStatus, shouldTreatAsAgentHungUp, shouldTreatAsAlreadyHasShortSaleHelp } = await import(
    "../src/lib/elevenLabsPostCall"
  );

  assert.equal(shouldTreatAsAlreadyHasShortSaleHelp(taniaConversation), true);
  assert.equal(shouldTreatAsAgentHungUp(taniaConversation), false);
  assert.equal(buildVoiceResponseStatus("already_working_with_negotiator"), "Already working with negotiator");
});

test("post-call fallback classifies gatekeeper hold as agent unavailable instead of agent hangup", async () => {
  const { buildVoiceResponseStatus, shouldTreatAsAgentHungUp, shouldTreatAsAgentUnavailable } = await import(
    "../src/lib/elevenLabsPostCall"
  );

  assert.equal(shouldTreatAsAgentUnavailable(parvanehGatekeeperHoldConversation), true);
  assert.equal(shouldTreatAsAgentHungUp(parvanehGatekeeperHoldConversation), false);
  assert.equal(buildVoiceResponseStatus("agent_not_available"), "Agent was not available");
});

test("post-call fallback classifies live gatekeeper hold summaries as agent unavailable", async () => {
  const { shouldTreatAsAgentHungUp, shouldTreatAsAgentUnavailable } = await import("../src/lib/elevenLabsPostCall");

  assert.equal(shouldTreatAsAgentUnavailable(parvanehLiveSummaryGatekeeperHoldConversation), true);
  assert.equal(shouldTreatAsAgentHungUp(parvanehLiveSummaryGatekeeperHoldConversation), false);
});

test("post-call fallback reviews an ambiguous call-or-info choice without inventing callback consent", async () => {
  const {
    shouldTreatAsAgentHungUp,
    shouldTreatAsCallback,
    shouldTreatAsMisfiredTransferInterestedCallback,
    getUnconsentedTransferReviewResult,
  } = await import("../src/lib/elevenLabsPostCall");

  assert.equal(shouldTreatAsCallback(lorettaMisfiredTransferConversation), false);
  assert.equal(shouldTreatAsMisfiredTransferInterestedCallback(lorettaMisfiredTransferConversation), false);
  assert.equal(getUnconsentedTransferReviewResult(lorettaMisfiredTransferConversation), "contact_request_review");
  assert.equal(shouldTreatAsAgentHungUp(lorettaMisfiredTransferConversation), false);
});

test("post-call fallback preserves accepted-transfer interest without treating an unanswered callback offer as consent", async () => {
  const {
    shouldTreatAsAcceptedTransferCallback,
    shouldTreatAsAgentHungUp,
    shouldTreatAsMisfiredTransferInterestedCallback,
    getUnconsentedTransferReviewResult,
  } = await import("../src/lib/elevenLabsPostCall");

  assert.equal(shouldTreatAsAcceptedTransferCallback(pattyAcceptedTransferFallbackConversation), false);
  assert.equal(getUnconsentedTransferReviewResult(pattyAcceptedTransferFallbackConversation), "interested_followup_review");
  assert.equal(shouldTreatAsMisfiredTransferInterestedCallback(pattyAcceptedTransferFallbackConversation), false);
  assert.equal(shouldTreatAsAgentHungUp(pattyAcceptedTransferFallbackConversation), false);
});

test("post-call fallback accepts a separate actual yes to the callback offer after a failed transfer", async () => {
  const { shouldTreatAsAcceptedTransferCallback, getExplicitCallbackConsent } = await import("../src/lib/elevenLabsPostCall");
  const withConsent = { ...pattyAcceptedTransferFallbackConversation,
    transcript: [...pattyAcceptedTransferFallbackConversation.transcript, { role: "user", message: "Yes, that's fine." }],
  };
  assert.equal(shouldTreatAsAcceptedTransferCallback(withConsent), true);
  assert.equal(getExplicitCallbackConsent(withConsent)?.callbackTime, "asap");
});

test("post-call fallback treats screening recordings and canned ASAP fragments as unavailable", async () => {
  const {
    shouldTreatAsAgentHungUp,
    shouldTreatAsAgentUnavailable,
    shouldTreatAsCallback,
    shouldTreatAsRecordingArtifact,
  } = await import("../src/lib/elevenLabsPostCall") as typeof import("../src/lib/elevenLabsPostCall") & {
    shouldTreatAsCallback: (conversation: unknown) => boolean;
  };
  const conversation = {
    status: "done",
    metadata: { termination_reason: "Client disconnected: 1000" },
    analysis: { transcript_summary: "An automated call-screening service asked Maya to record her name and reason." },
    transcript: [
      { role: "user", message: "Please record your name and reason for calling." },
      { role: "assistant", message: "Maya with Crisp Short Sales, calling about a short sale listing." },
      { role: "user", message: "As soon as possible. Thank you." },
      { role: "assistant", tool_calls: [{ tool_name: "callback_requested" }] },
    ],
  };

  assert.equal(shouldTreatAsRecordingArtifact(conversation), true);
  assert.equal(shouldTreatAsAgentUnavailable(conversation), true);
  assert.equal(shouldTreatAsAgentHungUp(conversation), false);
  assert.equal(shouldTreatAsCallback(conversation), false);
});

test("full-mailbox recording is voicemail, not a human hangup", async () => {
  const {
    buildVoiceResponseStatus,
    getVoicemailOrNoAnswerCallResult,
    shouldTreatAsAgentHungUp,
    shouldTreatAsAgentUnavailable,
    shouldTreatAsVoicemail,
  } = await import("../src/lib/elevenLabsPostCall");
  const conversation = {
    status: "done",
    metadata: { termination_reason: "client disconnected" },
    analysis: { transcript_summary: "A personal voicemail greeting played, followed by a full-mailbox recording." },
    transcript: [
      { role: "user", message: "Hi, you've reached Shane Riley. Leave me a name and number and I'll return your call." },
      { role: "assistant", message: "Hi, this is Finn with Crisp Short Sales calling about the short-sale listing." },
      { role: "user", message: "The mailbox is full and cannot accept any messages at this time. Goodbye." },
    ],
  };
  assert.equal(shouldTreatAsVoicemail(conversation), true);
  assert.equal(getVoicemailOrNoAnswerCallResult(conversation, 1), "voicemail_reached");
  assert.equal(getVoicemailOrNoAnswerCallResult(conversation, 2), "voicemail_reached_final_attempt");
  assert.equal(buildVoiceResponseStatus("voicemail_reached"), "Voicemail reached - message not confirmed");
  assert.equal(
    buildVoiceResponseStatus("voicemail_reached_final_attempt"),
    "Voicemail reached on final attempt - message not confirmed",
  );
  assert.equal(shouldTreatAsAgentHungUp(conversation), false);
  assert.equal(shouldTreatAsAgentUnavailable(conversation), false);
});

test("unconfigured voicemail overrides an assistant pitch that was not delivered", async () => {
  const { getVoicemailOrNoAnswerCallResult, shouldTreatAsVoicemail } = await import("../src/lib/elevenLabsPostCall");
  const conversation = {
    status: "done",
    metadata: {
      termination_reason: "voicemail_detection tool was called.",
      features_usage: { voicemail_detection: { used: true } },
    },
    analysis: {
      transcript_summary: "The voicemail box has not been set up yet, so it could not receive a message.",
    },
    transcript: [
      {
        role: "user",
        message: "The person you are trying to reach has a voicemail box that has not been set up yet. Please try again later. Goodbye.",
      },
      {
        role: "assistant",
        message:
          "Hi, this is Maya with Crisp Short Sales calling about your short-sale listing. Give Yoni a call back at 404-300-9526 when you get a chance. Thanks.",
        tool_calls: [{ tool_name: "voicemail_detection" }],
        tool_results: [
          {
            tool_name: "voicemail_detection",
            result: { voicemail_message: "Hi, this is Maya with Crisp Short Sales. Call back at 404-300-9526." },
          },
        ],
      },
    ],
  };

  assert.equal(shouldTreatAsVoicemail(conversation), true);
  assert.equal(getVoicemailOrNoAnswerCallResult(conversation, 1), "voicemail_reached");
  assert.equal(getVoicemailOrNoAnswerCallResult(conversation, 2), "voicemail_reached_final_attempt");
});

test("live greeting followed by provider agent turn is a human early hangup, not no response", async () => {
  const { getVoicemailOrNoAnswerCallResult, shouldTreatAsAgentHungUp } = await import("../src/lib/elevenLabsPostCall");
  const conversation = {
    status: "done",
    has_user_audio: true,
    metadata: { termination_reason: "Client disconnected: 1000" },
    transcript: [
      { role: "user", message: "Hello?" },
      { role: "agent", message: "Hi, this is Finn with Crisp Short Sales. Is this Rachael?" },
    ],
  };
  assert.equal(getVoicemailOrNoAnswerCallResult(conversation, 2), undefined);
  assert.equal(shouldTreatAsAgentHungUp(conversation), true);
});

test("live greeting with no assistant turn is not pure no-answer", async () => {
  const {
    getVoicemailOrNoAnswerCallResult,
    shouldTreatAsHumanAnsweredNoBotResponse,
  } = await import("../src/lib/elevenLabsPostCall");
  const conversation = {
    status: "done",
    has_user_audio: true,
    metadata: { termination_reason: "Client disconnected: 1000" },
    analysis: { transcript_summary: "The call was marked no answer." },
    transcript: [
      { role: "user", message: "Hello?" },
      { role: "user", message: "Yeah." },
    ],
  };
  assert.equal(shouldTreatAsHumanAnsweredNoBotResponse(conversation), true);
  assert.equal(getVoicemailOrNoAnswerCallResult(conversation, 1), undefined);
});

test("explicit current service coverage outranks generic hangup", async () => {
  const { shouldTreatAsAlreadyHasShortSaleHelp, shouldTreatAsAgentHungUp } = await import("../src/lib/elevenLabsPostCall");
  const conversation = {
    status: "done",
    has_user_audio: true,
    metadata: { termination_reason: "Client disconnected: 1000" },
    transcript: [
      { role: "user", message: "I already have that service taken care of." },
      { role: "agent", message: "Understood. Thanks for letting me know." },
    ],
  };
  assert.equal(shouldTreatAsAlreadyHasShortSaleHelp(conversation), true);
  assert.equal(shouldTreatAsAgentHungUp(conversation), false);
});

test("AI screener hold and unavailable message outrank generic hangup", async () => {
  const { shouldTreatAsAgentHungUp, shouldTreatAsAgentUnavailable } = await import("../src/lib/elevenLabsPostCall");
  const conversation = {
    status: "done",
    metadata: { termination_reason: "Client disconnected: 1000" },
    analysis: { transcript_summary: "An AI assistant screened the call, asked Finn to hold, and said the intended recipient was busy." },
    transcript: [
      { role: "user", message: "Hi. I'm an AI assistant recording this call for the person you're trying to reach." },
      { role: "assistant", message: "This is Finn calling from Crisp Short Sales about a short-sale listing." },
      { role: "user", message: "Please hold while I connect you. The person you're calling is busy now. I'll let them know you called." },
    ],
  };
  assert.equal(shouldTreatAsAgentUnavailable(conversation), true);
  assert.equal(shouldTreatAsAgentHungUp(conversation), false);
});

test("explicit assistance refusal and opening no-thanks outrank generic hangup", async () => {
  const { shouldTreatAsAgentHungUp, shouldTreatAsNotInterested } = await import("../src/lib/elevenLabsPostCall");
  const lonnie = {
    status: "done",
    metadata: { termination_reason: "Client disconnected: 1000" },
    transcript: [
      { role: "user", message: "Hi, this is Lonnie." },
      { role: "assistant", message: "Would you like more details about how we assist with the short-sale process?" },
      { role: "user", message: "Actually, I don't believe we need any assistance. We have a pretty clear-cut plan to get this done." },
    ],
  };
  const kathie = {
    status: "done",
    metadata: { termination_reason: "Client disconnected: 1000" },
    transcript: [
      { role: "user", message: "Hello, this is Kathy." },
      { role: "assistant", message: "I'm calling about the short-sale paperwork. Is it okay if I ask one quick question about that?" },
      { role: "user", message: "No, thanks." },
    ],
  };
  const kelly = {
    status: "done",
    metadata: { termination_reason: "Client disconnected: 1000" },
    transcript: [
      { role: "user", message: "That would be me." },
      { role: "assistant", message: "Are there any specific lender requirements or documents you need help coordinating for this short sale at this time?" },
      { role: "user", message: "No." },
      { role: "user", message: "Um, no." },
    ],
  };
  const donnell = {
    status: "done",
    metadata: { termination_reason: "Client disconnected: 1000" },
    transcript: [
      { role: "user", message: "Yes, this is Donnell." },
      { role: "assistant", message: "Would help with lender paperwork or calls be useful?" },
      { role: "user", message: "Uh, no, not today." },
      { role: "assistant", message: "Understood. Thanks for your time." },
    ],
  };
  for (const conversation of [lonnie, kathie, kelly, donnell]) {
    assert.equal(shouldTreatAsNotInterested(conversation), true);
    assert.equal(shouldTreatAsAgentHungUp(conversation), false);
  }
});

test("failed calls retain a contextual No that's okay decline without creating a retry", async () => {
  const { getAuthoritativeTerminalCallResult, shouldTreatAsNotInterested, processPostCallOutcomeFromConversationId } = await import("../src/lib/elevenLabsPostCall");
  const conversationId = "conv_measurement_failed_help_decline";
  const transcript = [
    { role: "user", message: "Happy New Properties. How can I help?" },
    { role: "agent", message: "Hi, Maya with Crisp Short Sales. We help with short-sale lender paperwork." },
    { role: "user", message: "Okay. Do you need more information or..." },
    { role: "agent", message: "I'm reaching out to see if help with lender paperwork or calls would be useful for this listing." },
    { role: "user", message: "No, that's okay." },
  ];
  const conversation = { conversation_id: conversationId, status: "failed",
    metadata: { termination_reason: "Invalid message received", call_duration_secs: 40 }, transcript,
    conversation_initiation_client_data: { dynamic_variables: { rowNumber: 123, callAttemptNumber: 2,
      agentName: "Synthetic Person", listingAddress: "123 Fictional Street", requestedPhone: "+12025550123", phone: "+12025550123", testMode: true } } };
  assert.equal(shouldTreatAsNotInterested(conversation), true);
  assert.equal(getAuthoritativeTerminalCallResult(conversation, 2, { firstName: "Synthetic" }), "answered_not_interested");
  measurementConversations.set(conversationId, conversation);
  const writes: Array<Record<string, unknown>> = [];
  await processPostCallOutcomeFromConversationId(conversationId, { postSheetUpdate: async p => { writes.push(p); }, requestQueueRefill });
  assert.equal(writes.length, 1); assert.equal(writes[0].callResult, "answered_not_interested");
  assert.equal(writes[0].leadStatusCode, "R");
  for (const answer of ["No, that's okay, but can you email me?", "No, can you call tomorrow?"]) {
    const changed = { ...conversation, transcript: [...transcript.slice(0, -1), { role: "user", message: answer }] };
    assert.equal(shouldTreatAsNotInterested(changed), false);
  }
  const listingAnswer = { ...conversation, transcript: [{ role: "agent", message: "Is that your listing?" }, { role: "user", message: "No, that's okay." }] };
  assert.equal(shouldTreatAsNotInterested(listingAnswer), false);
  measurementConversations.delete(conversationId);
});

test("an assistant's message offer cannot turn an interactive office gatekeeper into voicemail", async () => {
  const { getAuthoritativeTerminalCallResult, shouldTreatAsVoicemail, hasLiveHumanGatekeeperEvidence } = await import("../src/lib/elevenLabsPostCall");
  const conversation = { status: "done", metadata: { call_duration_secs: 60, termination_reason: "Client disconnected: 1000" },
    analysis: { transcript_summary: "The office responder said Jaye is unavailable and the assistant offered to leave a message." },
    transcript: [
      { role: "user", message: "Next Point Realty. H- how can I help you?" },
      { role: "agent", message: "Hi, Maya with Crisp Short Sales, calling about Jaye's listing." },
      { role: "user", message: "You said you're calling about which property?" },
      { role: "agent", message: "The short-sale listing at 123 Main Street." },
      { role: "user", message: "Okay, what would you like to know about it?" },
      { role: "agent", message: "Is Jaye available, or are you the best person to discuss the listing?" },
      { role: "user", message: "She is not available at this moment." },
      { role: "agent", message: "If you'd like, I can leave a message for Jaye or provide Yoni's direct number." },
    ] };
  assert.equal(shouldTreatAsVoicemail(conversation), false);
  assert.equal(hasLiveHumanGatekeeperEvidence(conversation, "Jaye"), true);
  assert.equal(getAuthoritativeTerminalCallResult(conversation, 1, { firstName: "Jaye" }), "gatekeeper_admin_early_exit");
  const recording = { ...conversation, transcript: [{ role: "user", message: "You've reached Jaye. Please leave a message after the tone." }] };
  assert.equal(shouldTreatAsVoicemail(recording), true);
  const menu = { ...conversation, transcript: [{ role: "user", message: "Thank you for calling Synthetic Realty. Press one to leave a message." }] };
  assert.equal(getAuthoritativeTerminalCallResult(menu, 1, { firstName: "Jaye" }), "agent_not_available");
});

test("an unresolved extension menu is unavailable, not voicemail merely because it says leave a message", async () => {
  const { getAuthoritativeTerminalCallResult } = await import("../src/lib/elevenLabsPostCall");
  const { buildVoicePerformanceLog } = await import("../src/lib/elevenLabsPerformanceLog");
  const conversation = { status: "done", metadata: { call_duration_secs: 600 }, transcript: [
    { role: "user", message: "Thank you for calling Synthetic Realty. If you know your party's extension, enter it now. Leave a message and an agent will return your call. For Synthetic Person, dial one. For another agent, dial two." },
    { role: "agent", message: "..." },
    { role: "user", message: "Thank you for calling Synthetic Realty. If you know your party's extension, please enter it now. Normal business hours are Monday through" },
  ] };
  assert.equal(getAuthoritativeTerminalCallResult(conversation, 1), "agent_not_available");
  const metrics = JSON.parse(buildVoicePerformanceLog({ conversationId: "conv_synthetic_menu", conversation,
    metadata: { rowNumber: 123, callAttemptNumber: 1, fullName: "Synthetic Person", listingAddress: "123 Fictional Street",
      requestedPhone: "+12025550123", dialedPhone: "+12025550123", testMode: true },
    outcome: "Agent was not available", summary: "Automated office menu", transcript: "Synthetic recorded menu",
    terminalCallResult: "agent_not_available",
  }).split("--- CODEX_VOICE_CALL_METRICS_V1 ---\n")[1]);
  assert.equal(metrics.contactEvidence.reviewBucket, "ivr");
  assert.equal(metrics.contactEvidence.humanAnswered, false);
  assert.deepEqual(metrics.contactEvidence.humanTurnIndexes, []);
  assert.equal(metrics.flags.voicemailDetected, false);
  const answered = { ...conversation, transcript: [...conversation.transcript, { role: "user", message: "This is Synthetic Person. Yes, that is my listing." }] };
  assert.notEqual(getAuthoritativeTerminalCallResult(answered, 1), "agent_not_available");
});

test("a repeated office menu with a truncated closing is unavailable, not a live hangup", async () => {
  const { getAuthoritativeTerminalCallResult } = await import("../src/lib/elevenLabsPostCall");
  const { buildVoicePerformanceLog } = await import("../src/lib/elevenLabsPerformanceLog");
  const menu = "Thank you for calling Synthetic Realty. For buying or selling, press one. For property management, press two.";
  const conversation = { status: "done", metadata: { call_duration_secs: 80, termination_reason: "Client disconnected: 1000" },
    transcript: [{ role: "user", message: menu }, { role: "agent", tool_calls: [{ tool_name: "skip_turn" }] },
      { role: "user", message: menu }, { role: "user", message: "Thank you for calling Synthetic Realty." },
      { role: "user", message: "For buying or selling, press one. For property management, press two." },
      { role: "user", message: "Thank you for calling. Good" }] };
  assert.equal(getAuthoritativeTerminalCallResult(conversation, 1), "agent_not_available");
  const metrics = JSON.parse(buildVoicePerformanceLog({ conversationId: "conv_synthetic_ivr_fragment", conversation,
    metadata: { rowNumber: 123, callAttemptNumber: 1, fullName: "Synthetic Owner", listingAddress: "123 Main St",
      requestedPhone: "+12025550123", dialedPhone: "+12025550123", testMode: true }, outcome: "Agent was not available",
    summary: "Repeated office menu", transcript: "Synthetic menu", terminalCallResult: "agent_not_available",
  }).split("--- CODEX_VOICE_CALL_METRICS_V1 ---\n")[1]);
  assert.equal(metrics.contactEvidence.reviewBucket, "ivr");
  assert.equal(metrics.contactEvidence.humanAnswered, false);
  assert.deepEqual(metrics.contactEvidence.humanTurnIndexes, []);
  const live = { ...conversation, transcript: [...conversation.transcript, { role: "user", message: "Thank you for calling. This is Ellen. How may I help?" }] };
  assert.notEqual(getAuthoritativeTerminalCallResult(live, 1), "agent_not_available");
});

test("nonterminal accepted conversations remain pending without a sheet outcome or another call", async () => {
  const { processPostCallOutcomeFromConversationId } = await import("../src/lib/elevenLabsPostCall");
  const conversationId = "conv_measurement_held_initiated";
  measurementConversations.set(conversationId, { conversation_id: conversationId, status: "initiated", transcript: [],
    metadata: { call_duration_secs: 0 }, conversation_initiation_client_data: { dynamic_variables: {
      rowNumber: 123, callAttemptNumber: 1, agentName: "Synthetic", listingAddress: "123 Fictional Street",
      requestedPhone: "+12025550123", phone: "+12025550123", testMode: true,
    } } });
  assert.equal(await processPostCallOutcomeFromConversationId(conversationId, {
    postSheetUpdate: async () => { assert.fail("pending receipt cannot authorize a write or retry"); },
    requestQueueRefill: async () => { assert.fail("pending call cannot request another start"); },
  }), false);
  measurementConversations.delete(conversationId);
});

test("concurrent webhook and recovery processing persist a terminal conversation only once", async () => {
  const { processPostCallOutcomeFromConversationId } = await import("../src/lib/elevenLabsPostCall");
  const conversationId = "conv_measurement_single_flight_decline";
  measurementConversations.set(conversationId, { conversation_id: conversationId, status: "done", transcript: [
    { role: "agent", message: "Would help with lender paperwork or calls be useful?" }, { role: "user", message: "No, thanks." },
  ], conversation_initiation_client_data: { dynamic_variables: { rowNumber: 123, callAttemptNumber: 1,
    agentName: "Synthetic", listingAddress: "123 Fictional Street", requestedPhone: "+12025550123", phone: "+12025550123", testMode: true } } });
  let writes = 0;
  const options = { postSheetUpdate: async () => { writes++; await new Promise<void>(resolve => setImmediate(resolve)); }, requestQueueRefill };
  assert.deepEqual(await Promise.all([processPostCallOutcomeFromConversationId(conversationId, options),
    processPostCallOutcomeFromConversationId(conversationId, options)]), [true, true]);
  assert.equal(writes, 1);
  measurementConversations.delete(conversationId);
});

test("provider agent-role help question plus a bare no is answered not interested", async () => {
  const { getAuthoritativeTerminalCallResult, shouldTreatAsNotInterested } = await import(
    "../src/lib/elevenLabsPostCall"
  );
  const marlene = {
    status: "done",
    metadata: { termination_reason: "Client disconnected: 1000" },
    transcript: [
      { role: "user", message: "Yes, this is Marlene." },
      { role: "agent", message: "Would help with lender paperwork or calls be useful for this listing?" },
      { role: "user", message: "No." },
      { role: "agent", message: "Understood. Thanks for your time." },
    ],
  };

  assert.equal(shouldTreatAsNotInterested(marlene), true);
  assert.equal(getAuthoritativeTerminalCallResult(marlene, 1, { firstName: "Marlene" }), "answered_not_interested");
});

test("live office redirection to call the named agent directly is unavailable", async () => {
  const { hasLiveHumanGatekeeperEvidence, shouldTreatAsAgentHungUp, shouldTreatAsAgentUnavailable } = await import(
    "../src/lib/elevenLabsPostCall"
  );
  const conversation = {
    status: "done",
    metadata: { termination_reason: "Client disconnected: 1000" },
    transcript: [
      { role: "user", message: "Good afternoon. Leslie Wells Realty. It's Lisa. May I help you?" },
      { role: "assistant", message: "I'm calling about Leslie's short-sale listing. Is Leslie available?" },
      { role: "user", message: "No, you'll have to call her directly." },
      { role: "assistant", message: "Understood, thanks for letting me know. Goodbye." },
    ],
  };
  assert.equal(hasLiveHumanGatekeeperEvidence(conversation, "Leslie"), true);
  assert.equal(shouldTreatAsAgentUnavailable(conversation, "Leslie"), true);
  assert.equal(shouldTreatAsAgentHungUp(conversation), false);
});

test("named brokerage office responder is a gatekeeper when the responder is not the target", async () => {
  const { getAuthoritativeTerminalCallResult, hasLiveHumanGatekeeperEvidence } = await import(
    "../src/lib/elevenLabsPostCall"
  );
  const tiffanyOffice = {
    status: "done",
    metadata: { termination_reason: "Client disconnected: 1000" },
    transcript: [
      { role: "user", message: "Thank you for calling Coldwell Banker Apex. This is Julie. How may I help you?" },
      { role: "agent", message: "I'm calling for Tiffany about a short-sale listing." },
      { role: "user", message: "She's not available right now." },
    ],
  };
  const targetControl = {
    ...tiffanyOffice,
    transcript: [
      { role: "user", message: "Thank you for calling Roscoe Realty. This is Tiffany. How may I help you?" },
      { role: "agent", message: "I'm calling about your short-sale listing." },
    ],
  };

  assert.equal(hasLiveHumanGatekeeperEvidence(tiffanyOffice, "Tiffany"), true);
  assert.equal(getAuthoritativeTerminalCallResult(tiffanyOffice, 1, { firstName: "Tiffany" }), "gatekeeper_admin_early_exit");
  assert.equal(hasLiveHumanGatekeeperEvidence(targetControl, "Tiffany"), false);
});

test("Google Call Assist follow-up prompts remain screening, with real human reply preserved", async () => {
  const { shouldTreatAsAgentHungUp, shouldTreatAsAgentUnavailable } = await import("../src/lib/elevenLabsPostCall");
  const transcript = [
    { role: "user", message: "Hi, I'm Call Assist by Google, recording this call." },
    { role: "assistant", message: "I'm calling about the listing." },
    { role: "user", message: "One sec. Checking with the person you called." },
    { role: "user", message: "Thanks. Can you tell me more about the details?" },
  ];
  const conversation = {
    status: "done",
    metadata: { termination_reason: "client disconnected" },
    analysis: { transcript_summary: "Google Call Assist screened the call." },
    transcript,
  };
  assert.equal(shouldTreatAsAgentUnavailable(conversation), true);
  assert.equal(shouldTreatAsAgentHungUp(conversation), false);
  const withHuman = { ...conversation, transcript: [...transcript, { role: "user", message: "This is Queeneth. What is this about?" }] };
  assert.equal(shouldTreatAsAgentUnavailable(withHuman), false);
});

const terminalAutomatedScreenerScenarios = [
  {
    name: "jeremiah_recorded_screener",
    firstName: "Jeremiah",
    transcript: [
      { role: "user", message: "Please record your name and reason for calling." },
      { role: "assistant", message: "Maya with Crisp Short Sales, calling about Jeremiah's short-sale listing." },
      { role: "user", message: "Thank you. Please stay on the line." },
    ],
  },
  {
    name: "ernestine_recorded_screener",
    firstName: "Ernestine",
    transcript: [
      { role: "user", message: "Please record your name and the reason for your call." },
      { role: "assistant", message: "Maya with Crisp Short Sales, calling about Ernestine's short-sale listing." },
      { role: "user", message: "Please stay on the line while I try to reach them." },
    ],
  },
  {
    name: "scharisse_failed_screener_connection",
    firstName: "Scharisse",
    transcript: [
      { role: "user", message: "Please hold while I try to connect you." },
      { role: "assistant", message: "Sure, I'll wait." },
      { role: "user", message: "The call could not be connected. Goodbye." },
    ],
  },
  {
    name: "screener_echo_and_bare_hello",
    firstName: "Pedro",
    transcript: [
      { role: "user", message: "Hi. If you record your name and reason for calling, I'll see if this person is available." },
      { role: "agent", message: "Maya with Crisp Short Sales, about the short-sale listing." },
      { role: "user", message: "Thanks, Maya. Hello?" },
      { role: "agent", message: "Hi, this is Maya with Crisp Short Sales. We help with short-sale lender paperwork." },
    ],
  },
] as const;

for (const scenario of terminalAutomatedScreenerScenarios) {
  test(`terminal automated screener outranks gatekeeper and hangup for ${scenario.name}`, async () => {
    const {
      getAuthoritativeTerminalCallResult,
      hasLiveHumanGatekeeperEvidence,
      shouldTreatAsRecordingArtifact,
    } = await import("../src/lib/elevenLabsPostCall");
    const conversation = {
      status: "done",
      metadata: { termination_reason: "Client disconnected: 1000" },
      analysis: { transcript_summary: "An automated call screener answered; the target agent was never reached." },
      transcript: scenario.transcript,
    };

    assert.equal(shouldTreatAsRecordingArtifact(conversation), true);
    assert.equal(hasLiveHumanGatekeeperEvidence(conversation, scenario.firstName), false);
    assert.equal(
      getAuthoritativeTerminalCallResult(conversation, 1, { firstName: scenario.firstName }),
      "agent_not_available",
    );
  });
}

for (const scenario of terminalAutomatedScreenerScenarios) {
  test(`terminal screener Sheet write matches final contact evidence for ${scenario.name}`, async () => {
    const { processPostCallOutcomeFromConversationId } = await import("../src/lib/elevenLabsPostCall");
    const { VOICE_PERFORMANCE_LOG_MARKER } = await import("../src/lib/elevenLabsPerformanceLog");
    const conversationId = `conv_measurement_${scenario.name}`;
    const updates: Array<Record<string, unknown>> = [];
    measurementConversations.set(conversationId, {
      conversation_id: conversationId,
      status: "done",
      metadata: { termination_reason: "Client disconnected: 1000", call_duration_secs: 19 },
      analysis: { transcript_summary: "An automated call screener answered; the target agent was never reached." },
      conversation_initiation_client_data: {
        dynamic_variables: {
          rowNumber: 123,
          callAttemptNumber: 1,
          agentName: `${scenario.firstName} Example`,
          listingAddress: "123 Fictional Street",
          requestedPhone: "+12025550123",
          phone: "+12025550123",
          assistantName: "Maya",
          testMode: true,
        },
      },
      transcript: scenario.transcript,
    });
    try {
      assert.equal(await processPostCallOutcomeFromConversationId(conversationId, {
        requestQueueRefill,
        postSheetUpdate: async payload => { updates.push(payload as Record<string, unknown>); },
      }), true);
      assert.equal(updates.length, 1);
      assert.equal(updates[0].callResult, "agent_not_available");
      const performance = JSON.parse(
        String(updates[0].voiceNotes).replace(`--- ${VOICE_PERFORMANCE_LOG_MARKER} ---\n`, ""),
      );
      assert.equal(performance.contactEvidence.reviewBucket, "recorded_screener");
      assert.equal(performance.contactEvidence.humanAnswered, false);
      assert.equal(performance.contactEvidence.gatekeeper, false);
      assert.deepEqual(performance.contactEvidence.humanTurnIndexes, []);
    } finally {
      measurementConversations.delete(conversationId);
    }
  });
}

test("a live office responder remains a human gatekeeper", async () => {
  const { getAuthoritativeTerminalCallResult } = await import("../src/lib/elevenLabsPostCall");
  const conversation = {
    status: "done",
    metadata: { termination_reason: "Client disconnected: 1000" },
    transcript: [
      { role: "user", message: "Good afternoon, Leslie Wells Realty. This is Lisa. May I help you?" },
      { role: "assistant", message: "I'm calling about Leslie's short-sale listing. Is Leslie available?" },
      { role: "user", message: "No, you'll have to call her directly." },
    ],
  };

  assert.equal(
    getAuthoritativeTerminalCallResult(conversation, 1, { firstName: "Leslie" }),
    "gatekeeper_admin_early_exit",
  );
});

test("post-call fallback identifies wrong-person and unrelated-business voicemail", async () => {
  const { buildVoiceResponseStatus, shouldTreatAsIdentityMismatchVoicemail } = await import(
    "../src/lib/elevenLabsPostCall"
  );
  const wrongPerson = {
    status: "done",
    transcript: [{ role: "user", message: "Hi, you've reached Tina. Please leave a message." }],
  };
  const unrelatedBusiness = {
    status: "done",
    transcript: [
      { role: "user", message: "Thank you for calling Dale's Superstore customer service hotline." },
    ],
  };
  const matchingMailbox = {
    status: "done",
    transcript: [{ role: "user", message: "Hi, you've reached DeAnn. Please leave a message." }],
  };
  const matchingBusinessMailbox = {
    status: "done",
    transcript: [
      { role: "user", message: "Ms. Foster at Foster and Williams Real Estate is currently unavailable. Please leave a message." },
    ],
  };
  const similarSoundingMailbox = {
    status: "done",
    transcript: [{ role: "user", message: "Hi, you've reached Janine Peeler. Please leave a message." }],
  };

  assert.equal(shouldTreatAsIdentityMismatchVoicemail(wrongPerson, "DeAnn"), true);
  assert.equal(shouldTreatAsIdentityMismatchVoicemail(unrelatedBusiness, "Vanessa"), true);
  assert.equal(shouldTreatAsIdentityMismatchVoicemail(matchingMailbox, "DeAnn"), false);
  assert.equal(shouldTreatAsIdentityMismatchVoicemail(matchingBusinessMailbox, "Seatrice", "Foster"), false);
  assert.equal(shouldTreatAsIdentityMismatchVoicemail(similarSoundingMailbox, "Deneen", "Peeler"), false);
  assert.equal(
    buildVoiceResponseStatus("identity_mismatch_voicemail"),
    "Identity mismatch voicemail - target not reached",
  );
});

test("newspaper switchboard followed by a classifieds mailbox is not listing-agent voicemail", async () => {
  const { getAuthoritativeTerminalCallResult } = await import("../src/lib/elevenLabsPostCall");
  const transcript = [
    { role: "user", message: "Hello. Thank you for contacting the River Bulletin. Please listen carefully to the menu options and extension followed by the pound sign. Publisher, 119. Classified, legal ads, invoices or accounts receivable, 117." },
    { role: "user", message: "Please stay on the line while your call is transferred to the operator." },
    { role: "user", message: "Hi, you've reached Brenda, office coordinator at extension 117. If you have questions about classifieds or regarding invoices, please leave your name and number and brief message, and I will get back to you as soon as I can. Thank you. Have a great day." },
  ];
  assert.equal(getAuthoritativeTerminalCallResult({ status: "done", transcript }, 1, { firstName: "Alex" }),
    "identity_mismatch_voicemail");
  const live = [
    ...transcript,
    { role: "user", message: "Hello, Alex speaking. What is this about?" },
    { role: "agent", message: "Is 123 Main Street your listing?" },
    { role: "user", message: "Yes." },
    { role: "agent", message: "Would help with lender paperwork be useful for this listing?" },
    { role: "user", message: "Yes." },
  ];
  assert.notEqual(getAuthoritativeTerminalCallResult({ status: "done", transcript: live }, 1, { firstName: "Alex" }),
    "identity_mismatch_voicemail");
});

test("a later confirmed information request supersedes an interrupted transfer, but never converts it", async () => {
  const { hasConfirmedInformationRequestAfterAbandonedTransfer, getVoiceContactRequestResult, hasSuccessfulTransfer } =
    await import("../src/lib/elevenLabsPostCall");
  const email = "agent@example.com";
  const conversation = {
    status: "done", metadata: { call_duration_secs: 120 },
    transcript: [
      { role: "agent", message: "Would you like me to see if Yoni, our short-sale specialist, can join this call now?" },
      { role: "user", message: "Sure, yes." },
      { role: "agent", message: "Please hold while I connect you to Yoni." },
      { role: "agent", tool_calls: [{ tool_name: "live_transfer_requested" }] },
      { role: "agent", tool_results: [{ tool_name: "live_transfer_requested", is_error: true,
        result_value: "Tool execution was abandoned due to user input" }] },
      { role: "user", message: "What does the service cost?" },
      { role: "agent", message: "The fee is paid by the buyer at closing." },
      { role: "user", message: "Can you send me an email with your packet agreement?" },
      { role: "agent", message: "Of course. Is agent at example dot com the best email for the information?" },
      { role: "user", message: "Yes." },
      { role: "agent", tool_calls: [{ tool_name: "information_requested", request_id: "req1", parameters: { email } }] },
      { role: "agent", tool_results: [{ tool_name: "information_requested", request_id: "req1", is_error: false, is_blocked: false,
        result_value: JSON.stringify({ ok: true, requestCaptured: true, email, emailSent: false }) }] },
    ],
  };
  assert.equal(hasConfirmedInformationRequestAfterAbandonedTransfer(conversation), true);
  assert.equal(getVoiceContactRequestResult(conversation), undefined);
  assert.equal(hasSuccessfulTransfer(conversation), false);
  for (const modify of [
    (a: typeof conversation) => { a.transcript[9].message = "No."; },
    (a: typeof conversation) => { a.transcript[8].message = "Is a different person's email the best email?"; },
    (a: typeof conversation) => { a.transcript[11].tool_results![0].request_id = "other"; },
    (a: typeof conversation) => { a.transcript.push({ role: "user", message: "Please do not send anything." }); },
  ]) {
    const changed = structuredClone(conversation); modify(changed);
    assert.equal(hasConfirmedInformationRequestAfterAbandonedTransfer(changed), false);
    assert.ok(getVoiceContactRequestResult(changed));
  }
  const optedOut = structuredClone(conversation);
  optedOut.transcript.push({ role: "user", message: "Please take me off your call list." });
  assert.equal(getVoiceContactRequestResult(optedOut), "do_not_call");
});

test("reviewed target-name variants do not become identity-mismatch voicemail", async () => {
  const { shouldTreatAsIdentityMismatchVoicemail } = await import("../src/lib/elevenLabsPostCall");
  const monty = {
    status: "done",
    transcript: [{ role: "user", message: "Hi, you've reached Monty Ordoneau. Please leave a message." }],
  };
  const emmanuel = {
    status: "done",
    transcript: [{ role: "user", message: "Hi, this is Emmanuel. I'm unavailable, so please leave a message." }],
  };
  const johnBramble = {
    status: "done",
    transcript: [{ role: "user", message: "You've reached John Bramble. Please leave a message." }],
  };
  const johnHartley = {
    status: "done",
    transcript: [{ role: "user", message: "This is John Hartley. Please leave a message." }],
  };

  assert.equal(shouldTreatAsIdentityMismatchVoicemail(monty, "Montserrat", "Ordono"), false);
  assert.equal(shouldTreatAsIdentityMismatchVoicemail(emmanuel, "Emanuel", "Ochoa"), false);
  assert.equal(shouldTreatAsIdentityMismatchVoicemail(emmanuel, "Emanuel Ochoa", "Ochoa"), false);
  assert.equal(shouldTreatAsIdentityMismatchVoicemail(johnBramble, "Jonathan", "Granlund"), true);
  // Matching surname keeps Shawn/John under the existing ambiguous review
  // behavior; this approved fix must not promote it into the variant allowlist.
  assert.equal(shouldTreatAsIdentityMismatchVoicemail(johnHartley, "Shawn", "Hartley"), false);
});

test("a truncated first-person callback greeting is terminal voicemail, not deferred contact", async () => {
  const { getAuthoritativeTerminalCallResult, shouldTreatAsVoicemail } = await import(
    "../src/lib/elevenLabsPostCall"
  );
  const conversation = {
    status: "failed",
    metadata: { error: { code: 1008, reason: "provider ended" } },
    transcript: [{ role: "user", message: "This is Christina. I'll call you back shortly. Thanks." }],
  };

  assert.equal(shouldTreatAsVoicemail(conversation), true);
  assert.equal(
    getAuthoritativeTerminalCallResult(conversation, 2, { firstName: "Kristina", fullName: "Kristina Melkonyan" }),
    "voicemail_reached_final_attempt",
  );
});

test("a differently named person identifying as agent remains a non-target live responder", async () => {
  const { getAuthoritativeTerminalCallResult, hasLiveHumanGatekeeperEvidence } = await import(
    "../src/lib/elevenLabsPostCall"
  );
  const conversation = {
    status: "done",
    metadata: { termination_reason: "Client disconnected: 1000" },
    transcript: [
      { role: "assistant", message: "Hi, Maya with Crisp Short Sales. Is 123 Main your listing?" },
      { role: "user", message: "I am. Felicity, agent." },
    ],
  };

  assert.equal(hasLiveHumanGatekeeperEvidence(conversation, "Sandra"), true);
  assert.equal(
    getAuthoritativeTerminalCallResult(conversation, 1, { firstName: "Sandra", fullName: "Sandra Velasquez" }),
    "gatekeeper_admin_early_exit",
  );
});

test("recorded screener unavailable message outranks generic voicemail and hangup", async () => {
  const {
    getAuthoritativeTerminalCallResult,
    shouldTreatAsRecordedScreenerTerminal,
    shouldTreatAsVoicemail,
  } = await import("../src/lib/elevenLabsPostCall");
  const conversation = {
    status: "done",
    metadata: {
      termination_reason: "voicemail_detection tool was called.",
      features_usage: { voicemail_detection: { used: true } },
    },
    analysis: { transcript_summary: "A recorded screening service said the person was unavailable and offered to take an additional message." },
    transcript: [
      { role: "user", message: "Please record your name and reason for calling." },
      { role: "assistant", message: "Maya with Crisp Short Sales, calling about Devonte's short-sale listing." },
      { role: "user", message: "Please stay on the line while I try to reach them." },
      { role: "assistant", message: "Sure, I'll wait." },
      { role: "user", message: "The person you are calling is not available. You may leave an additional message." },
    ],
  };

  assert.equal(shouldTreatAsVoicemail(conversation), true);
  assert.equal(shouldTreatAsRecordedScreenerTerminal(conversation), true);
  assert.equal(getAuthoritativeTerminalCallResult(conversation, 1, { firstName: "Devonte" }), "agent_not_available");
});

test("post-call fallback accepts a lead's email-verified middle name on voicemail only", async () => {
  const { shouldTreatAsIdentityMismatchVoicemail } = await import("../src/lib/elevenLabsPostCall");
  const oliverGreeting = {
    status: "done",
    analysis: { transcript_summary: "Oliver's automated voicemail greeting prompted the caller to leave a message." },
    transcript: [
      { role: "user", message: "This is Oliver with AmeriFamily Realty. Please leave your name and phone number, and I will call you back." },
    ],
  };

  assert.equal(
    shouldTreatAsIdentityMismatchVoicemail(
      oliverGreeting,
      "Constantin",
      "Oliver Ene",
      "Constantin Oliver Ene",
      "oliver@ameropanrealty.com",
    ),
    false,
  );
  assert.equal(
    shouldTreatAsIdentityMismatchVoicemail(
      oliverGreeting,
      "Constantin",
      "Oliver Ene",
      "Constantin Oliver Ene",
      "office@ameropanrealty.com",
    ),
    true,
  );
  assert.equal(
    shouldTreatAsIdentityMismatchVoicemail(
      { status: "done", transcript: [{ role: "user", message: "This is Tina. Please leave a message." }] },
      "Constantin",
      "Oliver Ene",
      "Constantin Oliver Ene",
      "oliver@ameropanrealty.com",
    ),
    true,
  );
});

test("post-call fallback gives live office gatekeeper evidence precedence over identity-mismatch voicemail", async () => {
  const {
    buildVoiceResponseStatus,
    hasLiveHumanGatekeeperEvidence,
    shouldTreatAsAgentHungUp,
    shouldTreatAsAgentUnavailable,
    shouldTreatAsIdentityMismatchVoicemail,
    shouldTreatAsGatekeeperAdminEarlyExit,
  } = await import("../src/lib/elevenLabsPostCall");
  const conversation = {
    status: "done",
    metadata: { termination_reason: "Client disconnected: 1000" },
    transcript: [
      { role: "assistant", message: "This is Finn with Crisp Short Sales." },
      { role: "user", message: "Uh, Byrne Real Estate Group, this is Erica." },
      {
        role: "assistant",
        message: "I'm calling about Clay's short sale listing. Yoni's direct callback number is 404-300-9526.",
      },
      { role: "user", message: "No. Can I have that phone number again?" },
      { role: "assistant", message: "Sure, it's 404-300-9526." },
      { role: "user", message: "..." },
    ],
  };

  assert.equal(hasLiveHumanGatekeeperEvidence(conversation), true);
  assert.equal(shouldTreatAsGatekeeperAdminEarlyExit(conversation), true);
  assert.equal(shouldTreatAsIdentityMismatchVoicemail(conversation, "Clay", "Byrne"), false);
  assert.equal(shouldTreatAsAgentUnavailable(conversation), true);
  assert.equal(shouldTreatAsAgentHungUp(conversation), false);
  assert.equal(buildVoiceResponseStatus("agent_not_available"), "Agent was not available");
  assert.equal(buildVoiceResponseStatus("gatekeeper_admin_early_exit"), "Gatekeeper or office admin answered; target agent was not reached");
});

test("post-call fallback treats a different person answering for the target's realty team as unavailable", async () => {
  const { hasLiveHumanGatekeeperEvidence, shouldTreatAsAgentUnavailable } = await import(
    "../src/lib/elevenLabsPostCall"
  );
  const conversation = {
    status: "done",
    metadata: { termination_reason: "end_call tool was called." },
    transcript: [
      { role: "assistant", message: "Hi Christina, this is Maya with Crisp Short Sales." },
      { role: "user", message: "Good afternoon. This is Lalaina with The Welch Team." },
      { role: "assistant", message: "We help agents with short sale lender paperwork and follow-up." },
      { role: "user", message: "No, thank you." },
    ],
  };

  assert.equal(hasLiveHumanGatekeeperEvidence(conversation, "Christina"), true);
  assert.equal(shouldTreatAsAgentUnavailable(conversation, "Christina"), true);
});

test("post-call fallback does not treat the named target's own team introduction as a gatekeeper", async () => {
  const { hasLiveHumanGatekeeperEvidence } = await import("../src/lib/elevenLabsPostCall");
  const conversation = {
    status: "done",
    transcript: [
      { role: "assistant", message: "Hi Christina, this is Maya with Crisp Short Sales." },
      { role: "user", message: "Good afternoon. This is Christina with The Welch Team." },
    ],
  };

  assert.equal(hasLiveHumanGatekeeperEvidence(conversation, "Christina"), false);
});

test("post-call fallback accepts a different team responder who explicitly confirms listing authority", async () => {
  const { hasLiveHumanGatekeeperEvidence } = await import("../src/lib/elevenLabsPostCall");
  const conversation = {
    status: "done",
    transcript: [
      { role: "assistant", message: "Hi Christina, this is Maya with Crisp Short Sales." },
      { role: "user", message: "The Welch Team, this is Lalaina. I handle this short sale listing." },
    ],
  };

  assert.equal(hasLiveHumanGatekeeperEvidence(conversation, "Christina"), false);
});

test("post-call fallback treats information-request tooling as a handoff, not a callback or hangup", async () => {
  const { buildVoiceResponseStatus, shouldTreatAsAgentHungUp, shouldTreatAsCallback } = await import(
    "../src/lib/elevenLabsPostCall"
  );
  const conversation = {
    status: "done",
    metadata: { termination_reason: "end_call tool was called." },
    transcript: [
      { role: "assistant", message: "Would you rather have Yoni give you a quick call, or should I send over info?" },
      { role: "user", message: "Send me the information by email." },
      { role: "assistant", tool_calls: [{ tool_name: "information_requested" }] },
    ],
  };

  assert.equal(shouldTreatAsCallback(conversation), false);
  assert.equal(shouldTreatAsAgentHungUp(conversation), false);
  assert.equal(buildVoiceResponseStatus("information_requested"), "Information requested - handoff ready");
});

test("post-call fallback classifies a completed automated screener as agent unavailable", async () => {
  const { shouldTreatAsAgentUnavailable } = await import("../src/lib/elevenLabsPostCall");
  const conversation = {
    status: "done",
    metadata: { termination_reason: "end_call tool was called." },
    analysis: { transcript_summary: "An automated call screening service held Maya, then said the person was unavailable." },
    transcript: [
      { role: "user", message: "Please say your name and reason for calling, then stay on the line." },
      { role: "assistant", message: "Maya with Crisp Short Sales, calling about a short sale listing." },
      { role: "user", message: "Please stay on the line while I try to reach them." },
      { role: "assistant", message: "Sure, I'll wait." },
      { role: "user", message: "The person you are calling is not available. You may leave an additional message." },
    ],
  };

  assert.equal(shouldTreatAsAgentUnavailable(conversation), true);
});

test("a later live human overrides an earlier recorded screener", async () => {
  const {
    getAuthoritativeTerminalCallResult,
    hasLiveHumanAfterAutomatedScreening,
    shouldTreatAsAgentUnavailable,
  } = await import("../src/lib/elevenLabsPostCall");
  const amelia = {
    status: "done",
    metadata: { termination_reason: "Client disconnected: 1000" },
    analysis: { transcript_summary: "The call began with an automated screening service." },
    transcript: [
      { role: "user", message: "Please state your name and reason for calling, then stay on the line." },
      { role: "agent", message: "Maya with Crisp Short Sales, about the short-sale listing at 410 Lake Drive." },
      { role: "user", message: "Please stay on the line while I try to reach them." },
      { role: "agent", message: "Sure, I'll wait." },
      { role: "user", message: "Good afternoon. This is Amelia." },
      { role: "agent", message: "I'm calling about the short-sale listing at 410 Lake Drive." },
      { role: "user", message: "That isn't the correct property. My listing is on Lakeview Drive." },
    ],
  };
  const sheikh = {
    ...amelia,
    transcript: [
      { role: "user", message: "Please record your name and reason for calling." },
      { role: "agent", message: "Maya with Crisp Short Sales, about a short-sale listing." },
      { role: "user", message: "Hello, this is Sheikh. What property are you calling about?" },
      { role: "agent", message: "The one at 22 Main Street." },
      { role: "user", message: "I don't recognize that address. Who are you trying to reach?" },
    ],
  };

  for (const conversation of [amelia, sheikh]) {
    assert.equal(hasLiveHumanAfterAutomatedScreening(conversation), true);
    assert.equal(shouldTreatAsAgentUnavailable(conversation), false);
    assert.equal(getAuthoritativeTerminalCallResult(conversation, 1), undefined);
  }
});

test("an ambiguous connected human after Google screening is not labeled as the target agent hanging up", async () => {
  const {
    buildVoiceResponseStatus,
    getAuthoritativeTerminalCallResult,
    hasLiveHumanAfterAutomatedScreening,
    shouldTreatAsApparentHumanAfterAutomatedScreening,
  } = await import("../src/lib/elevenLabsPostCall");
  const conversation = {
    status: "done",
    has_user_audio: true,
    metadata: { termination_reason: "Client disconnected: 1000" },
    transcript: [
      { role: "user", message: "Hi. An AI assistant recording this call for the person you're trying to reach. Please say who you are and why you're calling." },
      { role: "agent", message: "Maya with Crisp Short Sales, about the short-sale listing at Seventeen Thirty Two Xenia." },
      { role: "user", message: "Thank you. Please hold while I connect you. Hello?" },
      { role: "agent", message: "Hi, Maya with Crisp Short Sales. Is Seventeen Thirty Two Xenia your listing?" },
      { role: "user", message: "Maybe." },
      { role: "agent", message: "No problem. Do you handle the listing at Seventeen Thirty Two Xenia?" },
    ],
  };
  assert.equal(hasLiveHumanAfterAutomatedScreening(conversation), true);
  assert.equal(shouldTreatAsApparentHumanAfterAutomatedScreening(conversation, "Chris"), true);
  assert.equal(
    getAuthoritativeTerminalCallResult(conversation, 1, { firstName: "Chris" }),
    "apparent_human_early_exit",
  );
  assert.equal(
    buildVoiceResponseStatus("apparent_human_early_exit"),
    "Live person reached after screening; target identity not confirmed",
  );
});

test("post-call fallback retains an earlier hold instruction when the final screener turn is truncated", async () => {
  const { shouldTreatAsAgentHungUp, shouldTreatAsAgentUnavailable } = await import(
    "../src/lib/elevenLabsPostCall"
  );
  const conversation = {
    status: "done",
    metadata: { termination_reason: "Client disconnected: 1000" },
    transcript: [
      { role: "assistant", message: "Hello, may I speak with Jacquelyn?" },
      { role: "user", message: "Let me see if the person is available." },
      { role: "assistant", message: "I'm calling about a short sale listing." },
      { role: "user", message: "Thanks. Please stay on the line." },
      { role: "assistant", message: "Sure, I'll wait." },
      { role: "user", message: "..." },
      { role: "user", message: "I'm sorry, this per-" },
    ],
  };

  assert.equal(shouldTreatAsAgentUnavailable(conversation), true);
  assert.equal(shouldTreatAsAgentHungUp(conversation), false);
});

test("post-call fallback preserves full voicemail after automated screening", async () => {
  const { shouldTreatAsAgentHungUp, shouldTreatAsAgentUnavailable } = await import(
    "../src/lib/elevenLabsPostCall"
  );
  const conversation = {
    status: "done",
    metadata: { termination_reason: "voicemail_detection tool was called." },
    analysis: {
      transcript_summary:
        "An automated call screening service asked Finn to record his name and reason, then routed the call to voicemail.",
    },
    transcript: [
      { role: "user", message: "Please record your name and reason for calling." },
      {
        role: "assistant",
        message: "This is Finn calling from Crisp Short Sales about your listing at 626 Trevor Street.",
      },
      { role: "user", message: "Please stay on the line while I try to reach them." },
      { role: "assistant", message: "Sure, I'll wait." },
      { role: "user", message: "The person you are calling is not available. Please leave a message after the tone." },
      {
        role: "assistant",
        message:
          "Hi, this is Finn with Crisp Short Sales calling about the short sale listing at 626 Trevor Street. We help agents with the short sale bank paperwork, lender calls, and approval process. Give him a call back at 404-300-9526.",
      },
    ],
  };

  assert.equal(shouldTreatAsAgentUnavailable(conversation), false);
  assert.equal(shouldTreatAsAgentHungUp(conversation), false);
});

test("post-call fallback distinguishes a confirmed self-handling target from automated screening", async () => {
  const {
    buildVoiceResponseStatus,
    shouldTreatAsAgentHungUp,
    shouldTreatAsAgentUnavailable,
    shouldTreatAsTargetReachedSelfHandlingDisconnect,
  } = await import("../src/lib/elevenLabsPostCall");
  const confirmedTarget = {
    status: "done",
    metadata: { termination_reason: "Client disconnected: 1000" },
    transcript: [
      { role: "assistant", message: "Hey, is this Valerie?" },
      { role: "user", message: "This is Valerie." },
      { role: "assistant", message: "Are you handling the bank side of the short sale yourself?" },
      { role: "user", message: "Yes, I am." },
      { role: "assistant", message: "We can take the lender paperwork and follow-up off your plate." },
    ],
  };
  const automatedScreen = {
    status: "done",
    metadata: { termination_reason: "Client disconnected: 1000" },
    analysis: { transcript_summary: "A Homes.com automated call-screening system answered; the agent was never reached." },
    transcript: [
      { role: "user", message: "Press one to connect. We are not able to connect your call. State your reason for calling." },
      { role: "assistant", message: "Crisp Short Sales, calling about a short sale listing." },
    ],
  };
  const naturalTarget = {
    status: "done",
    metadata: { termination_reason: "Client disconnected: 1000" },
    transcript: [
      { role: "assistant", message: "This is Finn with Crisp Short Sales." },
      { role: "user", message: "It's Lisa." },
      { role: "assistant", message: "Are you handling the bank side of the short sale yourself?" },
      { role: "user", message: "Yes." },
    ],
  };

  assert.equal(shouldTreatAsTargetReachedSelfHandlingDisconnect(confirmedTarget, "Valerie"), true);
  assert.equal(shouldTreatAsTargetReachedSelfHandlingDisconnect(naturalTarget, "Lisa"), true);
  assert.equal(
    shouldTreatAsTargetReachedSelfHandlingDisconnect(
      {
        ...naturalTarget,
        transcript: naturalTarget.transcript.map((item, index) =>
          index === 1 ? { ...item, message: "Lisa here." } : item,
        ),
      },
      "Lisa",
    ),
    true,
  );
  assert.equal(
    shouldTreatAsTargetReachedSelfHandlingDisconnect(
      {
        ...naturalTarget,
        transcript: naturalTarget.transcript.map((item, index) =>
          index === 1 ? { ...item, message: "It's Maria." } : item,
        ),
      },
      "Lisa",
    ),
    false,
  );
  assert.equal(shouldTreatAsAgentUnavailable(confirmedTarget), false);
  assert.equal(shouldTreatAsAgentHungUp(confirmedTarget), true);
  assert.equal(
    buildVoiceResponseStatus("agent_reached_self_handling_disconnected"),
    "Agent reached; handling bank side; call disconnected",
  );
  assert.equal(shouldTreatAsTargetReachedSelfHandlingDisconnect(automatedScreen, "Kevin"), false);
  assert.equal(shouldTreatAsAgentUnavailable(automatedScreen), true);
  assert.equal(shouldTreatAsAgentHungUp(automatedScreen), false);
});

test("post-call fallback treats a completed screening prompt without live target contact as unavailable", async () => {
  const { shouldTreatAsAgentHungUp, shouldTreatAsAgentUnavailable } = await import(
    "../src/lib/elevenLabsPostCall"
  );
  const conversation = {
    status: "done",
    metadata: { termination_reason: "Client disconnected: 1000" },
    analysis: { transcript_summary: "An automated call-screening service asked Maya to record her name and reason." },
    transcript: [
      { role: "user", message: "Please record your name and reason for calling." },
      { role: "assistant", message: "Maya with Crisp Short Sales, calling about a short sale listing." },
    ],
  };

  assert.equal(shouldTreatAsAgentUnavailable(conversation), true);
  assert.equal(shouldTreatAsAgentHungUp(conversation), false);
});

test("post-call fallback distinguishes a live do-not-call request from generic not interested", async () => {
  const { buildVoiceResponseStatus, shouldTreatAsAgentHungUp, shouldTreatAsDoNotCall } = await import(
    "../src/lib/elevenLabsPostCall"
  );
  const conversation = {
    status: "done",
    metadata: { termination_reason: "end_call tool was called." },
    analysis: { transcript_summary: "The live caller explicitly requested no further calls." },
    transcript: [
      { role: "assistant", message: "Are you handling the bank side yourself?" },
      { role: "user", message: "Take me off your list and do not call again." },
      { role: "assistant", tool_calls: [{ tool_name: "not_interested" }] },
    ],
  };

  assert.equal(shouldTreatAsDoNotCall(conversation), true);
  assert.equal(shouldTreatAsAgentHungUp(conversation), false);
  assert.equal(buildVoiceResponseStatus("do_not_call"), "Do not call");
});

test("post-call fallback distinguishes self-initiated future contact from callback and rejection", async () => {
  const {
    buildVoiceResponseStatus,
    shouldTreatAsCallback,
    shouldTreatAsDeferredContact,
  } = await import("../src/lib/elevenLabsPostCall");
  const eugeneConversation = {
    status: "done",
    analysis: { transcript_summary: "The agent said he would get back to Crisp later." },
    transcript: [
      { role: "assistant", message: "Would you like help with the short sale?" },
      { role: "user", message: "I'm gonna get back to you as soon as I can." },
      { role: "assistant", tool_calls: [{ tool_name: "not_interested" }] },
    ],
  };
  const requestedCallback = {
    status: "done",
    transcript: [{ role: "user", message: "Have Yoni call me later." }],
  };
  const hardNo = {
    status: "done",
    transcript: [{ role: "user", message: "I'm not interested, but I'll call you if that changes." }],
  };
  const melaneeCallerInitiated = {
    status: "done",
    transcript: [
      { role: "assistant", message: "Would help with lender paperwork or calls be useful for this listing?" },
      { role: "user", message: "Can I call you back? I'm in a restaurant and I can hardly hear you." },
      { role: "assistant", tool_calls: [{ tool_name: "callback_requested" }] },
      { role: "user", message: "It'll probably be about an hour." },
    ],
  };
  const sandraDeferred = {
    status: "done",
    transcript: [
      { role: "assistant", message: "Would help with lender paperwork or calls be useful for this listing?" },
      { role: "user", message: "Not right now. I'll let you know as soon as possible." },
      { role: "assistant", tool_calls: [{ tool_name: "not_interested" }] },
    ],
  };

  assert.equal(shouldTreatAsDeferredContact(eugeneConversation), true);
  assert.equal(shouldTreatAsCallback(eugeneConversation), false);
  assert.equal(buildVoiceResponseStatus("deferred_contact"), "Will follow up when ready");
  assert.equal(shouldTreatAsDeferredContact(requestedCallback), false);
  assert.equal(shouldTreatAsCallback(requestedCallback), true);
  assert.equal(shouldTreatAsDeferredContact(hardNo), false);
  assert.equal(shouldTreatAsDeferredContact(melaneeCallerInitiated), true);
  assert.equal(shouldTreatAsCallback(melaneeCallerInitiated), false);
  assert.equal(shouldTreatAsDeferredContact(sandraDeferred), true);
  assert.equal(shouldTreatAsCallback(sandraDeferred), false);
});

test("post-call fallback gives Cinthia and Summer voicemail evidence precedence over automated callback wording", async () => {
  const { shouldTreatAsDeferredContact } = await import("../src/lib/elevenLabsPostCall");

  assert.equal(shouldTreatAsDeferredContact(cinthiaFullMailboxConversation), false);
  assert.equal(shouldTreatAsDeferredContact(summerVoicemailConversation), false);
});

test("post-call fallback treats stale initiated conversations with no audio as no-connect", async () => {
  const { shouldRetryUnconnectedConversation, shouldTreatAsUnconnectedInitiatedConversation } = await import(
    "../src/lib/elevenLabsPostCall"
  );
  const unconnectedConversation = {
    status: "initiated",
    has_audio: false,
    has_user_audio: false,
    has_response_audio: false,
    metadata: {
      accepted_time_unix_secs: null,
      call_duration_secs: 0,
    },
    transcript: [],
  };

  assert.equal(shouldTreatAsUnconnectedInitiatedConversation(unconnectedConversation), true);
  assert.equal(shouldRetryUnconnectedConversation(unconnectedConversation, { callConnectRetryCount: 0 }), false);
  assert.equal(shouldRetryUnconnectedConversation(unconnectedConversation, { callConnectRetryCount: 1 }), false);

  assert.equal(
    shouldTreatAsUnconnectedInitiatedConversation({
      status: "initiated",
      has_audio: true,
      metadata: {
        accepted_time_unix_secs: 1778106342,
        call_duration_secs: 53,
      },
      transcript: [{ role: "user", message: "Hello?" }],
    }),
    false,
  );
});

test("post-call transcript labels assistant turns with the selected assistant name", async () => {
  const { buildVoiceResponseStatus, transcriptForEmail } = await import("../src/lib/elevenLabsPostCall");
  const conversation = {
    transcript: [
      { role: "assistant", message: "Hey, is this Chris?" },
      { role: "user", message: "This is Chris." },
    ],
  };

  assert.equal(transcriptForEmail(conversation, "Finch"), "Finch: Hey, is this Chris?\nAgent: This is Chris.");
  assert.equal(buildVoiceResponseStatus("call_received_agent_hung_up", undefined, "Finch"), "Call received but agent hung up on Finch");
});

test("a live answer from an unrelated business is unavailable, not an agent hangup", async () => {
  const { shouldTreatAsUnrelatedLiveBusiness, shouldTreatAsAgentHungUp } = await import("../src/lib/elevenLabsPostCall");
  const conversation = {
    status: "done",
    metadata: { termination_reason: "client disconnected" },
    transcript: [
      { role: "assistant", message: "Hi, is this Michael?" },
      { role: "user", message: "AWU Thermostats, this is Kenzie." },
    ],
  };
  assert.equal(shouldTreatAsUnrelatedLiveBusiness(conversation, "Michael"), true);
  assert.equal(shouldTreatAsAgentHungUp(conversation), false);
});

for (const scenario of [
  {
    name: "elda_live_answer_no_bot_response",
    expectedCallResult: "human_answered_no_bot_response",
    expectedResponseStatus: "Human answered; bot did not respond",
    terminationReason: "Client disconnected: 1000",
    summary: "A person answered with a greeting, but the assistant produced no response.",
    transcript: [
      { role: "user", message: "Hello?" },
      { role: "user", message: "Yeah." },
    ],
  },
  {
    name: "paola_completed_self_handling_decline",
    expectedCallResult: "answered_not_interested",
    expectedResponseStatus: "Not interested",
    terminationReason: "Client disconnected: 1000",
    summary: "The agent confirmed she is handling the short-sale work herself and declined assistance at this time.",
    transcript: [
      { role: "user", message: "Good afternoon. Can I help you?" },
      { role: "assistant", message: "Is it okay if I ask one quick question about the short-sale paperwork?" },
      { role: "user", message: "Yes." },
      { role: "assistant", message: "Are you handling the short-sale paperwork and lender calls yourself?" },
      { role: "user", message: "Yes." },
      { role: "assistant", message: "Is any part of the lender follow-up something you'd like help with?" },
      { role: "user", message: "Not right now." },
      { role: "assistant", message: "No problem. If you ever need help, just let us know." },
      { role: "user", message: "Okay." },
    ],
  },
  {
    name: "chris_ambiguous_live_answer_after_screening",
    expectedCallResult: "apparent_human_early_exit",
    expectedResponseStatus: "Live person reached after screening; target identity not confirmed",
    terminationReason: "Client disconnected: 1000",
    summary: "A person answered ambiguously after Google Call Assist connected Maya.",
    transcript: [
      { role: "user", message: "Hi. An AI assistant recording this call for the person you're trying to reach. Please say who you are and why you're calling." },
      { role: "assistant", message: "Maya with Crisp Short Sales, about the short-sale listing at Seventeen Thirty Two Xenia." },
      { role: "user", message: "Thank you. Please hold while I connect you. Hello?" },
      { role: "assistant", message: "Hi, Maya with Crisp Short Sales. Is Seventeen Thirty Two Xenia your listing?" },
      { role: "user", message: "Maybe." },
      { role: "assistant", message: "No problem. Do you handle the listing at Seventeen Thirty Two Xenia?" },
    ],
  },
  {
    name: "parul_live_answer_before_disconnect",
    expectedCallResult: "human_answered_no_response_first_attempt",
    expectedResponseStatus: "Human answered; no reply after Maya's opening",
    terminationReason: "Client disconnected: 1000",
    summary: "A person answered hello and heard Maya begin the listing-specific reason for calling.",
    transcript: [
      { role: "user", message: "..." },
      { role: "user", message: "Hello?" },
      { role: "assistant", message: "Hi, this is Maya with Crisp Short Sales. I was calling about the listing at..." },
    ],
  },
  {
    name: "kelly_context_bound_help_decline",
    expectedCallResult: "answered_not_interested",
    expectedResponseStatus: "Not interested",
    terminationReason: "Client disconnected: 1000",
    summary: "Kelly identified herself as the bank point of contact and declined help coordinating lender requirements or documents.",
    transcript: [
      { role: "user", message: "That would be me." },
      { role: "assistant", message: "Are there any specific lender requirements or documents you need help coordinating for this short sale at this time?" },
      { role: "user", message: "No." },
      { role: "user", message: "Um, no." },
    ],
  },
  {
    name: "sandy_exact_help_decline",
    expectedCallResult: "answered_not_interested",
    expectedResponseStatus: "Not interested",
    terminationReason: "Client disconnected: 1000",
    summary: "Sandy confirmed the paperwork was complete and declined lender-process help.",
    transcript: [
      { role: "user", message: "This Sandy." },
      { role: "assistant", message: "Has the seller completed all of the required short-sale paperwork?" },
      { role: "user", message: "Yes." },
      { role: "assistant", message: "Is there anything about the lender process or paperwork that you need help with?" },
      { role: "user", message: "No." },
    ],
  },
  {
    name: "feng_completed_role_question_decline",
    expectedCallResult: "answered_not_interested",
    expectedResponseStatus: "Not interested",
    terminationReason: "Ending conversation after 45 seconds of silence.",
    summary: "The user asked whether Crisp was part of the bank, declined further details, and concluded politely.",
    transcript: [
      { role: "user", message: "Hello?" },
      { role: "assistant", message: "Is it okay if I ask one quick question about that?" },
      { role: "user", message: "Yes." },
      { role: "assistant", message: "Has the seller completed all of the required short-sale paperwork?" },
      { role: "user", message: "I believe everything is good as of now." },
      { role: "assistant", message: "Is there anything else I can assist you with regarding this listing?" },
      { role: "user", message: "Wait, so you are part of the bank?" },
      { role: "assistant", message: "No. Crisp supports agents. Would you like more details about our role?" },
      { role: "user", message: "Yeah." },
      { role: "assistant", message: "Do you have any specific questions about our services?" },
      { role: "user", message: "..." },
      { role: "user", message: "Uh, no." },
      { role: "assistant", message: "Alright, thank you for your time. Have a great day!" },
      { role: "user", message: "Sounds good. Thank you." },
    ],
  },
]) {
  test(`post-call fallback preserves the live human outcome for ${scenario.name}`, async () => {
    const { processPostCallOutcomeFromConversationId } = await import("../src/lib/elevenLabsPostCall");
    const { postSheetUpdate } = await import("../src/lib/sheetUpdateClient");
    const conversationId = `conv_measurement_${scenario.name}`;
    const writesBefore = measurementWrites.length;
    measurementConversations.set(conversationId, {
      conversation_id: conversationId,
      status: "done",
      metadata: { termination_reason: scenario.terminationReason, call_duration_secs: 47 },
      analysis: { transcript_summary: scenario.summary },
      conversation_initiation_client_data: {
        dynamic_variables: {
          rowNumber: 123,
          callAttemptNumber: 1,
          agentName: "Synthetic Agent",
          listingAddress: "123 Fictional Street",
          requestedPhone: "+12025550123",
          phone: "+12025550123",
          assistantName: "Maya",
          testMode: true,
        },
      },
      transcript: scenario.transcript,
    });
    try {
      assert.equal(await processPostCallOutcomeFromConversationId(conversationId, {
        requestQueueRefill,
        postSheetUpdate: (payload) => postSheetUpdate(payload, {
          directSheetUpdate: async (_row, payload) => { measurementWrites.push(payload as unknown as Record<string, unknown>); return [
            "AH:callResult",
            "J:response_status",
            "K:call_attempt_status",
            "AD:call_eligible",
            "AE:call_time_bucket",
            "AF:call_scheduled_for",
          ]; },
        }),
      }), true);
      const update = measurementWrites.slice(writesBefore).find((write) => typeof write.voiceNotes === "string")!;
      assert.equal(update.callResult, scenario.expectedCallResult);
      assert.equal(update.responseStatus, scenario.expectedResponseStatus);
    } finally {
      measurementConversations.delete(conversationId);
    }
  });
}

test("terminal mailbox evidence keeps recorded office and carrier prompts out of live outcomes", async () => {
  const { getAuthoritativeTerminalCallResult } = await import("../src/lib/elevenLabsPostCall");
  const greeting = { role: "user", message: "Thank you for calling Example Realty. We are assisting clients or away from the phone. Please leave your name, phone number, and a brief message, and a member of our team will return your call. Have a wonderful day." };
  const prompt = { role: "user", message: "At the tone, please record your message. When you've finished recording, simply hang up or press pound for further options." };
  const farewell = { role: "user", message: "Sorry you're having trouble. Please try again" };
  assert.equal(getAuthoritativeTerminalCallResult({ transcript: [greeting] }, 2), "voicemail_reached_final_attempt");
  assert.equal(getAuthoritativeTerminalCallResult({ transcript: [greeting, prompt, farewell] }, 1), "voicemail_reached");
  const live = { role: "user", message: "Hi. This is Morgan." };
  const opening = { role: "assistant", message: "Hi, this is Maya with Crisp Short Sales. Is Elm Street your listing?" };
  assert.equal(getAuthoritativeTerminalCallResult({ transcript: [greeting, live, opening] }, 2, { firstName: "Morgan" }),
    "human_answered_no_response_final_attempt");
  assert.notEqual(getAuthoritativeTerminalCallResult({ transcript: [prompt, farewell] }, 1),
    "human_answered_no_response_first_attempt");
});

test("explicit acknowledged identity denial overrides ambiguity and generic hangup", async () => {
  const { getAuthoritativeTerminalCallResult } = await import("../src/lib/elevenLabsPostCall");
  const setup = [
    { role: "user", message: "Hi, this is Taylor." },
    { role: "assistant", message: "Hi, this is Maya. Is Elm Street your listing?" },
    { role: "user", message: "Yes." },
    { role: "assistant", message: "Would help with lender paperwork or calls be useful for this listing?" },
  ];
  const denial = { role: "user", message: "No, I'm not that person." };
  assert.notEqual(getAuthoritativeTerminalCallResult({ has_user_audio: true, transcript: setup }, 1), "wrong_contact");
  assert.notEqual(getAuthoritativeTerminalCallResult({ has_user_audio: true, transcript: [...setup, denial] }, 1), "wrong_contact");
  assert.equal(getAuthoritativeTerminalCallResult({
    has_user_audio: true, transcript: [...setup, denial, { role: "agent", message: "Sorry, I reached the..." }],
  }, 1), "wrong_contact");
  assert.equal(getAuthoritativeTerminalCallResult({
    has_user_audio: true, transcript: [...setup, denial, { role: "agent", message: "Sorry, I reached the wrong person." },
      { role: "user", message: "Please take me off your call list." }],
  }, 1), "do_not_call");
});

test("first-person recorded email instructions override a misfired information handoff", async () => {
  const { getAuthoritativeTerminalCallResult, processPostCallOutcomeFromConversationId, shouldTreatAsVoicemail } = await import("../src/lib/elevenLabsPostCall");
  const conversationId = "conv_measurement_recorded_email_instruction";
  const updates: Array<Record<string, unknown>> = [];
  const conversation = {
    conversation_id: conversationId,
    status: "done",
    metadata: { call_duration_secs: 24, termination_reason: "Client disconnected: 1000" },
    analysis: { transcript_summary: "A first-person recorded voicemail asked callers to email Frank instead." },
    conversation_initiation_client_data: { dynamic_variables: {
      rowNumber: 123, callAttemptNumber: 1, agentName: "Frank Goehringer",
      listingAddress: "123 Fictional Street", phone: "+12025550123", testMode: true,
    } },
    transcript: [
      { role: "user", message: "Hi, you've reached Frank. I can't take your call. Please email me at frank@example.com instead. Thank you." },
      { role: "agent", tool_calls: [{ tool_name: "information_requested", params_as_json: '{"email":"frank@example.com"}' }] },
      { role: "agent", message: "Thanks. I've received your request for information." },
    ],
  };
  measurementConversations.set(conversationId, conversation);
  try {
    assert.equal(shouldTreatAsVoicemail(conversation), true);
    assert.equal(getAuthoritativeTerminalCallResult(conversation, 1), "voicemail_reached");
    assert.equal(await processPostCallOutcomeFromConversationId(conversationId, {
      requestQueueRefill,
      postSheetUpdate: async payload => { updates.push(payload as Record<string, unknown>); },
    }), true);
    assert.equal(updates.length, 1);
    assert.equal(updates[0].callResult, "voicemail_reached");
    assert.equal(updates[0].responseStatus, "Voicemail reached - message not confirmed");
    assert.equal(updates[0].leadStatusCode, undefined);
    assert.equal(updates[0].callbackRequested, "");
    assert.equal(updates[0].liveTransferRequested, "");
  } finally {
    measurementConversations.delete(conversationId);
  }
});

test("a completed staged message taker suppresses retry and is not a live gatekeeper", async () => {
  const {
    getAuthoritativeTerminalCallResult,
    processPostCallOutcomeFromConversationId,
    shouldTreatAsRecordedScreenerTerminal,
    shouldTreatAsVoicemail,
  } = await import("../src/lib/elevenLabsPostCall");
  const conversationId = "conv_measurement_staged_message_taker";
  const updates: Array<Record<string, unknown>> = [];
  const conversation = {
    conversation_id: conversationId,
    status: "done",
    metadata: { call_duration_secs: 58, termination_reason: "Client disconnected: 1000" },
    analysis: { transcript_summary: "An automated receptionist accepted and confirmed a message for Harrison." },
    conversation_initiation_client_data: { dynamic_variables: {
      rowNumber: 123, callAttemptNumber: 1, agentName: "Harrison Green",
      listingAddress: "123 Fictional Street", phone: "+12025550123", testMode: true,
    } },
    transcript: [
      { role: "user", message: "Would you like me to pass a message to Sold By Harrison? If so, what is the best number to reach you back?" },
      { role: "agent", message: "Yoni at Crisp Short Sales can answer questions. His number is 404-300-9526." },
      { role: "user", message: "Just to confirm, you want me to let Sold By Harrison know Yoni can help with the short-sale process?" },
      { role: "agent", message: "That is correct, thank you." },
      { role: "user", message: "Understood. I'll pass that message along. Someone from Sold By Harrison will get back to you if needed. Thanks for calling. Have a good day." },
    ],
  };
  measurementConversations.set(conversationId, conversation);
  try {
    assert.equal(shouldTreatAsVoicemail(conversation), false);
    assert.equal(shouldTreatAsRecordedScreenerTerminal(conversation), true);
    assert.equal(getAuthoritativeTerminalCallResult(conversation, 1, { firstName: "Harrison" }), "agent_not_available");
    assert.equal(await processPostCallOutcomeFromConversationId(conversationId, {
      requestQueueRefill,
      postSheetUpdate: async payload => { updates.push(payload as Record<string, unknown>); },
    }), true);
    assert.equal(updates.length, 1);
    assert.equal(updates[0].callResult, "agent_not_available");
    assert.equal(updates[0].leadStatusCode, "N");
    assert.equal(updates[0].callbackRequested, "");
    assert.equal(updates[0].liveTransferRequested, "");
  } finally {
    measurementConversations.delete(conversationId);
  }
});

test("invalid destination failure requests contact review, not an unanswered N or a retry", async () => {
  const { processPostCallOutcomeFromConversationId } = await import("../src/lib/elevenLabsPostCall");
  const conversationId = "conv_measurement_invalid_destination";
  measurementConversations.set(conversationId, {
    conversation_id: conversationId, status: "failed", has_audio: false, transcript: [],
    metadata: { call_duration_secs: 0, accepted_time_unix_secs: null,
      error: { code: 404, error_type: "call_initialization_error", reason: "INVITE failed: sip status: 404: Invalid destination number D11 (SIP 404)" } },
    conversation_initiation_client_data: { dynamic_variables: { rowNumber: 123, callAttemptNumber: 1,
      agentName: "Synthetic Agent", listingAddress: "123 Fictional Street", phone: "+12025550123", testMode: true } },
  });
  const updates: Array<Record<string, unknown>> = [];
  try {
    assert.equal(await processPostCallOutcomeFromConversationId(conversationId, {
      requestQueueRefill: async () => {}, postSheetUpdate: async payload => { updates.push(payload); },
    }), true);
    assert.equal(updates.length, 1);
    assert.equal(updates[0].callResult, "call_failed_invalid_number");
    assert.equal(updates[0].leadStatusCode, undefined);
    assert.match(String(updates[0].responseStatus), /contact review required, no cold retry/);
    assert.ok(updates[0].voiceTerminalReceipt);
  } finally { measurementConversations.delete(conversationId); }
});

for (const scenario of [
  { name: "new", declarations: { initialOpeningPolicy: "listen_first_uniform_v1", declaredConversationPolicyVersion: "captured-code-version" },
    expectedOpening: "listen_first_uniform_v1", expectedPolicy: "captured-code-version" },
  { name: "historical", declarations: {}, expectedOpening: null, expectedPolicy: null },
  { name: "malformed", declarations: { initialOpeningPolicy: 7, declaredConversationPolicyVersion: "   " },
    expectedOpening: null, expectedPolicy: null },
  { name: "partial", declarations: { initialOpeningPolicy: "  older-opening-policy  " },
    expectedOpening: "older-opening-policy", expectedPolicy: null },
]) {
  test(`post-call metadata reconstruction keeps ${scenario.name} declarations separate from final provider identity`, async () => {
    const { processPostCallOutcomeFromConversationId } = await import("../src/lib/elevenLabsPostCall");
    const { VOICE_PERFORMANCE_LOG_MARKER } = await import("../src/lib/elevenLabsPerformanceLog");
    const conversationId = `conv_measurement_${scenario.name}`;
    const conversation = {
      conversation_id: conversationId, agent_id: "agent_receipt", version_id: "agtvrsn_receipt", branch_id: "agtbrch_receipt",
      status: "done", metadata: { call_duration_secs: 5 },
      conversation_initiation_client_data: { dynamic_variables: {
        rowNumber: "123", callAttemptNumber: "1", agentName: "Synthetic Caller", listingAddress: "123 Fictional Street",
        requestedPhone: "+12025550123", phone: "+12025550123", testMode: true,
        assistantName: "Finn", voiceVariant: "finch", openerVariant: "benefit_hook",
        openerVariantLabel: "Permission-first help check", openerScript: "Assigned continuation only",
        scheduledWindow: "late_morning", agentTimeZone: "America/New_York",
        agent_id: "agent_dynamic_not_receipt", version_id: "agtvrsn_dynamic_not_receipt", branch_id: "agtbrch_dynamic_not_receipt",
        ...scenario.declarations,
      } },
      transcript: [{ role: "user", message: "Please end this call.", time_in_call_secs: 1 }],
    };
    const original = structuredClone(conversation), writesBefore = measurementWrites.length;
    measurementConversations.set(conversationId, conversation);
    try {
      assert.equal(await processPostCallOutcomeFromConversationId(conversationId, { requestQueueRefill }), true);
      const writes = measurementWrites.slice(writesBefore);
      assert.equal(writes.length, 2);
      const update = writes.find(write => typeof write.voiceNotes === "string")!;
      assert.equal(update.callResult, "call_end_requested");
      assert.equal(writes.filter(write => write.action === "backend_queue_refill").length, 1);
      const metrics = JSON.parse(String(update.voiceNotes).replace(`--- ${VOICE_PERFORMANCE_LOG_MARKER} ---\n`, ""));
      assert.equal(metrics.call.initialOpeningPolicy, scenario.expectedOpening);
      assert.equal(metrics.call.declaredConversationPolicyVersion, scenario.expectedPolicy);
      assert.equal(metrics.call.openerVariant, "benefit_hook");
      assert.equal(metrics.call.openerScript, "Assigned continuation only");
      assert.equal(metrics.call.voiceVariant, "finch");
      assert.equal(metrics.call.scheduledWindow, "late_morning");
      assert.equal(metrics.call.agentTimeZone, "America/New_York");
      assert.deepEqual(metrics.providerIdentity, {
        source: "final_conversation_receipt", agentId: "agent_receipt", versionId: "agtvrsn_receipt", branchId: "agtbrch_receipt",
      });
      assert.equal(metrics.flags.openingQuestionDelivered, false);
      assert.deepEqual(conversation, original);
    } finally {
      measurementConversations.delete(conversationId);
    }
  });
}

test("post-call reconstruction does not manufacture historical provider versions from dynamic metadata", async () => {
  const { processPostCallOutcomeFromConversationId } = await import("../src/lib/elevenLabsPostCall");
  const { VOICE_PERFORMANCE_LOG_MARKER } = await import("../src/lib/elevenLabsPerformanceLog");
  const conversationId = "conv_measurement_legacy_receipt", writesBefore = measurementWrites.length;
  measurementConversations.set(conversationId, {
    conversation_id: conversationId, agent_id: "agent_legacy_receipt", status: "done",
    conversation_initiation_client_data: { dynamic_variables: {
      rowNumber: 123, callAttemptNumber: 1, agentName: "Synthetic Caller", listingAddress: "123 Fictional Street",
      phone: "+12025550123", version_id: "agtvrsn_dynamic_only", branch_id: "agtbrch_dynamic_only",
    } },
    transcript: [{ role: "user", message: "Please end this call." }],
  });
  try {
    assert.equal(await processPostCallOutcomeFromConversationId(conversationId, { requestQueueRefill }), true);
    const update = measurementWrites.slice(writesBefore).find(write => typeof write.voiceNotes === "string")!;
    const metrics = JSON.parse(String(update.voiceNotes).replace(`--- ${VOICE_PERFORMANCE_LOG_MARKER} ---\n`, ""));
    assert.equal(metrics.call.initialOpeningPolicy, null);
    assert.equal(metrics.call.declaredConversationPolicyVersion, null);
    assert.deepEqual(metrics.providerIdentity, {
      source: "final_conversation_receipt", agentId: "agent_legacy_receipt", versionId: null, branchId: null,
    });
  } finally {
    measurementConversations.delete(conversationId);
  }
});

for (const scenario of [
  { name: "final_vm_first", attempt: 1, vm: true, expected: "voicemail_reached", code: undefined },
  { name: "final_vm_second", attempt: 2, vm: true, expected: "voicemail_reached_final_attempt", code: "N" },
  { name: "final_no_answer_second", attempt: 2, vm: false, expected: "no_response_second_attempt", code: "N" },
]) {
  test("authoritative terminal write includes the correct Mailshake code: " + scenario.name, async () => {
    const { processPostCallOutcomeFromConversationId } = await import("../src/lib/elevenLabsPostCall");
    const conversationId = "conv_measurement_" + scenario.name;
    const updates: Array<Record<string, unknown>> = [];
    measurementConversations.set(conversationId, {
      conversation_id: conversationId, status: "done",
      metadata: { call_duration_secs: scenario.vm ? 12 : 0, termination_reason: scenario.vm ? "voicemail_detection tool was called." : "No answer" },
      analysis: { transcript_summary: scenario.vm ? "The voicemail box has not been set up yet." : "Nobody answered the call." },
      conversation_initiation_client_data: { dynamic_variables: {
        rowNumber: 123, callAttemptNumber: scenario.attempt, agentName: "Synthetic Agent",
        listingAddress: "123 Fictional Street", phone: "+12025550123", testMode: true,
      } },
      transcript: scenario.vm ? [{ role: "user", message: "The voicemail box has not been set up yet. Please try again later." }] : [],
    });
    try {
      assert.equal(await processPostCallOutcomeFromConversationId(conversationId, {
        requestQueueRefill,
        postSheetUpdate: async payload => { updates.push(payload as Record<string, unknown>); },
      }), true);
      assert.equal(updates.length, 1);
      assert.equal(updates[0].callResult, scenario.expected);
      assert.equal(updates[0].leadStatusCode, scenario.code);
    } finally {
      measurementConversations.delete(conversationId);
    }
  });
}

test("a placed LLM failure writes the verified receipt without reopening the cold lane", async () => {
  const { processPostCallOutcomeFromConversationId } = await import("../src/lib/elevenLabsPostCall");
  const { resetProviderCircuitForTests } = await import("../src/lib/providerCircuitBreaker");
  const id = "conv_measurement_placed_llm_failure";
  const updates: Array<Record<string, unknown>> = [];
  measurementConversations.set(id, {
    conversation_id: id,
    status: "failed",
    metadata: {
      call_duration_secs: 31,
      accepted_time_unix_secs: 1797973279,
      error: { code: 1002, error_type: "llm_error" },
    },
    conversation_initiation_client_data: { dynamic_variables: {
      rowNumber: 7682, callAttemptNumber: 1, agentName: "Synthetic Agent",
      listingAddress: "123 Fictional Street", phone: "+12025550123", testMode: true,
    } },
  });

  try {
    assert.equal(await processPostCallOutcomeFromConversationId(id, {
      postSheetUpdate: async payload => { updates.push(payload); },
      requestQueueRefill: async () => { throw new Error("Unexpected dispatch refill"); },
    }), true);
    assert.equal(updates.length, 1);
    assert.equal(updates[0].callResult, "provider_llm_failure");
    assert.equal(updates[0].voiceReceiptOnly, true);
    assert.equal(updates[0].providerLlmFailure, undefined);
    assert.equal((updates[0].voiceTerminalReceipt as { conversationId?: string }).conversationId, id);
  } finally {
    measurementConversations.delete(id);
    resetProviderCircuitForTests();
  }
});
