import assert from 'node:assert/strict';
import test from 'node:test';
Object.assign(process.env, { BASE_URL:'https://voice.example.com', TELNYX_API_KEY:'synthetic', TELNYX_CALLER_ID:'+12175550100',
  TELNYX_CONNECTION_ID:'synthetic', TELNYX_OUTBOUND_VOICE_PROFILE_ID:'synthetic', TEST_DESTINATION_NUMBER:'+12175550101',
  ELEVENLABS_AGENT_ID:'agent_callback_test', ELEVENLABS_API_KEY:'synthetic', ELEVENLABS_TOOL_SECRET:'synthetic' });

const appointment = [
  {role:'agent',message:'Would help with lender paperwork or calls be useful for this listing?'},
  {role:'user',message:'Yes.'},
  {role:'agent',message:'Would you like me to see if Yoni can join this call now?'},
  {role:'user',message:"Oh, is there anything that I can set an appointment for tomorrow around 1 o'clock?"},
  {role:'agent',message:"Sure, I can request a callback from Yoni for tomorrow around one o'clock. Is this the best number for him to reach you?"},
  {role:'user',message:'Yes.'},
  {role:'agent',message:"I've received your request. No appointment is confirmed."},
  {role:'user',message:'Thank you.'},
];
test('appointment question followed by explicit callback recap and number confirmation is final callback consent', async()=>{
  const {getExplicitCallbackConsent}=await import('../src/lib/elevenLabsPostCall');
  const consent=getExplicitCallbackConsent({transcript:appointment});
  assert.equal(consent?.callbackTime,"tomorrow around 1 o'clock");
  assert.equal(consent?.callerText,appointment[3].message);
  for(const suffix of ['Cancel the callback.','Email me instead.','I will call you back.','Wait, I have a question.','Do not call me again.']) {
    assert.equal(getExplicitCallbackConsent({transcript:[...appointment,{role:'user',message:suffix}]}),undefined,suffix);
  }
  for(const request of ['If I can set an appointment tomorrow, would that work?', 'My voicemail says I can set an appointment tomorrow.', 'I can set an appointment.']) {
    const turns=structuredClone(appointment); turns[3].message=request;
    assert.equal(getExplicitCallbackConsent({transcript:turns}),undefined,request);
  }
  assert.equal(getExplicitCallbackConsent({transcript:appointment.slice(0,5)}),undefined);
});

test('explicit service refusal remains terminal after courtesy or placeholder, not after a new request',async()=>{
  const {assessElevenLabsTerminalPermission}=await import('../src/lib/elevenLabsTerminalPermission');
  const base=[{role:'agent',message:'Would help with lender paperwork or calls be useful for this listing?'},
    {role:'user',message:'Yes.'},{role:'agent',message:'We are a separate short-sale processing service. Do you still need help?'},
    {role:'user',message:"No. No, thank you. N- no, we don't need it. Thank you so much."},
    {role:'agent',message:'Understood. Thanks for letting me know.'}];
  const check=(entries:typeof base)=>assessElevenLabsTerminalPermission({conversation_id:'conv_approvedrepair12345',
    history:JSON.stringify({'x-elevenlabs-history':true,entries})});
  assert.equal(check(base).decision,'service_declined');
  for(const message of ['Oh, okay.','...','Thank you.']) assert.equal(check([...base,{role:'user',message}]).decision,'service_declined');
  for(const message of ['Wait, what is the fee?','Please hold.','Can you call me tomorrow?','Actually I need help.','Do not hang up.'])
    assert.equal(check([...base,{role:'user',message}]).permission,false,message);
  assert.equal(check([{role:'agent',message:'Would you like Yoni to join this call now?'},{role:'user',message:"No, we don't need it."}]).permission,false);
});
