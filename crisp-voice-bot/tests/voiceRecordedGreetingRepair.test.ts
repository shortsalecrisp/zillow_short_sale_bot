import assert from 'node:assert/strict';
import test from 'node:test';
import { isRecordedTextOnlyGreeting, isCompletedRecordedMailboxGreeting, isRecordingOrScreeningArtifact } from '../src/lib/elevenLabsRecordingState';
Object.assign(process.env,{BASE_URL:'https://voice.example.com',TELNYX_API_KEY:'synthetic',TELNYX_CALLER_ID:'+12175550100',TELNYX_CONNECTION_ID:'synthetic',TELNYX_OUTBOUND_VOICE_PROFILE_ID:'synthetic',TEST_DESTINATION_NUMBER:'+12175550101'});
const textOnly="Hi. Thank you for calling. This is Holly Synthetic with Example Realty. Thank you for your interest in any listings that I have listed at this point. If you would like more information on those listings, please send me a text message. That will be the fastest way for me to get you a response. Thanks again. Bye.";
const personal=["Thank you for calling Kim Synthetic at Community Choice Realty. Please leave your name and number, and I will get back with you as soon as I'm able.",
 "Hi, you have reached Crystal Synthetic, realtor with Example Realty. I'm sorry that I missed your call. Please leave me a detailed message, and I will return your call as soon as possible. Thank you and have a great day.",
 "Hello, and thank you for calling me. You've reached Karyn Synthetic with Example Realty. I apologize, I am away from my phone or helping another client. If you will, please leave your name and number and a brief message, and I will get back to you as soon as possible. For a quicker response, please feel free to text me. Have a fabulous day. Bye-bye.",
 "Hi. You've reached Tyler Synthetic with Example Realty. I'm away from my phone right now, but if you leave a quick message, I'll give you a call back right away. Thanks."];
test('completed text-only greeting is recording evidence, never live contact or text permission',async()=>{
  assert.equal(isRecordedTextOnlyGreeting(textOnly),true);
  const {getAuthoritativeTerminalCallResult,getExplicitCallbackConsent,getVoiceContactRequestResult}=await import('../src/lib/elevenLabsPostCall');
  const c={status:'done',transcript:[{role:'user',message:textOnly}]};
  assert.equal(getAuthoritativeTerminalCallResult(c,2),'voicemail_reached_final_attempt');
  assert.equal(getExplicitCallbackConsent(c),undefined);assert.equal(getVoiceContactRequestResult(c),undefined);
  for(const message of [textOnly.replace('Thanks again. Bye.','Can you tell me about your service?'),
    'Please text me. That is the fastest way to reach me. Bye.',
    'My recording says '+textOnly,
    textOnly.replace('please send me a text message','please leave a message or send me a text message')]) assert.equal(isRecordedTextOnlyGreeting(message),false,message);
});
test('completed personal greetings outrank human/gatekeeper and no-response fallbacks',async()=>{
  const {getAuthoritativeTerminalCallResult,shouldTreatAsDeferredContact,getExplicitCallbackConsent}=await import('../src/lib/elevenLabsPostCall');
  for(const message of personal){
    assert.equal(isCompletedRecordedMailboxGreeting(message),true);
    assert.equal(isRecordingOrScreeningArtifact([{role:'user',message}]),true);
    assert.equal(getAuthoritativeTerminalCallResult({status:'done',transcript:[{role:'user',message}]},2),'voicemail_reached_final_attempt');
    assert.equal(shouldTreatAsDeferredContact({status:'done',transcript:[{role:'user',message}]}),false);
    assert.equal(getExplicitCallbackConsent({status:'done',transcript:[{role:'user',message}]}),undefined);
  }
});
test('shared recording recognition prevents false target-live or gatekeeper metrics',async()=>{
  const {buildVoicePerformanceLog}=await import('../src/lib/elevenLabsPerformanceLog');
  for(const message of [textOnly,...personal]){
    const log=buildVoicePerformanceLog({conversationId:'conv_recordingrepair1234',metadata:{rowNumber:123,fullName:'Holly Synthetic',listingAddress:'123 Fictional St',requestedPhone:'+12025550123',dialedPhone:'+12025550123',callAttemptNumber:2,testMode:false},
      conversation:{status:'done',metadata:{call_duration_secs:15},transcript:[{role:'user',message}]},outcome:'Voicemail reached on final attempt - message not confirmed',summary:'Recorded greeting only.',transcript:message,callbackConsent:null,terminalCallResult:'voicemail_reached_final_attempt'});
    const m=JSON.parse(log.split('\n').find(line=>line.startsWith('{'))!);
    assert.equal(m.contactEvidence.reviewBucket,'voicemail');assert.equal(m.contactEvidence.targetAgentAnswered,false);assert.equal(m.contactEvidence.gatekeeper,false);assert.equal(m.handoffEvidence.callbackRequested,false);
  }
});
test('later actual live preferences and questions supersede every repaired recorded greeting',async()=>{
  const {getExplicitCallbackConsent,getAuthoritativeTerminalCallResult}=await import('../src/lib/elevenLabsPostCall');
  for(const greeting of [textOnly,...personal]){
    for(const message of ["I'm here. What is this about?",'Can you call me tomorrow?','Please stop calling me.',"I'm the assistant. Which property is this?",'Email me instead.']){
      const transcript=[{role:'user',message:greeting},{role:'user',message}];
      assert.equal(isRecordingOrScreeningArtifact(transcript),false,message);
    }
    assert.ok(getExplicitCallbackConsent({transcript:[{role:'user',message:greeting},{role:'user',message:'Can you call me tomorrow?'}]}));
    assert.equal(getAuthoritativeTerminalCallResult({transcript:[{role:'user',message:greeting},{role:'user',message:'Please stop calling me.'}]},2),'do_not_call');
  }
});

test('interrupted or unfinished native voicemail is not a delivered message',async()=>{
  const {getVoicemailOrNoAnswerCallResult,getExplicitCallbackConsent}=await import('../src/lib/elevenLabsPostCall');
  const base={status:'done',transcript:[{role:'user',message:'Your call has been forwarded to voicemail. At the tone, please record your message.'},
    {role:'agent',agent_metadata:{workflow_node_id:'first_attempt_voicemail'},message:'Hi, this is Maya with Crisp Short Sales. Call back at 404-300-9526.'}]};
  assert.equal(getVoicemailOrNoAnswerCallResult(base,1),'voicemail_reached');
  for(const extra of [{is_error:true},{is_blocked:true},{result:{status:'interrupted'}},{result_value:JSON.stringify({status:'failed',voicemail_message:'Intended message'})}]){
    const c={...base,transcript:[...base.transcript,{role:'agent',tool_results:[{tool_name:'voicemail_detection',...extra}]}]};
    assert.equal(getVoicemailOrNoAnswerCallResult(c,1),'voicemail_reached');
  }
  const complete={...base,transcript:[...base.transcript,{role:'agent',tool_results:[{tool_name:'voicemail_detection',is_error:false,result:{status:'success',result_type:'voicemail_detection_success',voicemail_message:'Completed native message'}}]}]};
  assert.equal(getVoicemailOrNoAnswerCallResult(complete,1),'voicemail_left');
  assert.ok(getExplicitCallbackConsent({...base,transcript:[...base.transcript,{role:'user',message:'Wait, can you call me back tomorrow?'}]}));
});
