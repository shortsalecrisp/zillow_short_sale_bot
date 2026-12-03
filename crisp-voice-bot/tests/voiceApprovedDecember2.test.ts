import assert from 'node:assert/strict';
import test from 'node:test';
import {looksLikeDoNotCall} from '../src/lib/elevenLabsDoNotCall';
Object.assign(process.env,{BASE_URL:'https://voice.example.com',TELNYX_API_KEY:'synthetic',TELNYX_CALLER_ID:'+12175550100',TELNYX_CONNECTION_ID:'synthetic',TELNYX_OUTBOUND_VOICE_PROFILE_ID:'synthetic',TEST_DESTINATION_NUMBER:'+12175550101'});
test('off of the call list is an opt-out, including after screening and before target confirmation',async()=>{
  const {getAuthoritativeTerminalCallResult,getExplicitCallbackConsent}=await import('../src/lib/elevenLabsPostCall');
  for(const message of ['Take me off of your call list.','Please take us off of the calling list.','Remove me from your list.']){
    assert.equal(looksLikeDoNotCall(message),true);
    const c={status:'done',transcript:[{role:'user',message:"If you record your name and reason for calling, I'll see if this person is available."},{role:'agent',message:'Maya with Crisp Short Sales, about a listing.'},{role:'user',message:'Hello.'},{role:'agent',message:'Is 123 Example your listing?'},{role:'user',message}]};
    assert.equal(getAuthoritativeTerminalCallResult(c,1),'do_not_call');assert.equal(getExplicitCallbackConsent(c),undefined);
  }
  for(const message of ["Don't take us off of your call list.",'Never remove me from your list.','Take the paperwork off of my plate.','Stop foreclosure.'])assert.equal(looksLikeDoNotCall(message),false,message);
});
