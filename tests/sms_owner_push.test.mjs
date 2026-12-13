import fs from 'node:fs';
import test from 'node:test';
import assert from 'node:assert/strict';
import vm from 'node:vm';

const src = fs.readFileSync(new URL('../apps_script/sms_outbox.js',import.meta.url),'utf8');
const handler = src.slice(src.indexOf('function notifyAvailableNowOwnerV1_('));
function attempt(enabled='true', options={}) {
  const now=Date.now(), sent=[], log=[];
  const event={event_key:'a'.repeat(32), received_at:new Date(now-26000).toISOString(),
    expires_at:new Date(now+(options.remaining??51000)).toISOString(),
    agent_name:'Private Customer', source_phone:'5550010102', last_message:'private note',listing_address:'private address'};
  const props={PUSH_ENABLED:enabled, PUSH_USER:'b'.repeat(30),PUSH_TOKEN:'c'.repeat(30),
    PUSH_DEVICES:options.devices??'phone,desktop'};
  const context=vm.createContext({event,recordAvailableNowTimingV1_:(event,phase)=>log.push(phase),
    PropertiesService:{getScriptProperties:()=>({getProperty:k=>props[k.slice(10)]})},
    UrlFetchApp:{fetch:(url,args)=>{
      sent.push([url,args]);
      if(options.unknown)throw Error('ambiguous');
      return {getResponseCode:()=>options.code??200,getContentText:()=>JSON.stringify({status:1,request:'ok'})};
    }}});
  const stage=vm.runInContext(handler+'\nnotifyAvailableNowOwnerV1_(event);',context);
  return {sent,log,stage};
}
test('requires explicit owner setup and a current unexpired event',()=>{
  for(const [value,opts] of [['false',{}],['true',{devices:''}],['true',{devices:'x,y,z'}],['true',{remaining:-500}]]){
    const {sent,log}=attempt(value,opts);
    assert.equal(sent.length,0);assert.ok(!log.includes('device_requested'));
  }
});
test('one time-limited high priority push without contact or prospect details',()=>{
  const {sent,log}=attempt();
  assert.equal(sent.length,1);
  assert.equal(sent[0][0],'https://api.pushover.net/1/messages.json');
  const args=sent[0][1], body=args.payload;
  assert.equal(args.followRedirects,false);
  assert.equal(body.priority,1);assert.ok(body.ttl>0&&body.ttl<=51);
  assert.equal(body.device,'phone,desktop');
  assert.doesNotMatch(JSON.stringify(body),/private|5550010102|aaaaaaaaaaaaa/i);
  assert.deepEqual(log,['device_requested','device_provider_accepted']);
});
test('unknown status and provider rejection never auto-retry',()=>{
  for(const [opts,expected] of [[{unknown:true},'device_unknown'],[{code:403},'device_rejected']]){
    const result=attempt('true',opts);
    assert.equal(result.stage,expected);assert.equal(result.sent.length,1);
  }
});
