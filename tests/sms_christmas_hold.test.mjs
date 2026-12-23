import assert from 'node:assert/strict';
import fs from 'node:fs';
import test from 'node:test';
import vm from 'node:vm';

const source = fs.readFileSync(process.env.SMS_OUTBOX_SOURCE || new URL('../apps_script/sms_outbox.js', import.meta.url), 'utf8');
const START = Date.parse('2026-12-24T05:00:00Z');
const RELEASE = Date.parse('2026-12-26T17:00:00Z');
const confirmation = 'hold_initial_and_followup_sms_20261224_until_20261226_1200_et';
function row(kind, status = 'queued') {
  return Object.assign(Array(19).fill(''), {0:new Date(START),1:status,2:`request-${kind}`,3:`message-${kind}`,
    4:'2025550100',5:'Approved existing message',6:kind === 'answer' ? 'How does the fee work?' :
      `__${kind}__:` + JSON.stringify({recipient_time_zone:'America/New_York',crm_row:2}),
    8:new Date(START),9:1,16:kind==='answer'?'real-inbound-id':'',17:2});
}
function setup(at = START + 12 * 3600000, data = []) {
  const props = new Map(), writes = [], rows = [Array(19).fill(''), ...data], checked = [];
  let now = at;
  class Clock extends Date {constructor(...args){super(...(args.length?args:[now]));} static now(){return now;}}
  const sheet = {getLastRow:()=>rows.length,getRange:(start,col,count=1,width=1)=>({
    getValues:()=>Array.from({length:count},(_,i)=>Array.from({length:width},(_,j)=>rows[start-1+i]?.[col-1+j]??'')),
    setValue:v=>{rows[start-1][col-1]=v;writes.push({start,col});},
    setValues:values=>{values.forEach((r,i)=>r.forEach((v,j)=>{rows[start-1+i][col-1+j]=v;}));writes.push({start,col});}
  })};
  const context = {Date:Clock,console:{warn(){}},Utilities:{getUuid:()=>`lease-${writes.length}`,sleep(){}},
    PropertiesService:{getScriptProperties:()=>({getProperty:k=>props.get(k)||null,setProperty:(k,v)=>props.set(k,v)})},
    LockService:{getScriptLock:()=>({tryLock:()=>true,releaseLock(){}}),getUserLock:()=>({tryLock:()=>true,releaseLock(){}})},
    getSmsSpreadsheet_:()=>({getSheetByName:()=>sheet}), normalizePhone_:v=>String(v||'').replace(/\D/g,'')};
  vm.createContext(context);vm.runInContext(source,context);
  context.ensureSmsSheetHeaders_=()=>{};
  context.prewarmVideoFollowupPronunciationV24_=()=>false;
  context.getPendingSmsStaleReason_=r=>{checked.push(r[2]);return '';};
  return {context,props,writes,rows,sheet,checked,setTime:v=>{now=v;},
    enable:()=>context.applyOwnerChristmasSmsPolicyV40_({confirmation}),
    claim:()=>context.claimPendingSmsSendV10_({worker_id:'pixel'})};
}

test('policy requires exact approval, persists only one property and sends nothing',()=>{
  const s=setup();assert.equal(s.context.getOwnerChristmasSmsPolicyV40_().enabled,false);
  assert.equal(s.context.applyOwnerChristmasSmsPolicyV40_({confirmation:'wrong'}).ok,false);
  const result=s.enable();assert.equal(result.ok,true);assert.equal(result.messages_sent,0);
  assert.equal(result.policy.hold_start_at,'2026-12-24T05:00:00Z');
  assert.equal(result.policy.release_at,'2026-12-26T17:00:00Z');
  assert.equal(s.props.size,1);assert.equal(s.writes.length,0);
});

test('midnight Eastern starts the hold, exactly noon Saturday releases it, replies remain exempt',()=>{
  const s=setup();s.enable();
  for(const kind of ['initial_outreach','scheduled_followup','crm_followup']){
    const r=row(kind);
    assert.equal(s.context.scheduledSmsHolidayPendingDecisionV40_(r,START-1),null);
    for(const at of [START,START+24*3600000,RELEASE-1]){
      const d=s.context.scheduledSmsHolidayPendingDecisionV40_(r,at);
      assert.equal(d.eligible,false);assert.equal(d.not_before.getTime(),RELEASE);
    }
    assert.equal(s.context.scheduledSmsHolidayPendingDecisionV40_(r,RELEASE),null);
    assert.equal(s.context.scheduledSmsHolidayPendingDecisionV40_(r,RELEASE+365*86400000),null);
  }
  assert.equal(s.context.scheduledSmsHolidayPendingDecisionV40_(row('answer'),START),null);
});

test('legacy initial/followup IDs cannot evade the hold with missing metadata',()=>{
  const s=setup();s.enable();
  for(const id of ['initial-2-abcd','followup-video-abcd']){
    const r=row('answer');r[3]=id;r[6]='';
    assert.equal(s.context.christmasOutreachPendingDecisionV40_(r,START).eligible,false);
  }
});

test('a malformed policy holds proactive sends without breaking genuine inbound answers',()=>{
  const s=setup();s.enable();const key='OWNER_CHRISTMAS_SMS_20261224_V1';
  const policy=JSON.parse(s.props.get(key));policy.release_at='2026-12-24T17:00:00Z';s.props.set(key,JSON.stringify(policy));
  assert.throws(()=>s.context.scheduledSmsHolidayPendingDecisionV40_(row('scheduled_followup'),START),/malformed/);
  assert.equal(s.context.scheduledSmsHolidayPendingDecisionV40_(row('answer'),START),null);
});

test('the real claim loop defers initial and both followup types but continues answering inbound',()=>{
  const pending=['initial_outreach','scheduled_followup','crm_followup'].map(k=>row(k));
  const s=setup(START+12*3600000,pending);s.enable();
  assert.equal(s.claim().should_send,false);
  for(const r of pending){assert.equal(r[1],'queued');assert.equal(new Date(r[8]).getTime(),RELEASE);assert.equal(r[9],1);}
  const h=setup(START+12*3600000,[row('initial_outreach'),row('answer')]);h.enable();
  assert.equal(h.claim().request_id,'request-answer');assert.equal(h.rows[1][1],'queued');
});

test('a previously active lease is deferred without minting another outreach attempt',()=>{
  const active=row('scheduled_followup','claimed');Object.assign(active,{10:'original-lease',11:new Date(START+120000),18:'pixel'});
  const s=setup(START,[active,row('answer')]);s.enable();
  assert.equal(s.claim().request_id,'request-answer');assert.equal(active[1],'queued');
  assert.equal(active[2],'request-scheduled_followup');assert.equal(active[9],1);assert.equal(active[10],'');
});

test('midnight send-start race is denied; prior authorization and terminal history are not reopened',()=>{
  for(const kind of ['initial_outreach','scheduled_followup','crm_followup']){
    const r=row(kind,'claimed'),s=setup(START,[r]);s.enable();
    s.context.findPendingSmsRowByExactLeaseIdentityV10_=()=>({ok:true,values:r,sheet:s.sheet,row:2});
    const result=s.context.markPendingSmsSendStartedV10_({});
    assert.equal(result.should_send,false);assert.equal(result.status,'queued');assert.equal(r[9],1);
    for(const status of ['send_started','sent','uncertain','receipt_pending']){
      r[1]=status;const count=s.writes.length;
      s.context.deferThanksgivingFollowupV38_(s.sheet,2,r,{not_before:new Date(RELEASE),reason:'hold'});
      assert.equal(s.writes.length,count);assert.equal(r[1],status);
    }
    r[1]='send_started';r[13]=new Date(START-1);const count=s.writes.length;
    assert.equal(s.context.markPendingSmsSendStartedV10_({}).retryable,false);assert.equal(s.writes.length,count);
  }
});

test('later not-before stays later and an existing queued followup resumes normally at release',()=>{
  const r=row('scheduled_followup'),s=setup(RELEASE,[r]);s.enable();
  r[8]=new Date(RELEASE+3600000);
  s.context.deferThanksgivingFollowupV38_(s.sheet,2,r,{not_before:new Date(RELEASE),reason:'hold'});
  assert.equal(r[8].getTime(),RELEASE+3600000);
  s.setTime(RELEASE+3600000);assert.equal(s.claim().request_id,r[2]);assert.equal(r[9],2);
  assert.deepEqual(s.checked,[r[2]]);
});

test('queue expiry excludes only the approved hold, preserving already-stale history and post-release expiry',()=>{
  const s=setup();s.enable();
  const r=row('crm_followup');r[0]=new Date(START-20*60000);
  assert.equal(s.context.proactiveSmsQueueAgeMsV40_(r,RELEASE),20*60000);
  assert.equal(s.context.proactiveSmsQueueAgeMsV40_(r,RELEASE+11*60000),31*60000);
  r[0]=new Date(START-31*60000);assert.equal(s.context.proactiveSmsQueueAgeMsV40_(r,RELEASE),31*60000);
  r[0]=new Date(START+3600000);assert.equal(s.context.proactiveSmsQueueAgeMsV40_(r,RELEASE+60000),60000);
  r[0]=new Date(RELEASE+60000);assert.equal(s.context.proactiveSmsQueueAgeMsV40_(r,RELEASE+120000),60000);
});

test('all enqueue, lease, claim and final-send hooks are installed behind authenticated routing',()=>{
  assert.equal((source.match(/scheduledSmsHolidayPendingDecisionV40_\(/g)||[]).length,6);
  const routes=fs.readFileSync(new URL('../apps_script/zz_unified_post.js',import.meta.url),'utf8');
  assert.ok(routes.indexOf('validateToken_(body.token)')<routes.indexOf('applyOwnerChristmasSmsPolicyV40_(body)'));
});
