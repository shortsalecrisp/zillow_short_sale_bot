import assert from 'node:assert/strict';
import fs from 'node:fs';
import test from 'node:test';
import {smsHarness} from './helpers/sms_core_harness.mjs';

const chatbot = fs.readFileSync(new URL('../apps_script/sms_chatbot.js', import.meta.url),'utf8');
const actualSender = chatbot.slice(chatbot.indexOf('function sendHandoffEmail_('),
  chatbot.indexOf('function shouldSendInfoEmail_('));
const invitation = 'Do you have some time for a quick call to go over your listing and what we do?';
const nowReply = 'Thanks. Let me finish up what i was doing and will call you shortly.';
const past = milliseconds => new Date(Date.now() - milliseconds).toISOString();

function sheet(rows) {
  return {rows, getLastRow:()=>rows.length, getLastColumn:()=>rows[0].length,
    appendRow:row=>rows.push(row), getRange(r,c,n=1,m=1) {
      return {getValues:()=>rows.slice(r-1,r-1+n).map(row=>row.slice(c-1,c-1+m)),
        getValue:()=>rows[r-1][c-1],
        setValue:v=>{rows[r-1][c-1]=v;},
        setValues:vs=>vs.forEach((values,i)=>{ rows[r-1+i].splice(c-1,values.length,...values); })};
    }};
}

// Exercise the production queue, locks, ID checks, mailer, and consent rules
// with in-memory Sheets. No network requests, prospective contacts or triggers.
function fixture(state={},extra={}) {
  const inbound=sheet([['created_at']]), mail=sheet([['created_at']]);
  const opt={inbound,mail,pendingSheet:sheet([['created_at']]),mailings:[],devices:[],metrics:[],triggers:[],...extra};
  const h=smsHarness({last_outbound_text:invitation,...state},opt);
  opt.crm=()=>sheet([Object.keys(h.state),Object.values(h.state)]);
  h.evaluate(actualSender+'\n'+`
    ensureSmsSheetHeaders_=()=>{};
    installSmsOutboxTriggers_=()=>{};
    ensureSmsOutboxTriggersBestEffortV14_=()=>{};
    reconcileUncertainHandoffEmailV11_=()=>{};
    getSheet_=()=>options.crm();
    getSmsSpreadsheet_=()=>({getSheetByName:n=>n==="sms_inbound_queue"?options.inbound:n==="sms_handoff_email_outbox"?options.mail:n==="sms_pending_sends"?options.pendingSheet:null});
    console={log:m=>options.metrics.push(m)};
    MailApp={sendEmail:msg=>{options.mailings.push(msg); if(options.afterMail)options.afterMail()}};
    notifyAvailableNowOwnerV1_=event=>{options.devices.push(event); if(options.pushFailure)throw Error("push");};
    ScriptApp={
      getProjectTriggers:()=>options.triggers,
      deleteTrigger:t=>options.triggers.splice(options.triggers.indexOf(t),1),
      newTrigger:name=>({timeBased(){return this;}, after(ms){options.wait=ms;return this;},
        create(){const uid="uid"+(options.nextId=(options.nextId||0)+1);const trigger={getHandlerFunction:()=>name, getUniqueId:()=>uid};
          options.triggers.push(trigger);return trigger;}})
    };
  `);
  function request(text,at=past(25000),id='origin') {
    const row=[new Date(at),'processing','queue','digest',id,h.state.phone,text,at,1];
    inbound.rows.push(row);
    return h.incoming(text,{deliver:false,messageId:id,receivedAt:at});
  }
  return {h,opt,inbound,mail,request};
}

for (const text of ['Call me now','Can you call me now?', "I'm available now.",
  "I'm free for the next 15 minutes", "I have 10 minutes right now", 'Now works', 'I can talk now']) {
  test('one priority email and owner hook for '+text,()=>{
    const {h,opt,mail,request}=fixture();
    const start=past(23000);
    const result=request(text,start);
    assert.equal(result.handoff_needed,true);
    assert.equal(opt.mailings.length,1);
    assert.equal(mail.rows[1][1],'sent');
    assert.match(opt.mailings[0].subject,/^AVAILABLE NOW - Taylor/);
    assert.ok(opt.mailings[0].body.includes(text));
    assert.ok(opt.mailings[0].body.includes('123 Example Lane'));
    assert.equal(opt.devices.length,1);
    const event=opt.devices[0];
    assert.equal(event.received_at,start);
    assert.equal(Date.parse(event.expires_at)-Date.parse(start),(text.includes('15')?15:10)*60000);
    assert.match(event.event_key,/^[a-f0-9]{32}$/);
    assert.equal(event.source_phone,h.state.phone);
    assert.equal(event.last_message,text);
    assert.deepEqual(opt.metrics.map(m=>JSON.parse(m).stage),['mail_requested','mail_accepted']);
    assert.ok(opt.metrics.every(m=>JSON.parse(m).handset_under_60s && JSON.parse(m).queue_under_60s===null && !m.includes(h.state.phone) && !m.includes(text)));
    h.evaluate('drainHandoffEmailOutboxV11_()');
    assert.equal(opt.mailings.length,1);
    assert.equal(result.should_reply,true);
    assert.equal(result.reply_text,nowReply);
    assert.equal(h.evaluate('getDeliveredResponseId_('+JSON.stringify(nowReply)+')'),'available_now_ack');
    assert.equal(h.state.callback_requested,'yes');
    assert.equal(h.state.call_booking_status,'call_now');
    assert.equal(h.state.human_override,'TRUE');
    assert.equal(request('Free now',past(10000),'another').should_reply,false);
  });
}

test('the explicit now reply expires with the actual window and requires the same live turn at dispatch',()=>{
  for (const scenario of ['send','later stop','call started','changed listing','expired','owner took over','duplicate phone']) {
    const {h,opt,request,inbound}=fixture();
    const start=past(20000);
    const result=request('I have 3 minutes right now',start);
    assert.equal(result.reply_text,nowReply);
    const key=h.evaluate('newHandoffReplyKey_(state.phone)');
    const permit=JSON.parse(h.props.getProperty(key));
    assert.equal(permit.expires_at,Date.parse(start)+180000);
    if (scenario==='later stop') inbound.rows.push([new Date(),'queued','queue2','digest','later',h.state.phone,'STOP']);
    if (scenario==='call started') h.state.call_eligible='queued';
    if (scenario==='changed listing') h.state.listing_address='Different listing';
    if (scenario==='expired') h.props.setProperty(key,JSON.stringify({...permit, expires_at:Date.now()-1}));
    if (scenario==='owner took over') h.evaluate('clearNewHandoffReply_(state.phone)');
    if (scenario==='duplicate phone') opt.crm=()=>sheet([Object.keys(h.state),Object.values(h.state),Object.values(h.state)]);
    opt.pending=[new Date(),'queued','request','origin',h.state.phone,result.reply_text,'I have 3 minutes right now'];
    const reason=h.evaluate('getPendingSmsStaleReason_(options.pending)');
    assert.equal(reason==='',scenario==='send',scenario+' '+reason);
  }
});

test('no new reply during active call or at cap, while keeping the owner handoff',()=>{
  for (const state of [{call_eligible:'queued'},{call_booking_status:'in_progress'},{auto_reply_count:3}]) {
    const {opt,request}=fixture(state);
    const result=request('Call me now');
    assert.equal(result.should_reply,false);
    assert.equal(result.handoff_needed,true);
    assert.equal(opt.mailings.length,1);
  }
});

test('a now update after a human handoff bypasses the normal 20 minute delay and sends no SMS',()=>{
  const {opt,request}=fixture({human_override:'TRUE',handoff_flag:'TRUE',ai_state:'handoff'});
  const result=request('Free now');
  assert.equal(result.should_reply,false);
  assert.equal(opt.devices.length,1);
  assert.equal(opt.mailings.length,1);
});

test('priority classifier excludes all non-current, modified and ambiguous cases',()=>{
  const {h}=fixture();
  for (const text of ['Yes', 'Call me', 'Please call me', 'Now is not a good time', 'I am not free now',
    'No, do not call me now','Call me tomorrow at 3','Not now, call Friday','Free now but email only',
    'I will call you now', "I'll call you later", 'Please call me in 15 minutes', 'Email me now',
    'I am available now. Stop', 'STOP', 'Call me now unless I text you', 'I have 15 minutes tomorrow']) {
    assert.equal(h.evaluate('availableNowSignalV1_('+JSON.stringify(text)+')'),null,text);
  }
});

test('no priority for expired timestamps, uncertain identity, a review invitation or an opt out',()=>{
  for(const [state,text,age] of [
    [{},'Call me now',610000],[{listing_address:''},'Call me now',30000],
    [{last_outbound_text:'Would a quick review be helpful?'},'Now works',30000],
    [{response_status:'Email only'},'Call me now',30000],
    [{},'Call me',30000],[{},'Yes',30000],[{},'Please call me tomorrow',30000]
  ]) {
    const {opt,request}=fixture(state);
    const result=request(text,past(age));
    assert.notEqual(result.reply_text,nowReply,text);
    assert.equal(opt.devices.length,0,text);
    assert.ok(opt.mailings.every(m=>!m.subject.startsWith('AVAILABLE NOW')),text);
  }
});

test('queued STOP, changed CRM and expired events lose priority before drain',()=>{
  for (const scenario of ['stop','changed','expired','same phone twice']) {
    const {h,opt,mail,inbound,request}=fixture();
    h.evaluate('realDrain=drainAvailableNowEmailV1_; drainAvailableNowEmailV1_=()=>{};');
    request('Call me now');
    if (scenario==='stop') inbound.rows.push([new Date(),'queued','queue2','digest','id2',h.state.phone,'STOP']);
    if (scenario==='changed') h.state.last_message_id='another';
    if (scenario==='same phone twice') opt.crm=()=>sheet([Object.keys(h.state),Object.values(h.state),Object.values(h.state)]);
    if (scenario==='expired') {
      const payload=JSON.parse(mail.rows[1][3]);payload.priority_now.expires_at=past(1000);
      mail.rows[1][3]=JSON.stringify(payload);
    }
    h.evaluate('realDrain("")');
    assert.equal(opt.devices.length,0,scenario);
    assert.equal(opt.mailings.length,1);
    assert.match(opt.mailings[0].subject,/^LEAD UPDATE/);
    assert.doesNotMatch(opt.mailings[0].body,/before calling/);
  }
});

test('delivery hook cannot retry accepted mail and active phone windows do not double ping',()=>{
  const {opt,request}=fixture({}, {pushFailure:true});
  request('Call me now');
  request("I'm free now",past(10000),'next-id');
  assert.equal(opt.mailings.length,1);
  assert.equal(opt.devices.length,1);
  assert.equal(opt.mail.rows[1][1],'sent');
  assert.equal(opt.mail.rows[2][1],'duplicate');
  assert.ok(opt.metrics.some(m=>JSON.parse(m).stage==='device_failed'));
});

test('only the priority email jumps ahead of a waiting ordinary handoff',()=>{
  const {mail,opt,request}=fixture();
  mail.rows.push([new Date(),'queued','ordinary',JSON.stringify({to:'owner@example.test',subject:'normal',body:'first'}),0,'','','','']);
  request('Call me now');
  assert.equal(mail.rows[1][1],'queued');
  assert.equal(mail.rows[2][1],'sent');
  assert.equal(opt.devices.length,1);
});

test('current owner preference is checked again between email and phone',()=>{
  const {inbound,h,opt,request}=fixture();
  opt.afterMail=()=>inbound.rows.push([new Date(),'queued','queue2','digest','id2',h.state.phone,'STOP']);
  request('Call me now');
  assert.equal(opt.mailings.length,1);
  assert.equal(opt.devices.length,0);
});

test('up to three independent wakes deduplicate, consume only their own target and preserve the normal handler',()=>{
  const {h,opt}=fixture();
  h.evaluate(`scheduleAvailableNowWakeV1_("a","call me",new Date().toISOString())`);
  assert.equal(opt.triggers.length,0);
  h.evaluate(`scheduleAvailableNowWakeV1_("a","call me now",new Date().toISOString());
    scheduleAvailableNowWakeV1_("a","call me now",new Date().toISOString());
    scheduleAvailableNowWakeV1_("b","available now",new Date().toISOString());
    scheduleAvailableNowWakeV1_("c","available now",new Date().toISOString());
    scheduleAvailableNowWakeV1_("d","available now",new Date().toISOString());`);
  assert.equal(opt.triggers.length,3);
  assert.equal(opt.wait,21000);
  opt.triggers.push({getUniqueId:()=>'recurring',getHandlerFunction:()=>'processSmsInboundQueue_'});
  h.evaluate('runSmsInboundQueueV1_=id=>effects.push(id);wakeAvailableNowInboundV1_({triggerUid:"bad"})');
  assert.deepEqual(h.effects,[]);
  h.evaluate('wakeAvailableNowInboundV1_({triggerUid:"uid2"});wakeAvailableNowInboundV1_({triggerUid:"uid2"})');
  assert.deepEqual(h.effects,['b']);
  assert.equal(opt.triggers.length,3);
  h.evaluate('wakeAvailableNowInboundV1_({triggerUid:"uid1"});wakeAvailableNowInboundV1_({triggerUid:"uid3"})');
  assert.deepEqual(h.effects,['b','a','c']);
  assert.equal(opt.triggers.length,1);
  assert.equal(opt.triggers[0].getUniqueId(),'recurring');
});

test('wake cannot bypass fragment wait, another turn, an active lease, a retry or an earlier opt out',()=>{
  for (const scenario of ['ok','too soon','claimed','prior','newer','retry','different text','stale']) {
    const {h,inbound}=fixture();
    function row(id,text,phone=h.state.phone,age=25000) {
      const r=Array(18).fill('');
      Object.assign(r,{0:new Date(Date.now()-age),1:'queued',2:id,4:id,5:phone,6:text,7:past(age),8:0});
      return r;
    }
    inbound.rows.push(row('other','Another contact','2025550199'));
    if(scenario==='prior')inbound.rows.push(row('first','STOP'));
    const candidate=row('target','Call me now');
    if(scenario==='too soon')candidate[0]=new Date();
    if(scenario==='claimed')candidate[1]='processing';
    if(scenario==='retry')candidate[8]=1;
    if(scenario==='different text')candidate[6]='Call me';
    if(scenario==='stale')candidate[0]=new Date(Date.now()-121000);
    inbound.rows.push(candidate);
    if(scenario==='newer')inbound.rows.push(row('last','Email only please'));
    const claim=h.evaluate('claimSmsInboundForWakeV1_("target")');
    assert.equal(claim?.queue_id??null,scenario==='ok'?'target':null,scenario);
    assert.equal(inbound.rows[1][1],'queued');
    if(scenario==='ok')assert.equal(h.evaluate('claimSmsInboundForWakeV1_("target")'),null);
  }
});

test('an original Sheet receipt sets the latency clock independently of minute-only Tasker time',()=>{
  const {h,opt,inbound}=fixture();
  const created=new Date(Date.now()-25100);
  const row=Array(18).fill('');
  Object.assign(row,{0:created,1:'queued',2:'queue',4:'message',5:h.state.phone,6:'I can talk now',
    7:'12-13-26 17.04',8:0});
  inbound.rows.push(row);
  h.evaluate('Utilities.parseDate=()=>new Date(Date.now()-85000); runSmsInboundQueueV1_("queue")');
  assert.equal(opt.devices.length,1);
  assert.equal(opt.devices[0].queue_created_at,created.toISOString());
  assert.equal(inbound.rows[1][1],'processed');
  assert.equal(opt.pendingSheet.rows.length,2);
  assert.equal(opt.pendingSheet.rows[1][5],nowReply);
  for(const m of opt.metrics.map(s=>JSON.parse(s))) {
    assert.equal(m.handset_minute_only,true);
    assert.equal(m.handset_under_60s,null);
    assert.equal(m.handset_latency_ms,null);
    assert.equal(m.queue_under_60s,true);
    assert.ok(m.queue_latency_ms>=25100 && m.queue_latency_ms<35000);
  }
});

test('a client clock cannot manufacture queue latency and trigger capacity is reserved',()=>{
  const {h,opt}=fixture();
  opt.triggers=Array(19).fill({});
  h.evaluate('scheduleAvailableNowWakeV1_("a","call me now",new Date().toISOString())');
  assert.equal(opt.triggers.length,19);
  h.evaluate('state.last_message_id="new"; body={message_id:"new",phone:state.phone,received_at:new Date().toISOString(),queue_created_at:new Date().toISOString()}; recordAvailableNowTimingV1_(availableNowEventV1_(state,body,"Call me now"),"mail_requested")');
  assert.equal(JSON.parse(opt.metrics[0]).queue_latency_ms,null);
});
