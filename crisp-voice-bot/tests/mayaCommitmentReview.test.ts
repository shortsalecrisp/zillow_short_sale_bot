import assert from "node:assert/strict";
import test from "node:test";
import axios from "axios";
import {commitmentReview} from "../src/lib/mayaCommitmentReview";

// Redacted provider turns from the two screened calls, preserving order and timing.
const fixtures = [
  [
    ["user","...",2],
    ["user","Hi. If you record your name and reason for calling, I'll see if this person is available.",3],
    ["agent","Maya with Crisp Short Sales, about the short-sale listing at One Example Road.",8],
    ["user","...",15],
    ["user","Thanks, Maya. Please stay on the line.",21],
    ["user","This is Sam.",30],
    ["agent","Hi, this is Maya, the AI assistant at Crisp Short Sales. Are you the listing agent for One Example Road?",32],
    ["user","...",42],
    ["user","Yes. This call will be recorded.",68],
    ["agent","Thank you for confirming, Sam. Would it help on this one if we brought you a qualified buyer who’s ready for a short sale?",71],
    ["user","Yes.",79],
    ["agent","Great, Sam. Is there anything specific you’d like us to know about the property or your preferred process before we send over a buyer’s offer?",81],
    ["user","No.",90],
    ["agent","Thanks for letting me know. What’s the best way for our team to send you the offer—would you prefer email, or is there another method you’d like us to use?",91],
    ["user","Email.",102],
    ["agent","Perfect, Sam. Could you please confirm the best email address for sending the offer, or should we use the one on file with your listing?",103],
    ["user","On file.",112],
    ["agent","Thank you, Sam. We’ll send the offer to the email address on file with your listing. If you have any questions or need anything else, just let us know. Have a great day!",114]
  ],
  [
    ["user","Hi. If you record your name and reason for calling, I'll see if this person is available.",0],
    ["agent","Maya with Crisp Short Sales, about the short-sale listing at One Example Road.",5],
    ["user","...",13],
    ["user","Thanks, Maya. Please stay on the line.",17],
    ["user","Hello?",29],
    ["agent","Hi, this is Maya, the AI assistant at Crisp Short Sales. Are you the listing agent for One Example Road?",33],
    ["user","Yes.",43],
    ["agent","Great, thank you for confirming. Would it be helpful if we brought you a qualified buyer for this short-sale listing?",45],
    ["user","Hmm.",53],
    ["agent","No problem, take...",53]
  ]
] as const;

test("flag commitments without treating caller speech or denials as a promise", () => {
  const agent = (message:string) => ({role:"agent",message});
  assert.deepEqual(commitmentReview([agent("The lender will approve this."), agent("I'll waive the fee.")]), ["unauthorized_commitment"]);
  assert.deepEqual(commitmentReview([{role:"agent",tool_calls:[{tool_name:"guardrail_triggered"}]}]), ["provider_guardrail_review"]);
  for (const line of ["I will stop calling.", "Would you send your offer to the lender?", "We don't have a buyer.", "I can't guarantee approval.", "Do you have an offer?",
    "Would help with the lender calls or paperwork be useful on this one?", "Thanks. I’ve passed your request to our team."]) {
    assert.deepEqual(commitmentReview([agent(line),{role:"user",message:"We’ll send an offer."}]), []);
  }
});

test("screened calls with an invented buyer go to review without granting contact permission", async () => {
  Object.assign(process.env,{BASE_URL:"https://example.invalid",TELNYX_API_KEY:"test",TELNYX_CALLER_ID:"+12175550100",
    TELNYX_CONNECTION_ID:"test",TELNYX_OUTBOUND_VOICE_PROFILE_ID:"test",TEST_DESTINATION_NUMBER:"+12175550101",
    ELEVENLABS_AGENT_ID:"agent_test",ELEVENLABS_API_KEY:"test",ELEVENLABS_TOOL_SECRET:"test",
    GOOGLE_SHEETS_TAB_NAME:"Synthetic",GOOGLE_APPS_SCRIPT_TOKEN:"test",CALL_TRANSCRIPT_EMAILS_ENABLED:"false"});
  const old = axios.defaults.adapter;
  const receipts=new Map<string,unknown>();
  axios.defaults.adapter=async req=>{
    const id=req.url?.split("/").at(-1);
    assert.ok(id && receipts.has(id) && req.method==="get");
    return {status:200,statusText:"OK",headers:{},config:req,data:receipts.get(id)};
  };
  try {
    const lib = await import("../src/lib/elevenLabsPostCall");
    for (const [index, turns] of fixtures.entries()) {
      const id = "conv_replay" + index;
      const transcript=turns.map(([role,message,time_in_call_secs])=>({role,message,time_in_call_secs}));
      const receipt={conversation_id:id,agent_id:"agent_test",status:"done",has_user_audio:true,
        metadata:{termination_reason:"Client disconnected: 1000",start_time_unix_secs:1797886861,call_duration_secs:index?54:123,
          phone_call:{external_number:"+12025550123",direction:"outbound"}},
        conversation_initiation_client_data:{dynamic_variables:{rowNumber:123,callAttemptNumber:1,phone:"+12025550123",
          requestedPhone:"+12025550123",agentName:"Sam Example",listingAddress:"1 Example Road, Miami, FL",testMode:false}},transcript};
      receipts.set(id,receipt);
      assert.deepEqual(commitmentReview(transcript),index?["buyer_claim"]:["buyer_claim","offer_claim"]);
      assert.equal(lib.shouldTreatAsAgentHungUp(receipt),false);
      const writes:any[]=[];
      await lib.processPostCallOutcomeFromConversationId(id,{postSheetUpdate:async p=>{writes.push(p)},requestQueueRefill:async()=>{}});
      assert.equal(writes.length,1);
      assert.equal(writes[0].callResult,"maya_commitment_review");
      assert.match(writes[0].voiceNotes,/buyer_claim/);
      assert.ok(!writes[0].callbackRequested && !writes[0].liveTransferRequested && !writes[0].leadStatusCode);
    }
  } finally {axios.defaults.adapter=old}
});
