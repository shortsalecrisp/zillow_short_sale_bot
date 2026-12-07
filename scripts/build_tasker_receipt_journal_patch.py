#!/usr/bin/env python3
"""Stage an in-place dispatcher patch from a hash-pinned current export.

This never uploads, imports, enables a profile, or contacts the phone.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import xml.etree.ElementTree as ET

from build_tasker_v10_restore import (
    API_URL, TOKEN_PLACEHOLDER, _int, _str, end_if, http_post, if_action,
    new_task, replace_task, send_sms, stop_if, variable_set, url_encode,
)

RUNTIME = Path(__file__).resolve().parents[1] / "tasker/receipt_journal_v18.js"
PRIVATE_BASE = "/data/user/0/net.dinglisch.android.taskerm/files/crisp_sms_receipts_v18"
BASELINES = {
    "V16 SMS Outbox Dispatcher": ("TASKER_RESTORE_V16_CANONICAL_FRESH_FULL.template.xml", "164", False),
    "V17 SMS Outbox Dispatcher": ("TASKER_RESTORE_V17_REDUNDANT_INBOUND_RECOVERY_FULL.template.xml", "174", True),
    "SMS Outbox Dispatcher": ("TASKER_RESTORE_V12R6_DUAL_LANE_QUEUE_FULL.template.xml", "30", False),
}
RESET = "var err = 0; var errmsg = ''; var http_response_code = 0; var http_data = ''; var journal_http_started = Date.now();"
BRIDGE = r"""
var journal_ready = 'false';
var journal_has_receipt = 'false';
var journal_has_diagnostics = 'false';
var journal_claim_ok = 'false';
var journal_authorization_ok = 'false';
var journal_send_ok = 'false';
var journal_claim = typeof journal_claim === 'string' ? journal_claim : '';
var journal_receipt = typeof journal_receipt === 'string' ? journal_receipt : '';
var journal_receipt_body = '';
var journal_diagnostic_body = '';
var journal_diagnostic_ids = typeof journal_diagnostic_ids === 'string' ? journal_diagnostic_ids : '[]';
try {
  var journal_api = new CrispReceiptJournalV18.Journal({
    read: function (slot) { try { var v = readFile(PRIVATE_BASE + '.' + slot + '.json'); return typeof v === 'string' ? v : ''; } catch (_) { return ''; } },
    write: function (slot, raw) { return writeFile(PRIVATE_BASE + '.' + slot + '.json', raw, false); },
    now: function () { return Date.now(); },
    initialized: function () { return global('SMSJOURNAL_INITIALIZED') === '18'; },
    markInitialized: function () { setGlobal('SMSJOURNAL_INITIALIZED', '18'); },
    busy: function () { return global('SMSOUT_BUSY') === '1'; },
    clearBusyIfMatches: function (c) {
      if (global('SMSOUT_REQUEST') === c.request_id && global('SMSOUT_MESSAGE') === c.message_id &&
          global('SMSOUT_LEASE') === c.lease_token) setGlobal('SMSOUT_BUSY', '0');
    }
  });
  var journal_result = {
    status: typeof http_response_code === 'undefined' ? 0 : Number(http_response_code) || 0,
    body: typeof http_data === 'undefined' ? '' : String(http_data),
    error: typeof err === 'undefined' || /^%/.test(String(err)) ? 0 : Number(err) || (err ? 1 : 0),
    errorText: typeof errmsg === 'undefined' ? '' : String(errmsg),
    elapsed: typeof journal_http_started === 'undefined' ? 0 : Date.now() - Number(journal_http_started)
  };
  function journal_form(fields) {
    fields.token = token;
    return Object.keys(fields).map(function (k) { return encodeURIComponent(k) + '=' + encodeURIComponent(String(fields[k])); }).join('&');
  }
  MODE_CODE
  setGlobal('SMSJOURNAL_STATUS', 'ready-v18');
} catch (journal_error) {
  setGlobal('SMSJOURNAL_STATUS', 'blocked:' + String(journal_error.message || 'journal_error').replace(/[^a-z_]/gi, '').slice(0, 80));
}
"""

MODES = {
    "initialize": "journal_api.initialize(); journal_ready = 'true';",
    "ready": "journal_ready = journal_api.ready() ? 'true' : 'false';",
    "receipt": """var journal_next = journal_api.nextReceipt();
      if (journal_next) { journal_receipt = JSON.stringify(journal_next);
        journal_receipt_body = journal_form(journal_next); journal_has_receipt = 'true'; }""",
    "receipt_result": "journal_api.receiptResult(JSON.parse(journal_receipt), journal_result);",
    "diagnostics": """var journal_events = journal_api.diagnostics();
      if (journal_events.length) {
        journal_diagnostic_ids = JSON.stringify(journal_events.map(function (d) { return d.event_id; }));
        journal_diagnostic_body = journal_form({action:'tasker_heartbeat', transport_version:'18',
          transport_diagnostic_schema:'receipt-journal-v18', transport_diagnostics:JSON.stringify(journal_events)});
        journal_has_diagnostics = 'true';
      }""",
    "diagnostics_result": "journal_api.diagnosticsResult(JSON.parse(journal_diagnostic_ids), journal_result);",
    "claim": """var journal_response;
      try { journal_response = JSON.parse(journal_result.body); }
      catch (_) { journal_result.errorText = 'malformed JSON response'; journal_api.transportResult('claim_http', journal_result); throw new Error('claim_http_invalid'); }
      if (journal_result.error || journal_result.status < 200 || journal_result.status >= 300 || journal_response.ok !== true) {
        journal_api.transportResult('claim_http', journal_result); throw new Error('claim_http_failed');
      }
      if (journal_response.ok === true && journal_response.should_send_text === 'true') {
        var journal_bound = { request_id:journal_response.request_id, message_id:journal_response.message_id,
          phone:journal_response.phone, reply_text:journal_response.reply_text,
          lease_token:journal_response.lease_token, pending_row:journal_response.pending_row };
        journal_api.bind(journal_bound, journal_result);
        journal_claim = JSON.stringify(journal_bound);
        setGlobal('SMSOUT_REQUEST', journal_bound.request_id); setGlobal('SMSOUT_MESSAGE', journal_bound.message_id);
        setGlobal('SMSOUT_PHONE', journal_bound.phone); setGlobal('SMSOUT_REPLY', journal_bound.reply_text);
        setGlobal('SMSOUT_LEASE', journal_bound.lease_token);
        journal_claim_ok = 'true';
      }""",
    "authorization_requested": "journal_api.authorizationRequested(JSON.parse(journal_claim)); journal_authorization_ok = 'true';",
    "authorization_result": "journal_authorization_ok = journal_api.authorizationResult(JSON.parse(journal_claim), journal_result) ? 'true' : 'false';",
    "before_send": "journal_api.beforeSend(JSON.parse(journal_claim)); journal_send_ok = 'true';",
    "send_result": "journal_api.sendResult(JSON.parse(journal_claim), journal_result);",
}


def js_action(code: str, label: str) -> ET.Element:
    action = ET.Element("Action", {"ve": "7"})
    ET.SubElement(action, "code").text = "129"
    _str(action, "arg0", code)
    _str(action, "arg1", "")
    _int(action, "arg2", 1)
    _int(action, "arg3", 45)
    ET.SubElement(action, "label").text = label
    return action


def bridge(mode: str) -> ET.Element:
    code = RUNTIME.read_text() + "\nvar PRIVATE_BASE = " + json.dumps(PRIVATE_BASE) + ";\n"
    code += BRIDGE.replace("MODE_CODE", MODES[mode])
    return js_action(code, "Receipt journal v18: " + mode)


def logged_http(body: str) -> list[ET.Element]:
    action = http_post(body, timeout=30)
    ET.SubElement(action, "onError").text = "1"
    return [js_action(RESET, "Clear stale HTTP/error variables"), action]


def flush_receipt() -> list[ET.Element]:
    return [bridge("receipt"), if_action("%journal_has_receipt", "true"),
            *logged_http("%journal_receipt_body"), bridge("receipt_result"), end_if()]


def dispatcher(token: str, claim_body: str, started_body: str, snapshot_setup: list[ET.Element]) -> list[ET.Element]:
    sms = send_sms("%SMSOUT_PHONE", "%SMSOUT_REPLY", wait_for_result=False)
    ET.SubElement(sms, "onError").text = "1"
    actions = [variable_set("%api_url", API_URL), variable_set("%token", token),
               url_encode("%token", "%transport_token"), *flush_receipt(),
               bridge("diagnostics"), if_action("%journal_has_diagnostics", "true"),
               *logged_http("%journal_diagnostic_body"), bridge("diagnostics_result"), end_if(),
               bridge("ready"), if_action("%journal_ready", "true"),
               if_action("%SMSOUT_BUSY", "1"),
               variable_set("%busy_age", "%TIMEMS-%SMSOUT_STARTED", do_maths=True),
               stop_if("%busy_age", "600000", op=6), variable_set("%SMSOUT_BUSY", "0"), end_if(),
               *snapshot_setup, *logged_http(claim_body), bridge("claim"), if_action("%journal_claim_ok", "true"),
               variable_set("%SMSOUT_STARTED", "%TIMEMS"), variable_set("%SMSOUT_BUSY", "1")]
    for source, dest in (("REQUEST", "request_id"), ("MESSAGE", "message_id"), ("PHONE", "phone"),
                         ("REPLY", "reply_text"), ("LEASE", "lease_token")):
        actions.append(url_encode("%SMSOUT_" + source, "%transport_" + dest))
    actions += [bridge("authorization_requested"), if_action("%journal_authorization_ok", "true"),
                *logged_http(started_body), bridge("authorization_result"),
                if_action("%journal_authorization_ok", "true"), bridge("before_send"),
                if_action("%journal_send_ok", "true"), js_action(RESET, "Clear stale Send SMS error"),
                sms, bridge("send_result"), *flush_receipt(), end_if(), end_if(), end_if(), end_if(), end_if()]
    return actions


def build_patch(source: Path, destination: Path, expected_sha256: str) -> dict:
    raw = source.read_bytes()
    if hashlib.sha256(raw).hexdigest() != expected_sha256:
        raise ValueError("Current phone export fingerprint changed")
    tree = ET.ElementTree(ET.fromstring(raw))
    root = tree.getroot()
    targets = [t for t in root.findall("Task") if t.findtext("nme") in BASELINES]
    if len(targets) != 1:
        raise ValueError("Expected one reviewed dispatcher; do not retarget or overwrite unknown tasks")
    task = targets[0]
    template, baseline_id, has_snapshot = BASELINES[task.findtext("nme")]
    baseline = ET.parse(RUNTIME.parent / template).getroot()
    baseline_task = next(t for t in baseline.findall("Task") if t.findtext("id") == baseline_id)
    task_actions = task.findall("Action")
    if len(task_actions) != len(baseline_task.findall("Action")) or task.findtext("rty") != "0":
        raise ValueError("Dispatcher differs from reviewed baseline; inspect current export before patching")
    def signature(element):
        text = element.text if element.text and element.text.strip() else None
        return (element.tag, tuple(sorted(element.attrib.items())), text,
                tuple(signature(child) for child in element))

    def normalized_actions(target):
        actions = []
        for original in target.findall("Action"):
            action = ET.fromstring(ET.tostring(original))
            if action.findtext("code") == "547" and action.findtext("Str[@sr='arg0']") == "%token":
                action.find("Str[@sr='arg1']").text = TOKEN_PLACEHOLDER
            actions.append(signature(action))
        return actions

    if normalized_actions(task) != normalized_actions(baseline_task):
        raise ValueError("Dispatcher actions differ from reviewed baseline; preserve custom phone logic")
    bodies = [a.findtext("Str[@sr='arg5']", "") for a in task.findall("Action") if a.findtext("code") == "339"]
    claim = [b for b in bodies if "action=claim_pending_send" in b]
    started = [b for b in bodies if "action=send_started" in b]
    if (len(claim) != 3 or len(set(claim)) != 1 or len(started) != 3 or len(set(started)) != 1
            or ("snapshot_" in claim[0]) != has_snapshot):
        raise ValueError("Unknown dispatcher protocol; preserve it for explicit review")
    if not all(part in started[0] for part in ("request_id=", "message_id=", "phone=", "reply_text=", "lease_token=")):
        raise ValueError("Original exact-lease identity missing")
    if any(t.findtext("nme") == "Initialize SMS Receipt Journal V18" for t in root.findall("Task")):
        raise ValueError("Journal update already present")
    tokens = [a.findtext("Str[@sr='arg1']") for a in task.findall("Action")
              if a.findtext("code") == "547" and a.findtext("Str[@sr='arg0']") == "%token"]
    if len(tokens) != 1 or not tokens[0]:
        raise ValueError("Dispatcher credential binding is not unique")
    token = tokens[0]
    task_id = task.findtext("id")
    projects = [p for p in root.findall("Project") if task_id in (p.findtext("tids") or "").split(",")]
    if len(projects) != 1:
        raise ValueError("Dispatcher project binding is not unique")
    # Copy V17's exact snapshot capture and encoding actions from the already
    # signature-verified dispatcher. The claim still checks the latest inbound.
    snapshot_setup = task_actions[8:16] if has_snapshot else []
    replace_task(task, dispatcher(token, claim[0], started[0], snapshot_setup), collision=0, stay_awake=False)
    next_id = max(int(t.findtext("id")) for t in root.findall("Task")) + 1
    initializer = new_task(next_id, "Initialize SMS Receipt Journal V18", [bridge("initialize")])
    root.append(initializer)
    projects[0].find("tids").text += "," + str(next_id)
    ET.indent(task, space="  ", level=1)
    ET.indent(initializer, space="  ", level=1)
    initializer.tail = "\n"
    with destination.open("xb") as out:
        tree.write(out, encoding="utf-8", xml_declaration=True)
    destination.chmod(0o600)
    return {"source_sha256": expected_sha256, "dispatcher_id": task_id, "initializer_id": next_id,
            "output_sha256": hashlib.sha256(destination.read_bytes()).hexdigest(),
            "runtime_sha256": hashlib.sha256(RUNTIME.read_bytes()).hexdigest(),
            "status": "staged_not_imported_or_android_verified"}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--expected-sha256", required=True)
    args = parser.parse_args()
    print(json.dumps(build_patch(args.source, args.output, args.expected_sha256)))
