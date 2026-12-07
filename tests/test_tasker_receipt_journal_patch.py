import hashlib
from pathlib import Path
import sys
import xml.etree.ElementTree as ET

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
from build_tasker_receipt_journal_patch import build_patch  # noqa: E402

SOURCE = ROOT / "tasker/TASKER_RESTORE_V16_CANONICAL_FRESH_FULL.template.xml"


def build(tmp_path):
    destination = tmp_path / "staged.xml"
    manifest = build_patch(SOURCE, destination, hashlib.sha256(SOURCE.read_bytes()).hexdigest())
    return ET.parse(destination).getroot(), manifest


def test_patch_preserves_all_profiles_timers_and_unrelated_tasks(tmp_path):
    before = ET.parse(SOURCE).getroot()
    after, manifest = build(tmp_path)
    assert manifest["status"] == "staged_not_imported_or_android_verified"
    assert [ET.tostring(p) for p in before.findall("Profile")] == [ET.tostring(p) for p in after.findall("Profile")]
    tasks = {t.findtext("id"): t for t in after.findall("Task")}
    for task in before.findall("Task"):
        if task.findtext("id") != "164":
            assert ET.tostring(task) == ET.tostring(tasks[task.findtext("id")])
    assert tasks["164"].findtext("rty") == "0"
    assert len(after.findall("Profile")) == len(before.findall("Profile"))


def test_only_one_guarded_sms_action_exists_and_errors_are_captured(tmp_path):
    after, _ = build(tmp_path)
    task = next(t for t in after.findall("Task") if t.findtext("id") == "164")
    actions = task.findall("Action")
    sms = [i for i, a in enumerate(actions) if a.findtext("code") == "41"]
    assert len(sms) == 1
    index = sms[0]
    assert actions[index].findtext("onError") == "1"
    assert "Clear stale Send SMS error" == actions[index - 1].findtext("label")
    assert actions[index - 2].findtext("ConditionList/Condition/lhs") == "%journal_send_ok"
    assert actions[index - 3].findtext("label") == "Receipt journal v18: before_send"
    assert actions[index + 1].findtext("label") == "Receipt journal v18: send_result"
    for action in actions:
        if action.findtext("code") == "339":
            assert action.find("Int[@sr='arg8']").get("val") == "30"
            assert action.findtext("onError") == "1"


def test_receipt_retry_precedes_busy_guard_and_never_repeats_authorization(tmp_path):
    after, _ = build(tmp_path)
    task = next(t for t in after.findall("Task") if t.findtext("id") == "164")
    actions = task.findall("Action")
    bodies = [a.findtext("Str[@sr='arg5']") for a in actions if a.findtext("code") == "339"]
    assert sum("action=claim_pending_send" in body for body in bodies) == 1
    assert sum("action=send_started" in body for body in bodies) == 1
    assert sum(body == "%journal_receipt_body" for body in bodies) == 2
    assert bodies[0] == "%journal_receipt_body"
    assert not any("sms_send_failed" in body or "recover_uncertain_send" in body for body in bodies)
    labels = [a.findtext("label") for a in actions]
    assert labels.index("Receipt journal v18: receipt") < next(i for i, a in enumerate(actions)
        if a.findtext("ConditionList/Condition/lhs") == "%SMSOUT_BUSY")


def test_initializer_is_manual_only_and_does_not_enable_or_send(tmp_path):
    after, manifest = build(tmp_path)
    initializer = next(t for t in after.findall("Task") if t.findtext("id") == str(manifest["initializer_id"]))
    assert all(p.findtext("mid0") != str(manifest["initializer_id"]) for p in after.findall("Profile"))
    assert len(initializer.findall("Action")) == 1
    assert initializer.findtext("Action/code") == "129"
    assert "journal_api.initialize()" in initializer.findtext("Action/Str[@sr='arg0']")


def test_fingerprint_mismatch_and_repeated_output_fail_closed(tmp_path):
    with pytest.raises(ValueError, match="fingerprint"):
        build_patch(SOURCE, tmp_path / "never.xml", "0" * 64)
    assert not (tmp_path / "never.xml").exists()
    destination = tmp_path / "once.xml"
    digest = hashlib.sha256(SOURCE.read_bytes()).hexdigest()
    build_patch(SOURCE, destination, digest)
    with pytest.raises(FileExistsError):
        build_patch(SOURCE, destination, digest)


def test_unknown_phone_dispatcher_is_not_silently_overwritten(tmp_path):
    unknown = tmp_path / "unknown.xml"
    unknown.write_text(SOURCE.read_text().replace("V16 SMS Outbox Dispatcher", "Changed Dispatcher"))
    with pytest.raises(ValueError, match="Expected one reviewed dispatcher"):
        build_patch(unknown, tmp_path / "never.xml", hashlib.sha256(unknown.read_bytes()).hexdigest())


def test_same_length_custom_dispatcher_is_preserved(tmp_path):
    changed = tmp_path / "changed.xml"
    changed.write_text(SOURCE.read_text().replace("%busy_age</Str>", "%custom_busy_age</Str>"))
    with pytest.raises(ValueError, match="actions differ"):
        build_patch(changed, tmp_path / "never.xml", hashlib.sha256(changed.read_bytes()).hexdigest())


@pytest.mark.parametrize("template,task_id", [
    ("TASKER_RESTORE_V12R6_DUAL_LANE_QUEUE_FULL.template.xml", "30"),
    ("TASKER_RESTORE_V17_REDUNDANT_INBOUND_RECOVERY_FULL.template.xml", "174"),
])
def test_reviewed_variant_preserves_worker_claim_protocol_and_inbound_tasks(tmp_path, template, task_id):
    source = SOURCE.parent / template
    destination = tmp_path / "staged.xml"
    build_patch(source, destination, hashlib.sha256(source.read_bytes()).hexdigest())
    before, after = (ET.parse(doc).getroot() for doc in (source, destination))
    assert [ET.tostring(p) for p in before.findall("Profile")] == [ET.tostring(p) for p in after.findall("Profile")]
    old, new = (doc.find(f"Task[id='{task_id}']").findall("Action") for doc in (before, after))
    old_claim = next(a.findtext("Str[@sr='arg5']") for a in old
                     if "action=claim_pending_send" in a.findtext("Str[@sr='arg5']", ""))
    claim_index = next(i for i, a in enumerate(new) if a.findtext("Str[@sr='arg5']") == old_claim)
    assert sum(a.findtext("code") == "41" for a in new) == 1
    if "snapshot_" in old_claim:
        assert list(a.findtext("Str[@sr='arg0']") for a in new[claim_index - 9:claim_index - 1]) == [
            a.findtext("Str[@sr='arg0']") for a in old[8:16]]
    for task in before.findall("Task"):
        if task.findtext("id") != task_id:
            assert ET.tostring(task) == ET.tostring(after.find(f"Task[id='{task.findtext('id')}']"))
