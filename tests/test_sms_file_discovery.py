"""Exercise discovery through the offline fake workbook and sent-receipt pipeline."""
import json

import pytest

from test_sms_approved_reply_revision import chatbot  # noqa: F401


QUESTIONS = {
    "I'm handling it myself.": "Makes sense. Have you already submitted the package to the lender?",
    "We don't have an offer yet.": "Have you started working with the lender already?",
    "I've done a lot of short sales.": "Are you running into any issues with this particular lender?",
    "We're having trouble getting anywhere.": "What's been holding things up with the lender?",
    "We're waiting on approval.": "How long has the lender had the complete package?",
}
REVIEW = (
    "Hey Taylor, one thing I can help with on 100 Test Street is reviewing where things stand "
    "with the lender and identifying anything that could hold up the sale. Would a quick review be helpful?"
)


def assert_no_call(chatbot, result):
    assert chatbot.row()["call_booking_status"] not in {"call_now", "scheduled_callback"}
    assert not result.get("callback_time")


@pytest.mark.parametrize("inbound,question", QUESTIONS.items())
def test_one_exact_discovery_question(chatbot, inbound, question):
    result = chatbot.receive(inbound)
    assert result["should_reply"] and result["reply_text"] == question
    assert not result["handoff_needed"]
    assert_no_call(chatbot, result)
    chatbot.deliver(question)
    assert chatbot.row()["last_outbound_text"] == question
    # A change of topic within discovery should never start a second interview.
    other = "I'm handling it myself." if inbound != "I'm handling it myself." else "We're waiting on approval."
    later = chatbot.receive(other)
    assert later["reply_text"] not in QUESTIONS.values()
    assert_no_call(chatbot, later)


@pytest.mark.parametrize("question", list(QUESTIONS.values())[:3])
@pytest.mark.parametrize("answer", ["Yes", "No"])
def test_answer_to_fact_question_is_not_callback_consent(chatbot, question, answer):
    chatbot.deliver(question)
    result = chatbot.receive(answer)
    assert_no_call(chatbot, result)
    assert not result["should_reply"]
    if question == QUESTIONS["I've done a lot of short sales."] and answer == "Yes":
        assert result["handoff_needed"]
    else:
        assert not result["handoff_needed"]


@pytest.mark.parametrize("inbound,answer", [
    ("We're waiting on approval.", "Six weeks"),
    ("We're having trouble getting anywhere.", "The lender keeps losing our paperwork."),
])
def test_obstacle_or_duration_goes_to_owner_without_booking(chatbot, inbound, answer):
    chatbot.deliver(QUESTIONS[inbound])
    result = chatbot.receive(answer)
    assert result["handoff_needed"] and chatbot.row()["human_override"] == "TRUE"
    assert_no_call(chatbot, result)


@pytest.mark.parametrize("answer", ["Yes", "Yes, please", "That would be great", "Yes please take a look", "Sure, take a look", "Sounds good to me", "Yes, that would be helpful!", "Yes I would"])
def test_affirmative_to_review_offer_routes_review_without_call(chatbot, answer):
    chatbot.set(followup_text_sent="x", last_outbound_text=REVIEW)
    result = chatbot.receive(answer)
    assert result["handoff_needed"] and chatbot.row()["human_override"] == "TRUE"
    assert "review" in (result["handoff_type"] + result["reason"]).lower()
    assert_no_call(chatbot, result)


@pytest.mark.parametrize("message", [
    "No thanks, I'm handling it myself.",
    "I have an attorney handling the short sale.",
    "I'm handling it myself. Stop",
])
def test_decline_coverage_and_stop_take_precedence(chatbot, message):
    result = chatbot.receive(message)
    assert result["conversation_done"] and not result["handoff_needed"]
    assert result["reply_text"] not in QUESTIONS.values()
    if message.endswith("Stop"):
        assert not result["should_reply"]


def test_direct_question_overrides_discovery(chatbot):
    result = chatbot.receive("I'm handling it myself, but how much is your fee?")
    assert "5000" in result["reply_text"].replace(",", "")


def test_urgency_after_discovery_does_not_schedule_a_call(chatbot):
    chatbot.deliver(QUESTIONS["We're waiting on approval."])
    result = chatbot.receive("The auction is tomorrow at 3 pm. Can you stop it?")
    assert result["handoff_needed"]
    assert_no_call(chatbot, result)


def test_explicit_callback_after_discovery_still_books(chatbot):
    chatbot.deliver(QUESTIONS["I'm handling it myself."])
    result = chatbot.receive("Call me tomorrow at 2 PM Eastern")
    assert result["handoff_needed"]
    assert chatbot.row()["call_booking_status"] == "scheduled_callback"


def test_human_override_blocks_discovery(chatbot):
    chatbot.set(human_override="TRUE", handoff_flag="TRUE", ai_state="handoff")
    assert not chatbot.receive("We're waiting on approval.")["should_reply"]


@pytest.mark.parametrize("message", [
    "I'm handling it myself and already submitted the package",
    "I'm handling it myself, but my attorney is helping",
])
def test_no_discovery_when_package_known_or_help_present(chatbot, message):
    result = chatbot.receive(message)
    assert result["reply_text"] not in QUESTIONS.values()
    assert "?" not in result["reply_text"]
    assert_no_call(chatbot, result)


@pytest.mark.parametrize("answer", ["No, not yet", "Yes, I have", "Yes we have", "No, we have not", "Yes, the lender has it"])
def test_short_package_answers_are_only_factual(chatbot, answer):
    chatbot.deliver(QUESTIONS["I'm handling it myself."])
    result = chatbot.receive(answer)
    assert not result["should_reply"] and not result["handoff_needed"]
    assert_no_call(chatbot, result)


def test_no_after_review_is_a_decline(chatbot):
    chatbot.set(followup_text_sent="x", last_outbound_text=REVIEW)
    result = chatbot.receive("No")
    assert not result["handoff_needed"] and result["conversation_done"]
    assert_no_call(chatbot, result)


def test_previous_agent_turn_already_supplied_package_status(chatbot):
    chatbot.set(history_json=json.dumps([
        {"role": "agent", "text": "The package has already been submitted to the lender."},
    ]))
    result = chatbot.receive("I'm handling it myself.")
    assert "?" not in result["reply_text"]
    assert_no_call(chatbot, result)


@pytest.mark.parametrize("inbound", ["I'm handling it myself.", "We're waiting on approval."])
def test_closed_thread_does_not_restart_discovery(chatbot, inbound):
    chatbot.set(ai_state="done", mailshake_status="R", call_booking_status="closed_no_interest")
    result = chatbot.receive(inbound)
    assert not result["should_reply"] and not result["handoff_needed"]
    assert chatbot.row()["ai_state"] == "done"
    assert_no_call(chatbot, result)


@pytest.mark.parametrize("inbound,known", [
    ("We don't have an offer yet.", "I've spoken to the lender and submitted a package."),
    ("I've done a lot of short sales.", "The bank is unresponsive."),
    ("We're having trouble getting anywhere.", "They lost the paperwork."),
    ("We're waiting on approval.", "They have had it for six weeks."),
])
def test_no_question_if_file_detail_was_already_supplied(chatbot, inbound, known):
    chatbot.set(history_json=json.dumps([{"role": "agent", "text": known}]))
    result = chatbot.receive(inbound)
    assert not result["should_reply"]
    assert_no_call(chatbot, result)
