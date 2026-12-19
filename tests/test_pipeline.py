from datetime import UTC, datetime
from unittest.mock import Mock

import pytest
from pydantic import ValidationError

from minibank.categorization import build_model, categorize, fraud_score
from minibank.enrichment import Transaction, dlq_record, enrich, process_batch
from minibank.generator import make_records
from minibank.operations import drift, replay
from minibank.runtime import encode


def test_replay_rejects_directory_before_contacting_kafka(tmp_path):
    with pytest.raises(ValueError, match="is a directory. Pass a JSON file"):
        replay(0, 0, tmp_path)


def test_synthetic_stream_enrichment_masks_card_and_normalizes_persian():
    records = list(make_records(8, 0, 0, 0, 0, 8, 42, "test"))
    assert len(records) == 8
    assert {record.key for record in records} == {"acct-001"}
    assert len({record.value["card_pan"] for record in records}) == 1
    original = records[0].value
    event = Transaction.model_validate(original)
    pointer = {"topic": "transactions", "partition": 0, "offset": 1}
    enriched = enrich(event, pointer, b"test")
    assert original["card_pan"] not in str(enriched)
    assert enriched["pan_last4"] == original["card_pan"][-4:]
    assert enriched["merchant_name"] == "کافه یاس"
    assert enriched["category"] == "dining"
    assert enriched["category_source"] == "model"
    assert enriched["source_pos"] == pointer
    assert dlq_record(pointer, "invalid_schema")["source_pos"] == pointer


def test_invalid_input_and_currency_are_rejected():
    record = next(make_records(1, 0, 0, 0, 0, 1, None, "test", datetime.now(UTC)))
    with pytest.raises(ValidationError):
        Transaction.model_validate({**record.value, "currency": "US", "amount": "NaN"})


def test_model_holdout_rule_precedence_and_synthetic_drift():
    reporting = build_model()["metrics"]
    assert reporting["holdout_rows"] == 50
    assert reporting["macro_f1"] > 0.9
    assert categorize("cafe garden", "5411")[:2] == ("groceries", "rule")
    assert fraud_score("10000") > fraud_score("100")
    assert drift(24, 0.25, simulate_shift=True)["drift"]


def test_enrichment_logs_and_dead_letters_exclude_raw_card_numbers(capsys):
    record = next(make_records(1, 0, 0, 0, 0, 1, 42, "redaction"))
    assert isinstance(record.value, dict)
    raw = record.value

    def kafka_message(value, offset):
        message = Mock()
        message.topic.return_value = "transactions"
        message.partition.return_value = 0
        message.offset.return_value = offset
        message.key.return_value = record.key.encode()
        message.value.return_value = encode(value)
        message.error.return_value = None
        return message

    writer = Mock()
    writer.flush.return_value = 0
    messages = [kafka_message(raw, 0), kafka_message(raw, 1),
                kafka_message({**raw, "currency": "invalid"}, 2)]
    state = {}
    process_batch(Mock(), writer, messages, state, b"synthetic-key")
    payloads = [call.kwargs["value"].decode() for call in writer.produce.call_args_list]
    assert len(payloads) == 3  # One enriched message, one state update, one dead letter.
    assert all(raw["card_pan"] not in payload for payload in payloads)
    output = capsys.readouterr().out
    assert raw["card_pan"] not in output
    assert '"trace_id": "transactions:0:0"' in output
    writer.commit_transaction.assert_called_once()
