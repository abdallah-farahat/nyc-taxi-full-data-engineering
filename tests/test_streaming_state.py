import pytest

from stream_bronze import should_process_stream


def test_complete_stream_is_skipped_for_one_shot_run():
    assert not should_process_stream(100, 100, checkpoint_ready=False, once=True)


def test_partial_stream_requires_its_checkpoint():
    with pytest.raises(RuntimeError, match="checkpoint is missing or empty"):
        should_process_stream(40, 100, checkpoint_ready=False, once=True)


def test_partial_stream_with_checkpoint_continues():
    assert should_process_stream(40, 100, checkpoint_ready=True, once=True)


def test_stream_ahead_of_kafka_fails_before_reading_again():
    with pytest.raises(RuntimeError, match="Bronze already has"):
        should_process_stream(101, 100, checkpoint_ready=True, once=True)


def test_continuous_stream_stays_active_when_caught_up():
    assert should_process_stream(100, 100, checkpoint_ready=True, once=False)
