"""Each fault does what it says, and the checks catch it without flagging clean days."""

import time

import numpy as np
import pytest

from chaosml import chaos, checks, data as D, model as M
from chaosml.config import lake


@pytest.fixture(scope="module")
def champion():
    return M.train(D.days_between("2011-01-01", "2011-02-28"))


def test_fault_choice_is_reproducible_and_follows_rate():
    days = D.all_days()[59:459]
    picks = [chaos.choose_fault(d, 0.5) for d in days]
    assert picks == [chaos.choose_fault(d, 0.5) for d in days]
    share = np.mean([p != "none" for p in picks])
    assert 0.4 < share < 0.6
    assert {p for p in picks if p != "none"} == set(chaos.RANDOM_FAULTS)
    assert all(chaos.choose_fault(d, 0.0) == "none" for d in days[:50])


@pytest.mark.parametrize("fault,failed_check", [
    ("schema_change", "schema"),
    ("corrupted_values", "values"),
    ("stuck_sensor", "stuck_sensor"),
    ("label_shift", "labels"),
])
def test_each_data_fault_is_caught_by_its_check(champion, fault, failed_check):
    for date in ["2011-03-11", "2011-07-04", "2012-01-17", "2012-06-21"]:
        bad = chaos.corrupt_batch(D.day(date), fault, seed=1)
        failed, problems, _ = checks.validate(bad, champion)
        assert failed == failed_check, (date, problems)


def test_real_data_errors_in_the_dataset_are_caught():
    """The public dataset has 4 days with frozen sensors; the check flags exactly those."""
    flagged = [d for d in D.all_days() if checks.check_stuck_sensors(D.day(d))]
    assert flagged == sorted(checks.KNOWN_REAL_DATA_ERRORS)


def test_clean_days_pass_every_check():
    """No false alarms on real data: a sample of clean days across both years."""
    days = D.all_days()
    false_alarms = []
    for i in range(70, len(days), 10):
        if days[i] in checks.KNOWN_REAL_DATA_ERRORS:
            continue
        model = M.train(D.load()[D.load()["dteday"].isin(days[i - 28:i])])
        failed, problems, _ = checks.validate(D.day(days[i]), model)
        if failed:
            false_alarms.append((days[i], problems))
    assert false_alarms == []


def test_source_outage_then_recovery():
    source = lake("defended") / "source"
    chaos.publish(source, "2011-03-15", "source_outage")
    for _ in range(2):
        with pytest.raises(ConnectionError):
            chaos.fetch(source, "2011-03-15")
    assert len(chaos.fetch(source, "2011-03-15")) == len(D.day("2011-03-15"))


def test_late_and_missing_batches():
    source = lake("defended") / "source"
    chaos.publish(source, "2011-03-16", "late_arrival")
    assert not chaos.is_available(source, "2011-03-16")
    with pytest.raises(FileNotFoundError):
        chaos.fetch(source, "2011-03-16")
    chaos.publish(source, "2011-03-17", "missing_batch")
    assert not chaos.is_available(source, "2011-03-17")
    chaos.publish(source, "2011-03-18", "none")
    assert chaos.is_available(source, "2011-03-18")


def test_training_bug_makes_a_much_worse_model():
    train = D.days_between("2011-02-01", "2011-02-28")
    test = D.day("2011-03-01")
    assert M.wape(M.train(train, shuffle_target=True), test) > 2 * M.wape(M.train(train), test)
