"""Allocation invariants and compatibility guards; no wall-clock thresholds."""
from copy import copy
from types import SimpleNamespace

import pytest

from bmslib.bms import BmsSample
from bmslib.estimators import ambient_cache
from bmslib.group import BmsGroup, GroupNotReady


@pytest.mark.parametrize('members', [0, 1, 4, 8, 16, 32])
@pytest.mark.parametrize('cells', [0, 1, 32])
def test_voltage_flatten_is_fresh_ordered_and_does_not_mutate_inputs(members, cells):
    group = BmsGroup('bank')
    names = [f'pack-{i}' for i in range(members)]
    group.bms_names = names
    original = {name: [3300 + i * cells + j for j in range(cells)]
                for i, name in enumerate(names)}
    # Arrival and insertion order must not define cell indices.
    for name in reversed(names):
        group.update_voltages(SimpleNamespace(name=name), original[name])
    expected = [v for name in names for v in original[name]]
    first = group.fetch_voltages()
    second = group.fetch_voltages()
    assert first == second == expected
    assert first is not second
    first.append(-1)
    assert group.fetch_voltages() == expected
    if names:
        original[names[0]].append(-2)
        assert group.fetch_voltages() == expected
    assert len(group.bms_names) == members


def test_voltage_flatten_preserves_duplicate_members_and_error_contract():
    group = BmsGroup('bank')
    group.bms_names = ['b', 'a', 'b']
    group.voltages = {'a': [1, 2], 'b': [3]}
    assert group.fetch_voltages() == [3, 1, 2, 3]
    group.bms_names.append('missing')
    with pytest.raises(GroupNotReady) as caught:
        group.fetch_voltages()
    assert str(caught.value) == "'missing'"
    assert isinstance(caught.value.__context__, KeyError)
    group.voltages['missing'] = []
    assert group.fetch_voltages() == [3, 1, 2, 3]


def test_ambient_channel_allocated_once_and_reused_between_callbacks(monkeypatch):
    created = []
    original_class = ambient_cache._Channel
    def new_channel():
        channel = original_class()
        created.append(channel)
        return channel
    monkeypatch.setattr(ambient_cache, '_Channel', new_channel)
    now = SimpleNamespace(value=1000.0)
    monkeypatch.setattr(ambient_cache, 'time', SimpleNamespace(time=lambda: now.value))
    cache = ambient_cache.AmbientCache(max_age_s=10)
    first = cache.topic_callback('room')
    other_callback = cache.topic_callback('room')
    outdoor = cache.topic_callback('outdoor')
    first('invalid')
    assert not created
    first('18.5')
    room = cache._channels['room']
    now.value += 5
    other_callback('{"state":"19.5"}')
    outdoor(b'10.0')
    for _ in range(20):
        first('20.0')
        outdoor('11.0')
    assert len(created) == 2
    assert cache._channels['room'] is room is created[0]
    assert room.last_t == 1005.0
    assert cache.get('room', now=1015.0) == 20.0
    assert cache.get('room', now=1015.001) is None
    assert cache.get('outdoor', now=1005) == 11.0
    assert cache.get('absent') is None
    first('nan')
    assert room.last_value == 20.0


def test_ambient_shared_callback_updates_remain_thread_safe():
    from concurrent.futures import ThreadPoolExecutor
    cache = ambient_cache.AmbientCache()
    callbacks = [cache.topic_callback('room') for _ in range(4)]
    def update(callback):
        for _ in range(10):
            callback('21.0')
    with ThreadPoolExecutor(max_workers=4) as workers:
        list(workers.map(update, callbacks))
    assert list(cache._channels) == ['room']
    assert cache.get('room') == 21.0


def test_sample_dynamic_attributes_and_values_shallow_dict_contract():
    extra, desc, temperatures = {'vendor': [1]}, {'vendor': {'unit': 'V'}}, [20.0]
    sample = BmsSample(12.5, 2.0, soc=50.0, temperatures=temperatures,
                       timestamp=1000.0, extra_values=extra, extra_desc=desc)
    sample.extension = {'state': 'custom'}
    sample.num_samples = 7
    values = sample.values()
    assert values['extension'] is sample.extension
    assert values['extra_values'] is extra
    assert values['extra_desc'] is desc
    assert values['temperatures'] is temperatures
    assert values['_power'] is sample._power
    assert values['power'] == 25.0
    assert 'soc_reported' not in values
    values['voltage'] = 999
    assert sample.voltage == 12.5
    scaled = sample.multiply_current(-1)
    assert type(scaled) is BmsSample
    assert scaled.extension is sample.extension
    assert scaled.temperatures is temperatures
    assert scaled.extra_values is extra and scaled.extra_desc is desc
    assert scaled.current == -2.0 and scaled.power == -25.0
    assert sample.current == 2.0 and sample.power == 25.0
    assert scaled.num_samples == sample.num_samples == 7
    assert copy(sample).__dict__ == sample.__dict__


def test_group_update_keeps_shallow_sample_snapshot():
    group = BmsGroup('bank')
    group.bms_names = ['pack']
    sample = BmsSample(12.5, 2, timestamp=1000)
    sample.extension = {'custom': True}
    group.update(SimpleNamespace(name='pack'), sample)
    stored = group.samples['pack']
    sample.current = 3
    assert stored is not sample
    assert stored.current == 2
    assert stored.extension is sample.extension
