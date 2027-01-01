"""Offline publication/field compatibility contracts for performance changes."""
from collections import UserDict
from collections.abc import MutableMapping
from types import SimpleNamespace

import pytest

from bmslib import mqtt_util as mqtt
from bmslib import sinks
from bmslib.bms import BmsSample


class Recorder:
    def __init__(self, rc=0):
        self.calls = []
        self.rc = rc

    def publish(self, topic, payload, qos=0, retain=False):
        self.calls.append((topic, payload, qos, retain))
        return SimpleNamespace(rc=self.rc)


@pytest.fixture(autouse=True)
def isolated_state(monkeypatch):
    monkeypatch.setattr(mqtt, '_last_values', {})
    monkeypatch.setattr(mqtt, '_last_publish_time', 0.)
    monkeypatch.setattr(mqtt, '_json_warned', set())
    monkeypatch.setattr(mqtt, 'json_topics', False)
    monkeypatch.setattr(mqtt, 'time', SimpleNamespace(monotonic=lambda: 100., time=lambda: 1000.))


def full_sample():
    return BmsSample(
        voltage=53.21789, current=-4.51234, balance_current=0, soc=81.125,
        capacity=100, charge=81.125, aged_capacity=98.5,
        total_charge_throughput=1234.567, num_cycles=25, mos_temperature=31.23456,
        uptime=12345, runtime=0, total_charge_net=-15.12345,
        switches={'charge': True, 'discharge': False},
        alarms={'over_voltage': False, 'hot': True}, problem_code=8,
        balancing_cells=(1 << 31) | 17, battery_charging=False, battery_mode='FLOAT',
        extra_values={'vendor/value': 1.234567, 'label': 'ready', 'zero': 0, 'off': False,
                      'none': None, 'nan': float('nan'), 'inf': float('inf')},
        timestamp=1000)


# Ordered topic/payload pairs captured from the original upstream implementation.
SCALARS = [
    ('soc/total_voltage', '53.22'), ('soc/current', '-4.512'), ('soc/balance_current', 0),
    ('soc/soc_percent', '81.12'), ('soc/power', '-240.1'), ('soc/capacity', '100'),
    ('soc/aged_capacity', '98.5'), ('soc/soh', '98.5'), ('soc/cycle_capacity', '1234.6'),
    ('soc/num_cycles', '25'), ('mosfet_status/capacity_ah', '81.125'),
    ('mosfet_status/temperature', '31.235'), ('bms/uptime', '12345'), ('bms/runtime', 0),
    ('soc/total_charge_net', '-15.123'), ('meter/sample_count', 0),
    ('switch/charge', 'ON'), ('switch/discharge', 'OFF'), ('alarm/over_voltage', 'OFF'),
    ('alarm/hot', 'ON'), ('problem', 'ON'), ('problem_code', 8), ('balancing', 'ON'),
    ('balancing_cells', '1,5,32'), ('battery_charging', 'OFF'), ('battery_mode', 'FLOAT'),
    ('vendor/value', 1.234567), ('label', 'ready'), ('zero', 0), ('off', False),
]
JSON_PAYLOAD = (
    '{"soc/total_voltage":53.22,"soc/current":-4.512,"soc/balance_current":0,'
    '"soc/soc_percent":81.12,"soc/power":-240.1,"soc/capacity":100,'
    '"soc/aged_capacity":98.5,"soc/soh":98.5,"soc/cycle_capacity":1234.6,'
    '"soc/num_cycles":25,"mosfet_status/capacity_ah":81.125,'
    '"mosfet_status/temperature":31.235,"bms/uptime":12345,"bms/runtime":0,'
    '"soc/total_charge_net":-15.123,"meter/sample_count":0,'
    '"switch":{"charge":true,"discharge":false},'
    '"alarm":{"over_voltage":false,"hot":true},"problem":true,"problem_code":8,'
    '"balancing":true,"balancing_cells":"1,5,32","battery_charging":false,'
    '"battery_mode":"FLOAT","vendor/value":1.234567,"label":"ready","zero":0,"off":false}'
)


@pytest.mark.parametrize('json_topics', [False, True])
def test_exact_order_payload_types_qos_and_retain(json_topics):
    mqtt.set_json_topics(json_topics)
    client = Recorder()
    mqtt.publish_sample(client, 'site/pack', full_sample())
    expected = [(f'site/pack/{key}', value, 0, False) for key, value in SCALARS]
    if json_topics:
        expected.append(('site/pack/json/sample', JSON_PAYLOAD, 0, False))
    assert client.calls == expected
    # Equality alone conflates False and zero, and ints and floats.
    assert [type(x[1]) for x in client.calls] == [type(x[1]) for x in expected]


def test_default_path_never_converts_json_numbers(monkeypatch):
    def fail(_):
        pytest.fail('JSON-only conversion on a per-metric sample')

    monkeypatch.setattr(mqtt, '_json_num', fail)
    mqtt.publish_sample(Recorder(), 'pack', full_sample())


@pytest.mark.parametrize('json_topics', [False, True])
@pytest.mark.parametrize('mask,text', [(0, 'none'), (1, '1'), (1 << 31, '32')])
def test_balancing_string_built_once(monkeypatch, json_topics, mask, text):
    calls = []
    original = mqtt.balancing_cells_str

    def counted(value):
        calls.append(value)
        return original(value)

    monkeypatch.setattr(mqtt, 'balancing_cells_str', counted)
    mqtt.set_json_topics(json_topics)
    sample = BmsSample(0, 0, balancing_cells=mask, problem=False, problem_code=0)
    client = Recorder()
    mqtt.publish_sample(client, 'pack', sample)
    assert calls == [mask]
    assert ('pack/balancing_cells', text, 0, False) in client.calls
    assert ('pack/problem', 'OFF', 0, False) in client.calls
    assert ('pack/problem_code', 0, 0, False) in client.calls


@pytest.mark.parametrize('json_topics', [False, True])
def test_unchanged_refresh_and_discovery_replay(monkeypatch, json_topics):
    clock = [100.]
    monkeypatch.setattr(mqtt, 'time', SimpleNamespace(monotonic=lambda: clock[0], time=lambda: 1000.))
    mqtt.set_json_topics(json_topics)
    client, sample = Recorder(), full_sample()
    mqtt.publish_sample(client, 'pack', sample)
    first = list(client.calls)
    mqtt.publish_sample(client, 'other', sample)
    client.calls.clear()
    mqtt.publish_sample(client, 'pack', sample)
    assert client.calls == []
    clock[0] += mqtt.MIN_VALUE_EXPIRY / 2 - .01
    mqtt.publish_sample(client, 'pack', sample)
    assert client.calls == []
    clock[0] += .01
    mqtt.publish_sample(client, 'pack', sample)
    assert client.calls == first  # exact expiry boundary still refreshes all states
    client.calls.clear()
    mqtt.forget_published('pack')
    mqtt.publish_sample(client, 'pack', sample)
    assert client.calls == first  # HA/broker re-discovery resends unchanged values
    client.calls.clear()
    mqtt.publish_sample(client, 'other', sample)  # elapsed since original 'other'
    assert client.calls
    client.calls.clear()
    mqtt.publish_sample(client, 'other', sample)
    assert client.calls == []


@pytest.mark.parametrize('json_topics', [False, True])
def test_failed_publication_retries_and_successful_publication_dedupes(json_topics):
    mqtt.set_json_topics(json_topics)
    client, sample = Recorder(rc=4), full_sample()
    mqtt.publish_sample(client, 'pack', sample)
    failed = list(client.calls)
    assert mqtt._last_values == {} and mqtt.mqtt_last_publish_time() == 0
    client.rc = 0
    client.calls.clear()
    mqtt.publish_sample(client, 'pack', sample)
    assert client.calls == failed and mqtt.mqtt_last_publish_time() == 1000.
    client.calls.clear()
    mqtt.publish_sample(client, 'pack', sample)
    assert client.calls == []


def test_json_off_accepts_unserializable_extras_without_json_warning(caplog):
    blob = object()
    client = Recorder()
    mqtt.publish_sample(client, 'pack', BmsSample(0, 0, extra_values={'blob': blob}))
    assert ('pack/blob', blob, 0, False) in client.calls
    assert not mqtt._json_warned


def legacy_flatten(dictionary, parent_key='', separator='_'):
    """Frozen pre-change algorithm to exercise ordering and collision behavior."""
    items = []
    for key, value in dictionary.items():
        new_key = parent_key + separator + key if parent_key else key
        if isinstance(value, MutableMapping):
            items.extend(legacy_flatten(value, new_key, separator=separator).items())
        elif isinstance(value, list):
            items.extend(legacy_flatten({str(i): value[i] for i in range(len(value))},
                                        new_key, separator=separator).items())
        else:
            items.append((new_key, value))
    return dict(items)


@pytest.mark.parametrize('data', [
    {}, {'empty': {}, 'list': []},
    {'temperatures': [1., None, -5.12], 'switches': {'charge': True}, 'text': 'a_b'},
    {'a_b': 1, 'a': {'b': 2, 'b_c': 3}, 'a_b_c': 4},
    {'a': {'b_c': 1, 'b': {'c': 2}}, 'a_b_c': 3},
    {'': {'x': [1, {'deep': [2, 3]}, []]}, 'tuple': (1, 2)},
    UserDict({'custom': UserDict({'inside': [1, 2]}), 'tail': False}),
    {'matrix': [[1, 2], [3, 4]], 'zero': 0, 'none': None},
])
@pytest.mark.parametrize('parent,separator', [('', '_'), ('pack', '/'), ('root', ''), ('', '__')])
def test_flatten_exact_value_type_order_and_no_input_mutation(data, parent, separator):
    expected = legacy_flatten(data, parent, separator)
    actual = sinks.flatten(data, parent, separator)
    assert list(actual.items()) == list(expected.items())
    assert [type(x) for x in actual.values()] == [type(x) for x in expected.values()]
    assert legacy_flatten(data, parent, separator) == expected


@pytest.mark.parametrize('sink_class', [sinks.InfluxDBSink, sinks.QuestDBSink])
@pytest.mark.parametrize('refresh', [False, True])
def test_sink_encoded_points_match_old_flatten(monkeypatch, sink_class, refresh):
    # Avoid constructor: no database, network, background thread, or real clock.
    sample = full_sample()
    sample.temperatures = [23.4567, float('nan'), 0]
    monkeypatch.setattr(sinks.random, 'random', lambda: 0. if refresh else .5)

    def run(flatten):
        monkeypatch.setattr(sinks, 'flatten', flatten)
        sink = sink_class.__new__(sink_class)
        sink._prev_fields = {}
        points = []
        sink._enqueue = points.append
        sink.publish_sample('pack', sample, tags={'location': 'test'})
        sink.publish_sample('pack', sample, tags={'location': 'test'})
        sample.current -= .125
        sink.publish_sample('pack', sample, tags={'location': 'test'})
        sample.current += .125
        return points, sink._prev_fields

    optimized_flatten = sinks.flatten
    expected = run(legacy_flatten)
    actual = run(optimized_flatten)
    assert actual == expected
    assert all(p['time'] == 1000000 for p in actual[0])
    assert all(p['tags'] == {'device': 'pack', 'location': 'test'} for p in actual[0])
