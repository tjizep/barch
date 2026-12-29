"""Phase 2: measure ordinary requests against disposable local barchd instances.

Phase 6 (TODO 1107): --rounds repeats the timed work on one server and --save runs
a SAVE beside each round. After each round the queues have drained, so the runner
asserts exact values: tracked work and pending reply bytes are back where they
started, and each command ran as often as the round sent it. Memory and timing are
recorded per round, not asserted, because they depend on the host.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
import hashlib
import http.client
import json
import math
import os
from pathlib import Path
import platform
import re
import socket
import statistics
import subprocess
import tempfile
import threading
import time

import redis
import scale
from wsclient import WS


CASES = ('get', 'set', 'zunion', 'batch', 'enumeration', 'collections', 'sorted',
         'index', 'graph', 'transaction', 'luau', 'http', 'websocket', 'queue',
         'resp2', 'resp3', 'mixed')
HOST = '127.0.0.1'


def port():
    with socket.socket() as s:
        s.bind((HOST, 0))
        return s.getsockname()[1]


@contextmanager
def server(binary, protocol, profile):
    with tempfile.TemporaryDirectory() as cwd, open(Path(cwd) / 'server.log', 'wb') as log:
        tcp = port()
        env = None if profile is None else dict(os.environ, LD_PRELOAD='libmemusage.so')
        proc = subprocess.Popen([binary, '--bind', HOST, '--port', str(tcp), '--dir', cwd,
                                 '--no-save-on-exit'], cwd=cwd, stdout=log, stderr=log, env=env)
        try:
            scale.wait_for_port(tcp, proc=proc)
            # No read timeout: redis-py 8 resends a timed out command on a new connection.
            with redis.Redis(host=HOST, port=tcp, protocol=protocol, socket_timeout=None,
                             retry=None) as r:
                assert r.ping()
                # Read through a separate descriptor so the server keeps its file position.
                startup = Path(log.name).read_text(errors='replace')
                yield r, cwd, startup, proc.pid
        finally:
            proc.terminate()
            try:
                status = proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                scale.stop_hung(proc, 15, 20, log=log.name)
            if status:
                raise RuntimeError(Path(log.name).read_text(errors='replace')[-1500:])
        if profile is not None:
            summary = re.search(r'heap total: (\d+), heap peak: (\d+)', Path(log.name).read_text(errors='replace'))
            if not summary:
                raise RuntimeError('No heap profile. Check that glibc libmemusage.so is installed.')
            profile.update(total_bytes=int(summary[1]), peak_bytes=int(summary[2]))


def prepare(name, r, stack, cwd, count, size):
    """Return one checked operation. Set up persistent state outside the timer."""
    cmd = r.execute_command
    value = b'x' * size
    keys = [f'item{i:04d}'.encode() for i in range(count)]
    data = dict.fromkeys(keys, value)
    values = list(data.values())
    first = keys[0]
    if name in ('get', 'set', 'batch', 'enumeration', 'transaction', 'mixed', 'resp2', 'resp3'):
        assert r.mset(data)
    if name in ('get', 'set', 'mixed'):
        def point(i):
            key = keys[i % count]
            if name == 'set' or (name == 'mixed' and i % 4 == 0):
                assert r.set(key, value)
            else:
                assert r.get(key) == value
        return point
    if name == 'batch':
        def batch(i):
            assert r.mset(data) and r.mget(keys) == values
        return batch
    if name == 'enumeration':
        def enumeration(i):
            assert sorted(r.keys('item*')) == keys
            assert sorted(set(r.scan_iter(match='item*', count=16))) == keys
            assert cmd('RANGE', 'item', 'iten', count) == keys
        return enumeration
    if name == 'collections':
        r.hset('hash', mapping=data)
        r.rpush('list', *values)
        def collections(i):
            assert r.hgetall('hash') == data and r.hmget('hash', keys) == values
            assert dict(r.hscan_iter('hash', count=16)) == data
            assert r.lpop('list') == value and r.rpush('list', value) == count
            assert r.lrange('list', 0, -1) == values
        return collections
    if name in ('zunion', 'sorted'):
        scores = {key: i for i, key in enumerate(keys)}
        r.zadd('all', scores)
        if name == 'zunion':
            def union(i):
                assert cmd('ZUNION', 1, 'all') == keys
            return union
        r.zadd('even', {key: scores[key] for key in keys[::2]})
        def ordered(i):
            assert r.zrange('all', 0, -1) == keys and dict(r.zscan_iter('all')) == scores
            for op, expected in [('ZINTER', keys[::2]), ('ZDIFF', keys[1::2])]:
                assert cmd(op, 2, 'all', 'even') == expected
                assert cmd(op + 'STORE', 'out', 2, 'all', 'even') == len(expected)
                assert r.zrange('out', 0, -1) == expected
            assert cmd('ZUNIONSTORE', 'out', 1, 'all') == count
            assert r.zrange('out', 0, -1) == keys
        return ordered
    if name == 'index':
        cmd('configuration:SET', 'catalog.key_split', '|')
        cmd('USE', 'catalog')
        items = [b'red|' + k for k in keys]
        assert r.mset(dict.fromkeys(items, value))
        assert cmd('INDEX', 'CREATE', 'color', 'COMPOSITE', 2) == b'OK'
        cmd('INDEX', 'BUILD', 'color', 'ALL')
        def index(i):
            assert sorted(cmd('INDEX', 'FIND', 'color', '0=red')) == items
        return index
    if name == 'graph':
        cmd('GRAPH', 'MKDIR', '/root')
        paths = [b'/root/' + k for k in keys]
        for path in paths:
            cmd('GRAPH', 'PUT', path, value)
        def graph(i):
            assert sorted(x.split(b' ', 1)[1] for x in cmd('GRAPH', 'BFS', '/root')) == [b'/root'] + paths
        return graph
    if name == 'transaction':
        def transaction(i):
            with r.pipeline() as tx:
                assert tx.set(first, value).get(first).execute() == [True, value]
            assert r.get(first) == value
        return transaction
    if name in ('luau', 'wasm'):
        source = 'function call(v) return v end'
        if name == 'wasm':
            import wasmmodule
            source = wasmmodule.echo().build()
        assert cmd('SETF', 'reflect', source) == b'OK'
        def function(i):
            assert cmd('CALLF', 'reflect', value) == value
        return function
    if name in ('http', 'websocket'):
        web = port()
        cmd('SETF', 'SOCK', '''function call(event,id,data) if event == 'message' then return data end end
            function service() return {kind='websocket',route='echo',user='default'} end''')
        cmd('SETF', 'POSTBODY', '''function call() return 'ok' end
            function post(req,res) res.body=req.body res.code=200 end
            function service() return {kind='resource',route='/body',methods={POST=post},send='text/plain'} end''')
        cmd('SETF', 'CONF', '''function call() return 'ok' end
            function service() return {kind='http',bind='127.0.0.1',keys={'SOCK','POSTBODY'}} end''')
        cmd('HTTP', 'START', 'CONF', web, HOST)
        stack.callback(cmd, 'HTTP', 'STOP')
        if name == 'http':
            conn = http.client.HTTPConnection(HOST, web, timeout=5)
            stack.callback(conn.close)
            def post(i):
                conn.request('POST', '/body', body=value)
                res = conn.getresponse()
                assert res.status == 200 and res.read() == value
            return post
        ws = WS(web, '/echo')
        stack.callback(ws.end)
        def websocket(i):
            ws.send(value)
            assert ws.recv() == (1, value)
        return websocket
    if name == 'queue':
        cmd('CONFIG', 'SET', 'queue_dir', cwd)
        cmd('SETF', 'TAKE', '''function call(msg,seq)
            barch.store.set('received',seq .. ':' .. msg) return 'ok' end''')
        cmd('configuration:SETF', 'queues/work', '''function transport() return {
            kind='queue',name='work',space='default',call='TAKE',user='default',durability='none'} end''')
        def queue(i):
            seq = cmd('QUEUE', 'PUSH', 'work', value)
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                status = cmd('QUEUE', 'STATUS').decode().split()
                if 'waiting=0' in status and f'delivered={seq}' in status:
                    assert r.get('received') == str(seq).encode() + b':' + value
                    return
                time.sleep(.001)
            raise AssertionError(status)
        return queue
    assert name in ('resp2', 'resp3')
    def pipeline(i):
        with r.pipeline(transaction=False) as pipe:
            for key in keys:
                pipe.get(key)
            assert pipe.execute() == values
    return pipeline


def snapshot(r, pid):
    m = r.info('memory')
    fields = ('used_memory', 'used_memory_peak', 'used_memory_dataset', 'maxmemory_used',
              'used_memory_rss', 'used_memory_malloc', 'used_memory_malloc_uncounted',
              'used_memory_luau', 'used_memory_wasm',
              'barch_cgroup_current_bytes', 'barch_input_peak_bytes', 'barch_output_peak_bytes',
              'barch_output_bytes')
    result = {k: m[k] for k in fields}
    # Older baseline binaries predate the reporting budgets.
    for key in ('barch_work_mode', 'barch_work_bytes', 'barch_work_peak_bytes',
                'barch_request_work_peak_bytes', 'barch_request_work_over', 'barch_shared_work_over'):
        if key in m:
            result[key] = m[key]
    status = Path(f'/proc/{pid}/status')
    if status.exists():
        result['rss_high_water'] = int(re.search(r'VmHWM:\s+(\d+)', status.read_text())[1]) * 1024
    return result


def expected_calls(name, clients, iterations):
    """The exact command counts one round of a point case sends, or None."""
    if name not in ('get', 'set', 'mixed'):
        return None
    sets = sum(1 for c in range(clients) for i in range(iterations)
               if name == 'set' or (name == 'mixed' and (i + c) % 4 == 0))
    gets = clients * iterations - sets
    return {k: v for k, v in (('set', sets), ('get', gets)) if v}


def measure(binary, name, count, size, iterations, profile, rounds=1, save=False):
    clients = 4 if name == 'mixed' else 1
    with server(binary, 3 if name == 'resp3' else 2, profile) as (r, cwd, startup, pid), ExitStack() as stack:
        info = dict(line.split(':', 1) for line in r.execute_command('INFO SERVER').decode().splitlines()
                    if ':' in line)
        config = r.info('memory')
        settings = {k: info[k] for k in ('barch_version', 'barch_git_sha1', 'barch_build_type',
                                         'gcc_version', 'multiplexing_api')}
        settings.update({k: config[k] for k in ('mem_allocator', 'maxmemory', 'maxmemory_policy')})
        settings['workers'] = int(re.search(r'resp service threads\s*\[\s*(\d+)', startup)[1])
        settings['shards'] = int(re.search(r'shards\s*\[\s*(\d+)', startup)[1])
        settings['compression'] = r.config_get('compression')['compression']
        settings.update(r.config_get('*work_bytes'))
        operation = prepare(name, r, stack, cwd, count, size)
        pool = stack.enter_context(ThreadPoolExecutor(max_workers=clients + save))
        barrier = threading.Barrier(clients, timeout=30)
        saver = None
        if save:
            saver = stack.enter_context(redis.Redis(host=HOST, port=r.connection_pool.connection_kwargs['port'],
                                                    socket_timeout=None, retry=None))

        def run(client):
            samples = []
            barrier.wait()
            start = time.perf_counter_ns()
            for i in range(iterations):
                t = time.perf_counter_ns()
                operation(i + client)
                samples.append(time.perf_counter_ns() - t)
            return start, time.perf_counter_ns(), samples

        def background():
            barrier.wait()
            reply = saver.execute_command('SAVE')
            assert reply in (b'OK', True), reply

        def warm(client):
            barrier.wait()
            for i in range(10):
                operation(i + client)

        list(pool.map(warm, range(clients)))
        # The saver joins only the timed rounds. The closures read this name when they run.
        barrier = threading.Barrier(clients + save, timeout=30)
        # Prime the reporting connection's own reply buffer before taking the baseline.
        snapshot(r, pid)
        before = snapshot(r, pid)
        expected = expected_calls(name, clients, iterations)
        per_round, samples, spans = [], [], []
        for number in range(rounds):
            r.execute_command('CONFIG RESETSTAT')
            jobs = [pool.submit(run, c) for c in range(clients)]
            if save:
                jobs.append(pool.submit(background))
            # Every client has read its last reply and SAVE has returned: the round is drained.
            runs = [j.result() for j in jobs][:clients]
            # The last server I/O handler may still be unwinding its work_memory
            # guard for a moment after writing the final reply; wait briefly for
            # it to settle before asserting exact equality (TODO 1262).
            settle_deadline = time.perf_counter() + 2.0
            while True:
                after = snapshot(r, pid)
                if all(after.get(k) == before.get(k)
                       for k in ('barch_work_bytes', 'barch_output_bytes') if k in before):
                    break
                if time.perf_counter() >= settle_deadline:
                    break
                time.sleep(0.01)
            stats = {k[8:]: v for k, v in r.info('commandstats').items()
                     if k not in ('cmdstat_info', 'cmdstat_config', 'cmdstat_client')}
            if name not in ('http', 'websocket'):
                assert stats, name
            # Exact checks. Charges taken during the round are gone once it drains.
            for key in ('barch_work_bytes', 'barch_output_bytes'):
                if key in before:
                    assert after[key] == before[key], (name, number, key, before[key], after[key])
            if expected is not None:
                calls = {k: stats[k]['calls'] for k in expected if k in stats}
                assert calls == expected, (name, number, calls, expected)
            if save:
                assert stats['save']['calls'] == 1, (name, number, stats.get('save'))
            times = sorted(t for _, _, ts in runs for t in ts)
            span = max(end for _, end, _ in runs) - min(start for start, _, _ in runs)
            samples += times
            spans.append(span)
            per_round.append(dict(
                round=number, ops_per_s=round(len(times) * 1e9 / span, 1),
                median_us=round(statistics.median(times) / 1000, 1),
                p99_us=round(times[math.ceil(.99 * len(times)) - 1] / 1000, 1),
                heap_peak_bytes={k: v['heap_peak_bytes'] for k, v in stats.items()
                                 if isinstance(v, dict) and 'heap_peak_bytes' in v},
                settled={k: after[k] for k in ('used_memory', 'used_memory_rss', 'barch_work_bytes',
                                               'barch_output_bytes', 'barch_work_peak_bytes',
                                               'barch_output_peak_bytes', 'rss_high_water')
                         if k in after}))
        samples.sort()
        result = dict(case=name, clients=clients,
                      operations=len(samples), ops_per_s=round(len(samples) * 1e9 / sum(spans), 1),
                      median_us=round(statistics.median(samples) / 1000, 1),
                      p99_us=round(samples[math.ceil(.99 * len(samples)) - 1] / 1000, 1),
                      before=before, after=after, commands=stats)
        if rounds > 1 or save:
            result.update(rounds=per_round, save=save)
        if name not in ('luau', 'wasm', 'http', 'websocket', 'queue'):
            result['entries'] = count
        if name not in ('zunion', 'sorted'):
            result['value_bytes'] = size
        return settings, result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('binary', type=Path)
    parser.add_argument('--iterations', type=int, default=200, help='per client')
    parser.add_argument('--cases', nargs='+', choices=(*CASES, 'wasm'), default=CASES)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--profile', action='store_true', help='run barchd under glibc libmemusage; affects timings')
    parser.add_argument('--rounds', type=int, default=1, help='timed rounds on one server, checked after each')
    parser.add_argument('--save', action='store_true', help='run a SAVE beside each timed round')
    args = parser.parse_args()
    if not __debug__ or args.iterations < 1 or args.rounds < 1:
        parser.error('enable assertions and run at least one iteration and one round')
    binary = args.binary.resolve()
    report = dict(binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),
                  platform=platform.platform(), redis_py=redis.__version__, results=[])
    for case in args.cases:
        shapes = [(32, 128)]
        if case == 'batch':
            shapes += [(128, 128), (32, 512)]
        if case == 'zunion':
            shapes += [(4100, 128)]
        for count, size in shapes:
            profile = {} if args.profile else None
            settings, row = measure(binary, case, count, size, args.iterations, profile,
                                    args.rounds, args.save)
            if args.profile:
                row['glibc_heap'] = profile
            assert report.setdefault('server', settings) == settings
            report['results'].append(row)
            print(case, count, size, row['ops_per_s'], 'ops/s', flush=True)
    args.output.write_text(json.dumps(report, indent=2) + '\n')


if __name__ == '__main__':
    main()
