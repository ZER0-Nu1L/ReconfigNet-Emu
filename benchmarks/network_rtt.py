#!/usr/bin/env python3
"""Measure client-to-Agent RTT sensitivity on an isolated Docker bridge.

The Agent container is temporarily attached to a dedicated bridge. Each
measurement uses a fresh privileged client container whose eth0 egress has
the requested netem delay. Agent-to-Worker/P4Runtime traffic is untouched.
"""


import argparse
import contextlib
import json
import os
import re
import subprocess


RTT_RE = re.compile(
    r'(?:rtt|round-trip) min/avg/max/(?:mdev|stddev) = '
    r'([0-9.]+)/([0-9.]+)/([0-9.]+)/([0-9.]+) ms')


def docker(*arguments):
    return subprocess.check_output(('docker',) + arguments)


def client_prefix(args):
    return (
        'run', '--rm', '--cap-add', 'NET_ADMIN',
        '--network', args.network, '--entrypoint', '/bin/sh',
        '-v', f'{args.project_dir}:/work:ro', args.image,
    )


def netem(delay_ms):
    if delay_ms == 0:
        return ''
    return f'tc qdisc add dev eth0 root netem delay {delay_ms}ms; '


def ping_sample(args, delay_ms):
    command = netem(delay_ms) + f'ping -n -q -c 20 {args.agent_alias}'
    raw = docker(*(client_prefix(args) + ('-c', command))).decode('utf-8')
    match = RTT_RE.search(raw)
    if not match:
        raise RuntimeError(f'Unable to parse ping output: {raw}')
    values = [float(item) for item in match.groups()]
    return dict(zip(('min_ms', 'avg_ms', 'max_ms', 'mdev_ms'), values, strict=True))


def benchmark_sample(args, delay_ms):
    command = netem(delay_ms) + (
        'exec python3 benchmarks/protocol_latency.py '
        f'--grpc-target {args.agent_alias}:9339 --http-target {args.agent_alias}:5000 '
        f'--protocol both --operation {args.operation} --strategy delta '
        f'--transport native-batch --warmup {args.warmup} '
        f'--iterations {args.iterations} --concurrency 1 --timeout {args.timeout}'
    )
    raw = docker(*(client_prefix(args) + ('-c', command)))
    return json.loads(raw.decode('utf-8'))


def run(args):
    created = False
    try:
        try:
            docker('network', 'inspect', args.network)
        except subprocess.CalledProcessError:
            docker('network', 'create', args.network)
            created = True
        with contextlib.suppress(subprocess.CalledProcessError):
            docker('network', 'connect', '--alias', args.agent_alias,
                   args.network, args.agent_container)
        samples = [{
                'configured_added_rtt_ms': delay_ms,
                'ping': ping_sample(args, delay_ms),
                'suite': benchmark_sample(args, delay_ms),
            } for delay_ms in args.added_rtt_ms]
        return {
            'schema': 'reconfig-net-ocs-network-sweep/v1',
            'agent_container': args.agent_container,
            'network': args.network,
            'netem_scope': 'client-container eth0 egress only',
            'samples': samples,
        }
    finally:
        subprocess.call((
            'docker', 'network', 'disconnect', '-f', args.network,
            args.agent_container), stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL)
        if created:
            subprocess.call(('docker', 'network', 'rm', args.network),
                            stdout=subprocess.DEVNULL,
                            stderr=subprocess.DEVNULL)


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument('--agent-container', required=True)
    parser.add_argument('--agent-alias', default='ocs-agent')
    parser.add_argument('--network', default='ocs-benchmark-net')
    parser.add_argument(
        '--image', default='reconfig-net/ocs-benchmark-python:3.11')
    parser.add_argument('--project-dir', default=os.getcwd())
    parser.add_argument(
        '--added-rtt-ms', nargs='+', type=float,
        default=(0, 0.2, 0.5, 1, 2, 5, 10))
    parser.add_argument('--operation', choices=('read', 'noop', 'write'),
                        default='write')
    parser.add_argument('--warmup', type=int, default=10)
    parser.add_argument('--iterations', type=int, default=100)
    parser.add_argument('--timeout', type=float, default=15)
    parser.add_argument('--output', default='-')
    return parser.parse_args()


def main():
    args = parse_args()
    result = run(args)
    encoded = json.dumps(result, indent=2, sort_keys=True)
    if args.output == '-':
        print(encoded)
    else:
        with open(args.output, 'w') as file_obj:
            file_obj.write(encoded + '\n')


if __name__ == '__main__':
    main()
