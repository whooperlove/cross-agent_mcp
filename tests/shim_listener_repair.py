"""Prove a real shim process rebuilds a listener that stopped answering, and loses nothing.

    PYTHONPATH=src .venv/bin/python tests/shim_listener_repair.py

This runs the genuine app-server shim as a process, in front of a stand-in agent that answers
JSON-RPC requests and nothing else, then reproduces the failure from the issue without any
network filesystem: the bound pathname is unlinked and a second socket is bound and closed at
the same name, so the original listener is alive, the path exists, and every connect is
refused.

Spends no agent turns and touches no VS Code settings. Everything it writes is under a
temporary directory, including the shim's registration and its socket.
"""

import json
import os
import shutil
import socket
import stat
import subprocess
import sys
import tempfile
import time

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

FAILURES = []

# answers every JSON-RPC request with the method it was asked, and ignores its arguments
STAND_IN_AGENT = '''#!/usr/bin/env python3
import json
import sys

for line in sys.stdin:
    try:
        message = json.loads(line)
    except Exception:
        continue
    if 'id' in message and 'method' in message:
        print(json.dumps({'id': message['id'], 'result': {'echo': message['method']}}), flush=True)
'''


def check(label: str, condition: bool, detail: str = '') -> None:
    if condition:
        print(f'[ok] {label}')
    else:
        print(f'[FAIL] {label} {detail}')
        FAILURES.append(label)


def ask(path: str, payload: dict, timeout: float = 3.0) -> dict:
    connection = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    connection.settimeout(timeout)
    try:
        connection.connect(path)
        connection.sendall((json.dumps(payload) + '\n').encode('utf-8'))
        buffer = b''
        while b'\n' not in buffer:
            chunk = connection.recv(65536)
            if not chunk:
                break
            buffer += chunk
        return json.loads(buffer.split(b'\n', 1)[0].decode('utf-8'))
    finally:
        connection.close()


def is_refused(path: str) -> bool:
    connection = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    connection.settimeout(2)
    try:
        connection.connect(path)
        return False
    except ConnectionRefusedError:
        return True
    except OSError:
        return False
    finally:
        connection.close()


def mode(path: str) -> int:
    return stat.S_IMODE(os.lstat(path).st_mode)


def wait_for(condition, seconds: float) -> bool:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.05)
    return condition()


def main() -> int:
    # short names: a unix socket path may not exceed 104 bytes on macOS
    root = tempfile.mkdtemp(prefix='xs-')
    state, runtime = root + '/state', root + '/run'
    agent = root + '/stand-in-agent'
    with open(agent, 'w', encoding='utf-8') as f:
        f.write(STAND_IN_AGENT)
    os.chmod(agent, 0o700)

    env = {**os.environ, 'PYTHONPATH': ROOT_DIR + '/src', 'PYTHONDONTWRITEBYTECODE': '1',
           'CROSS_AGENT_HOME': state, 'CROSS_AGENT_RUNTIME_DIR': runtime,
           'CROSS_AGENT_REAL_CODEX': agent}
    shim = subprocess.Popen(
        [sys.executable, '-B', '-m', 'cross_agent_mcp.appserver_shim', 'app-server'],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env,
        text=True, bufsize=1, cwd=ROOT_DIR)

    def round_trip(request_id: int) -> bool:
        shim.stdin.write(json.dumps({'id': request_id, 'method': f'm{request_id}'}) + '\n')
        shim.stdin.flush()
        return f'"m{request_id}"' in shim.stdout.readline()

    try:
        panels = state + '/panels'

        def find_registration():
            # named <agent>-<node>-<pid>.json: the node keeps two machines' pids apart
            names = [n for n in (os.listdir(panels) if os.path.isdir(panels) else [])
                     if n.startswith('codex-') and n.endswith(f'-{shim.pid}.json')]
            return panels + '/' + names[0] if names else panels + '/none'

        check('the shim registers itself',
              wait_for(lambda: os.path.exists(find_registration()), 10))
        registration = find_registration()
        with open(registration, 'r', encoding='utf-8') as f:
            record = json.load(f)
        path = record['socket']

        check('the registration names its host and the instance that answers on the socket',
              bool(record.get('host')) and bool(record.get('instance')), str(record))
        check('the socket is on node-local storage, not in the state tree that is shared',
              path.startswith(runtime + '/') and not path.startswith(state), path)
        check('in a private directory, and itself owner-only',
              mode(runtime) == 0o700 and mode(path) == 0o600,
              f'{oct(mode(runtime))} {oct(mode(path))}')
        check('and it answers', ask(path, {'op': 'status'}).get('pid') == shim.pid)
        check('the agent behind the shim answers through it', round_trip(1))

        # the failure from the issue: listener alive, path present, every connect refused
        os.unlink(path)
        stale = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        stale.bind(path)
        stale.close()
        check('broken as reported: the path exists and a connect is refused',
              os.path.exists(path) and is_refused(path))

        began = time.monotonic()

        def answering() -> bool:
            try:
                return bool(ask(path, {'op': 'status'}, 1).get('ok'))
            except Exception:
                return False

        check('the shim rebuilds its listener on its own',
              wait_for(answering, 15), f'still refused after {time.monotonic() - began:.1f}s')
        check('as the same process, with the agent still running',
              shim.poll() is None and ask(path, {'op': 'status'}).get('pid') == shim.pid)
        check('the agent still answers through the shim afterwards', round_trip(2))
        check('the rebuilt socket is owner-only again', mode(path) == 0o600, oct(mode(path)))

        # a missing runtime directory is made again
        shutil.rmtree(runtime)
        check('with the whole directory gone, the shim restores it and listens',
              wait_for(answering, 15))
        check('as a private directory', mode(runtime) == 0o700, oct(mode(runtime)))

        # an exit leaves nothing behind, and nothing is brought back after it
        shim.stdin.close()
        check('the shim exits with its agent', wait_for(lambda: shim.poll() is not None, 10))
        time.sleep(0.5)
        check('taking its registration and its socket with it',
              not os.path.exists(registration) and not os.path.exists(path))
        leftovers = [n for n in os.listdir(state + '/panels') if n.endswith('.tmp')]
        check('and no half-written registration', not leftovers, str(leftovers))
    finally:
        if shim.poll() is None:
            shim.kill()
        shutil.rmtree(root, ignore_errors=True)

    print(f'\n{"ALL CHECKS PASSED" if not FAILURES else str(len(FAILURES)) + " CHECK(S) FAILED"}')
    return 1 if FAILURES else 0


if __name__ == '__main__':
    sys.exit(main())
