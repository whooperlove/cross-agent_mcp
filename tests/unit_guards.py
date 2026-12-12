"""Unit checks for the bridge's guards and discovery rules. Spends no agent turns.

    PYTHONPATH=src .venv/bin/python tests/unit_guards.py
"""

import contextlib
import datetime
import errno
import json
import os
import shutil
import stat
import sys
import tempfile
import threading
import time

# `config` resolves every state path at import time, so the run has to be pointed somewhere
# else before `cross_agent_mcp` is imported - not patched afterwards. Without this the suite
# writes to the user's own bridge: the pin tests call set_pin/update_registry against the real
# registry.json, and the busy-lock tests take locks in the real lock directory. A pin for
# `/home/u/git/sophos` - a fixture, not a directory - was found in a real registry that way.
STATE_ROOT = tempfile.mkdtemp(prefix='cross-agent-unit-')
os.environ['CROSS_AGENT_HOME'] = STATE_ROOT + '/state'
# panel sockets live outside the state tree; a run must not bind one in the user's own
os.environ['CROSS_AGENT_RUNTIME_DIR'] = STATE_ROOT + '/run'
os.environ['CLAUDE_CONFIG_DIR'] = STATE_ROOT + '/claude'
os.environ['CODEX_HOME'] = STATE_ROOT + '/codex'
os.environ['GROK_HOME'] = STATE_ROOT + '/grok'
# the names the editor keeps for Grok conversations are the user's own
os.environ['CROSS_AGENT_GROK_NAMES_DB'] = STATE_ROOT + '/no-such-state.vscdb'
os.environ['CROSS_AGENT_COPILOT_HOST_DB'] = STATE_ROOT + '/copilot/agent-host.db'
os.environ['CROSS_AGENT_COPILOT_SESSION_DIR'] = STATE_ROOT + '/copilot/sessions'
os.environ['CROSS_AGENT_COPILOT_SDK_SESSION_DIR'] = STATE_ROOT + '/copilot/sdk'
os.environ['CROSS_AGENT_COPILOT_ENDPOINT_DIR'] = STATE_ROOT + '/copilot/endpoints'
# the OpenCode session database is the user's own, and a live service answers `opencode api`
os.environ['CROSS_AGENT_OPENCODE_DB'] = STATE_ROOT + '/opencode/opencode.db'
os.environ['CROSS_AGENT_OPENCODE_BIN'] = STATE_ROOT + '/no-such-opencode'

# The bridge hands these to the turns it starts, and a suite run from inside such a turn - a
# peer reviewing a branch through the bridge, say - inherits that conversation. The hop
# counter comes with it, so `send_message` raises "reached the hop limit" and the run ends
# partway through rather than reporting anything. The suite is not part of anyone's exchange.
for _inherited in ('CROSS_AGENT_CONVERSATION_ID', 'CROSS_AGENT_HOP', 'CROSS_AGENT_SENDER',
                   'CROSS_AGENT_BUSY', 'CROSS_AGENT_SELF_SESSION', 'GROK_SESSION_ID',
                   'COPILOT_AGENT_SESSION_ID'):
    os.environ.pop(_inherited, None)
# a strict bridge hands that setting on too, and most checks here send without a session_id
os.environ.pop('CROSS_AGENT_REQUIRE_EXPLICIT_TARGET', None)
# and a bridge that forbids a headless CLI would refuse the very processes these checks start
os.environ.pop('CROSS_AGENT_DISABLE_HEADLESS', None)

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))) + '/src')

from cross_agent_mcp import bridge, config, discovery, opencode, outbox, panel, registry, server, uihook  # noqa: E402


FAILURES = []


def check(label: str, condition: bool, detail: str = '') -> None:
    if condition:
        print(f'[ok] {label}')
    else:
        print(f'[FAIL] {label} {detail}')
        FAILURES.append(label)


def _quiet_log():
    """A logger for shims built without __init__; keeps test runs out of the real shim log."""
    import logging
    log = logging.getLogger('cross_agent_mcp.test.shim')
    log.propagate = False
    if not log.handlers:
        log.addHandler(logging.NullHandler())
    return log


def _fake_panel(session_id: str):
    """A stand-in for `bridge._panel_session` that answers for one open panel.

    Return traffic is delivered into a panel or not at all, so a test that means to exercise
    anything *else* about a reply - its envelope, the directory it runs in, its timeout - has
    to say the panel is there. Before that rule the panel was optional, and these tests ran
    through the CLI resume without saying so; that is why none of them noticed it.
    """
    def panel(agent: str, wanted, exclude):
        if wanted != session_id:
            return None
        return {'agent': agent, 'session_id': session_id, 'cwd': None, 'source': 'ide-panel',
                'ui_shim': {'pid': 4242, 'socket': '/tmp/panel.sock'}, 'is_active': True,
                'mtime': time.time()}
    return panel


# ------------------------------------------------- the suite cannot touch real bridge state

def test_the_suite_writes_nowhere_near_the_real_bridge() -> None:
    """Every configured root must be the temporary one, compared as a real path.

    A prefix test is not a containment test: `<root>-elsewhere` starts with `<root>`. These
    are exact identities, so a root that was resolved from the environment before the
    overrides above - or from a `~` that is a symlink - fails here rather than silently
    writing to the user's own state.
    """
    expected = {
        'bridge state': (config.HOME_DIR, STATE_ROOT + '/state/'),
        'claude store': (config.CLAUDE_HOME_DIR, STATE_ROOT + '/claude/'),
        'codex store': (config.CODEX_HOME_DIR, STATE_ROOT + '/codex/'),
        'grok store': (config.GROK_HOME_DIR, STATE_ROOT + '/grok/'),
        'panel socket': (config.RUNTIME_DIR, STATE_ROOT + '/run/'),
    }
    inherited = [name for name in (config.ENV_CONVERSATION_ID, config.ENV_HOP,
                                   config.ENV_SENDER, config.ENV_BUSY,
                                   config.ENV_SELF_SESSION)
                 if os.environ.get(name)]
    check('and the run is not inside somebody else\'s bridge conversation',
          inherited == [], f'inherited {inherited}')
    check('nor under a strict mode it inherited', config.REQUIRE_EXPLICIT_TARGET is False)
    check('nor with headless CLIs forbidden by a setting it inherited',
          config.DISABLE_HEADLESS is False)

    for label, (configured, intended) in expected.items():
        check(f'the {label} root is the temporary one',
              os.path.realpath(configured) == os.path.realpath(intended),
              f'{configured!r} != {intended!r}')

    real_home = os.path.realpath(os.path.expanduser('~/.cross-agent'))
    for label, path in (('registry', config.REGISTRY_PATH), ('locks', config.LOCK_DIR),
                        ('deliveries', config.DELIVERY_DIR), ('logs', config.LOG_DIR)):
        check(f'the {label} path is outside the real ~/.cross-agent',
              os.path.commonpath([os.path.realpath(path), real_home]) != real_home,
              os.path.realpath(path))


# ------------------------------------------------- busy lock is really exclusive

def test_busy_lock_is_exclusive() -> None:
    session_id = 'unit-lock-' + os.urandom(4).hex()
    outcomes = []
    barrier = threading.Barrier(6)

    def worker() -> None:
        barrier.wait()
        try:
            with registry.busy_lock(config.AGENT_CODEX, session_id, 'conv_unit'):
                outcomes.append('won')
                time.sleep(0.3)
        except registry.SessionBusyError:
            outcomes.append('refused')

    threads = [threading.Thread(target=worker) for _ in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)

    check('busy lock admits exactly one concurrent claimer',
          outcomes.count('won') == 1 and outcomes.count('refused') == 5, str(outcomes))
    check('busy lock is released afterwards',
          registry.read_busy_lock(config.AGENT_CODEX, session_id) is None)


def test_busy_lock_release_respects_owner() -> None:
    session_id = 'unit-owner-' + os.urandom(4).hex()
    path = registry._lock_path(config.AGENT_CODEX, session_id)

    with registry.busy_lock(config.AGENT_CODEX, session_id, 'conv_a'):
        # a foreign holder overwrites the record; our release must leave it alone
        with open(path, 'w', encoding='utf-8') as f:
            json.dump({'pid': os.getpid(), 'token': 'someone-else',
                       'conversation_id': 'conv_b', 'started_at': time.time()}, f)

    survivor = registry.read_busy_lock(config.AGENT_CODEX, session_id)
    check('release does not delete another holder\'s lock',
          survivor is not None and survivor.get('token') == 'someone-else', str(survivor))
    os.remove(path)


# ------------------------------------------------------------ pin pruning rules

def test_prune_spares_sticky_pins() -> None:
    missing_dir = '/nonexistent-cross-agent-unit/' + os.urandom(4).hex()
    stale = time.time() - registry.PIN_GRACE_SECONDS - 60

    registry.set_pin(config.AGENT_CODEX, missing_dir, 'sticky-sid', missing_dir, is_sticky=True)
    registry.set_pin(config.AGENT_CLAUDE, missing_dir, 'auto-sid', missing_dir, is_sticky=False)

    def age_them(data):
        for agent in (config.AGENT_CODEX, config.AGENT_CLAUDE):
            data['pins'][agent][registry._cwd_key(missing_dir)]['updated_at'] = stale

    registry.update_registry(age_them)
    registry.update_registry(lambda data: None)  # any write triggers _prune

    check('sticky pin survives a missing directory',
          registry.get_pin(config.AGENT_CODEX, missing_dir) is not None)
    check('stale auto pin on a missing directory is pruned',
          registry.get_pin(config.AGENT_CLAUDE, missing_dir) is None)

    registry.clear_pin(config.AGENT_CODEX, missing_dir)


def test_prune_keeps_fresh_auto_pins() -> None:
    missing_dir = '/nonexistent-cross-agent-unit/' + os.urandom(4).hex()
    registry.set_pin(config.AGENT_CODEX, missing_dir, 'fresh-sid', missing_dir, is_sticky=False)
    registry.update_registry(lambda data: None)

    check('fresh auto pin survives a transient directory miss',
          registry.get_pin(config.AGENT_CODEX, missing_dir) is not None)
    registry.clear_pin(config.AGENT_CODEX, missing_dir)


# ------------------------------------------------------------ cwd scope rules

def test_cwd_relations() -> None:
    rel = discovery._cwd_relation
    check('exact cwd', rel('/a/b', '/a/b') == discovery.CWD_EXACT)
    check('session below search dir', rel('/a/b/c', '/a/b') == discovery.CWD_DESCENDANT)
    check('session above search dir', rel('/a', '/a/b') == discovery.CWD_ANCESTOR)
    check('sibling path is unrelated', rel('/a/bb', '/a/b') is None)
    check("scope 'cwd' rejects ancestors",
          not discovery._is_in_scope(discovery.CWD_ANCESTOR, discovery.SCOPE_CWD))
    check("scope 'tree' accepts ancestors",
          discovery._is_in_scope(discovery.CWD_ANCESTOR, discovery.SCOPE_TREE))
    check("scope 'any' accepts anything",
          discovery._is_in_scope(None, discovery.SCOPE_ANY))


# -------------------------------------- codex scan filters before it truncates

def _write_rollout(store: str, session_id: str, cwd: str, mtime: float) -> None:
    day_dir = store + '/2026/08/08'
    os.makedirs(day_dir, exist_ok=True)
    path = f'{day_dir}/rollout-2026-08-08T00-00-00-{session_id}.jsonl'
    with open(path, 'w', encoding='utf-8') as f:
        f.write(json.dumps({'type': 'session_meta', 'payload': {
            'session_id': session_id, 'cwd': cwd, 'originator': 'codex_vscode',
            'thread_source': 'user'}}) + '\n')
    os.utime(path, (mtime, mtime))


def test_codex_scan_filters_before_limit() -> None:
    original_dir, original_limit = config.CODEX_SESSIONS_DIR, config.CODEX_SCAN_LIMIT
    with tempfile.TemporaryDirectory(prefix='codex-store-') as store:
        target_cwd = store + '/wanted'
        os.makedirs(target_cwd, exist_ok=True)
        now = time.time()

        # 20 newer threads from unrelated directories, then the one we actually want
        for i in range(20):
            _write_rollout(store, f'0000000{i:04d}-0000-0000-0000-00000000000{i % 10}',
                           store + f'/other-{i}', now - i)
        _write_rollout(store, 'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee', target_cwd, now - 100)

        config.CODEX_SESSIONS_DIR = store + '/'
        config.CODEX_SCAN_LIMIT = 5  # smaller than the number of unrelated newer rollouts
        try:
            found = discovery.list_codex_sessions(discovery.SCOPE_CWD, target_cwd, limit=5)
        finally:
            config.CODEX_SESSIONS_DIR, config.CODEX_SCAN_LIMIT = original_dir, original_limit

    check('cwd filter runs before the scan cap',
          len(found) == 1 and found[0]['session_id'] == 'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee',
          str([s['session_id'] for s in found]))


# --------------------------------------- timeout kills the whole process group

def test_timeout_kills_descendants() -> None:
    with tempfile.TemporaryDirectory(prefix='killgroup-') as work_dir:
        marker = work_dir + '/child.pid'
        command = ['/bin/bash', '-c', f'sleep 45 & echo $! > {marker}; wait']

        raised = False
        try:
            bridge._run_cli(command, work_dir, dict(os.environ), timeout=2)
        except bridge.BridgeError as e:
            raised = 'killed by bridge timeout' in str(e) and 'without CLI output' in str(e)

        check('timeout surfaces as a BridgeError', raised)

        # the group gets SIGTERM first, so give it a moment - polling, because a loaded
        # machine can take noticeably longer than a fixed sleep would allow
        grandchild = int(open(marker).read().strip())
        deadline = time.time() + 10
        while registry._is_pid_alive(grandchild) and time.time() < deadline:
            time.sleep(0.1)

        check('grandchild process is killed with the group',
              not registry._is_pid_alive(grandchild), f'pid {grandchild} still alive')


def test_active_cli_output_outlives_the_idle_timeout() -> None:
    script = (
        'import sys, time\n'
        'sys.stderr.write("e" * 100000); sys.stderr.flush()\n'
        'for part in "긴 작업 완료".encode("utf-8"):\n'
        '    sys.stdout.buffer.write(bytes([part])); sys.stdout.buffer.flush()\n'
        '    time.sleep(0.08)\n')
    started = time.monotonic()
    result = bridge._run_cli([sys.executable, '-B', '-c', script], STATE_ROOT,
                             dict(os.environ), timeout=0.5)
    check('active CLI output keeps a turn alive past its timeout',
          result.returncode == 0 and time.monotonic() - started > 0.5)
    check('retried communicates preserve partial UTF-8 output', result.stdout == '긴 작업 완료',
          repr(result.stdout))
    check('stderr is drained and preserved too', len(result.stderr) == 100000)


def test_transcript_only_activity_keeps_a_cli_alive() -> None:
    original = discovery.find_session
    with tempfile.TemporaryDirectory(prefix='cli-idle-') as store:
        path = store + '/transcript.jsonl'
        with open(path, 'w') as f:
            f.write('old transcript\n')
        discovery.find_session = lambda agent, sid: {'path': path}
        script = (
            'import sys, time\n'
            'for i in range(8):\n'
            '    with open(sys.argv[1], "a") as f: f.write("activity\\n")\n'
            '    time.sleep(0.12)\n'
            'print("final JSON result")\n')
        try:
            env = bridge._running_as(dict(os.environ), 'claude', 'peer-sid')
            result = bridge._run_cli([sys.executable, '-B', '-c', script, path], store,
                                     env, timeout=0.4)
            check('transcript writes keep an otherwise silent CLI alive',
                  result.returncode == 0 and result.stdout.strip() == 'final JSON result')
        finally:
            discovery.find_session = original


def test_a_fresh_codex_cli_watches_its_announced_transcript() -> None:
    original = (discovery.find_session, outbox.current_job)
    with tempfile.TemporaryDirectory(prefix='cli-new-idle-') as store:
        path = store + '/transcript.jsonl'
        looked_up = []

        def find(agent, sid):
            looked_up.append((agent, sid))
            return {'path': path} if sid == 'new-thread-id' and os.path.exists(path) else None

        discovery.find_session = find
        job = _job(outbox.Outbox(), 'placeholder', wants_reply=True)
        job.target_session_id = None
        outbox.current_job = lambda: job
        script = (
            'import sys, time\n'
            'print(\'{"type":"thread.started","thread_id":"new-thread-id"}\', flush=True)\n'
            'for i in range(8):\n'
            '    with open(sys.argv[1], "a") as f: f.write("activity\\n")\n'
            '    time.sleep(0.12)\n'
            'print(\'{"type":"turn.completed"}\')\n')
        try:
            result = bridge._run_cli([sys.executable, '-B', '-c', script, path], store,
                                     dict(os.environ), timeout=0.4)
            check('a fresh Codex CLI learns its exact thread id before the turn ends',
                  job.resolved_session_id == 'new-thread-id')
            check('and watches only that thread while stdout is silent',
                  result.returncode == 0 and looked_up
                  and all(pair == ('codex', 'new-thread-id') for pair in looked_up), str(looked_up))
        finally:
            discovery.find_session, outbox.current_job = original


def test_a_cli_timeout_is_recorded_as_stopped_work() -> None:
    original = (outbox.OUTBOX, discovery.peer_progress)
    box = outbox.Outbox()
    outbox.OUTBOX = box
    box.deliver = lambda job: bridge._run_cli(
        [sys.executable, '-B', '-c', 'import time; time.sleep(30)'], STATE_ROOT,
        dict(os.environ), timeout=job.timeout)
    discovery.peer_progress = lambda *a, **kw: {'answer': None, 'is_working': True}
    try:
        job = _job(box, 'idle-peer', wants_reply=True)
        job.timeout = 0.15
        delivery_id = box.submit(job)
        _drain(box)
        check('an idle-killed CLI records why it stopped',
              job.state == outbox.STATE_FAILED and job.is_killed_by_timeout
              and 'killed by bridge timeout' in job.error)
        check('its failure notice does not say it may still be working',
              'is no longer running' in bridge._build_notice_envelope(job, 3))
        for reader in (box, outbox.Outbox()):
            outbox.OUTBOX = reader
            report = bridge.delivery_report(delivery_id)
            check('memory and disk reports reject the killed transcript open turn',
                  report['delivery']['is_killed_by_timeout'] is True
                  and report['peer_transcript']['is_working'] is False
                  and report['peer_transcript']['transcript_has_open_turn'] is True)
        legacy = job.describe()
        legacy['delivery_id'] = 'req_1_legacykill'
        legacy.pop('is_killed_by_timeout')
        legacy['error'] = 'BridgeError: peer agent did not answer within 600s'
        outbox._write_record(legacy)
        report = bridge.delivery_report(legacy['delivery_id'])
        check('legacy fixed-timeout records are reported as killed too',
              report['delivery']['is_killed_by_timeout'] is True
              and report['peer_transcript']['is_working'] is False)
    finally:
        outbox.OUTBOX, discovery.peer_progress = original


def test_unrelated_transcript_activity_does_not_extend_a_cli_turn() -> None:
    original = discovery.find_session
    with tempfile.TemporaryDirectory(prefix='cli-unrelated-') as store:
        target = store + '/target.jsonl'
        unrelated = store + '/other.jsonl'
        with open(target, 'w') as f:
            f.write('frozen target transcript\n')
        discovery.find_session = lambda agent, sid: {'path': target}
        script = (
            'import sys, time\n'
            'print("initial activity", flush=True)\n'
            'for i in range(20):\n'
            '    with open(sys.argv[1], "a") as f: f.write("other session\\n")\n'
            '    time.sleep(0.08)\n')
        try:
            started = time.monotonic()
            try:
                bridge._run_cli([sys.executable, '-B', '-c', script, unrelated], store,
                                bridge._running_as(dict(os.environ), 'claude', 'peer-sid'),
                                timeout=0.3)
                check('a turn that becomes idle is killed despite unrelated session writes', False)
            except bridge.BridgeError as e:
                check('a turn that becomes idle is killed despite unrelated session writes',
                      'killed by bridge timeout' in str(e)
                      and time.monotonic() - started < 1.2 and os.path.getsize(unrelated) > 0)
        finally:
            discovery.find_session = original


def test_a_finished_cli_does_not_leave_pipe_holding_descendants() -> None:
    with tempfile.TemporaryDirectory(prefix='cli-exit-tree-') as store:
        marker = store + '/descendant.pid'
        script = (
            'import subprocess, sys, time\n'
            'child = subprocess.Popen([sys.executable, "-B", "-c", '
            '"import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(30)"])\n'
            'with open(sys.argv[1], "w") as f: f.write(str(child.pid))\n'
            'time.sleep(0.08)\n'
            'print("final answer", flush=True)\n')
        started = time.monotonic()
        result = bridge._run_cli([sys.executable, '-B', '-c', script, marker], store,
                                 dict(os.environ), timeout=0.4)
        child_pid = int(open(marker).read())
        deadline = time.monotonic() + 2
        while registry._is_pid_alive(child_pid) and time.monotonic() < deadline:
            time.sleep(0.02)
        check('a finished CLI preserves its result even if a tool still holds stdout',
              result.returncode == 0 and result.stdout.strip() == 'final answer'
              and time.monotonic() - started < 3)
        check('pipe-holding descendants are killed even if they ignore SIGTERM',
              not registry._is_pid_alive(child_pid))


def test_a_cli_stops_after_losing_its_exact_busy_lock() -> None:
    original = outbox.LEASE_RENEW_SECONDS
    outbox.LEASE_RENEW_SECONDS = 0.02
    box = outbox.Outbox()
    with tempfile.TemporaryDirectory(prefix='cli-lock-loss-') as store:
        marker = store + '/cli.pid'
        script = (
            'import os, sys, time\n'
            'with open(sys.argv[1], "w") as f: f.write(str(os.getpid()))\n'
            'while True:\n'
            '    print("active", flush=True); time.sleep(0.04)\n')
        box.deliver = lambda job: bridge._run_cli(
            [sys.executable, '-B', '-c', script, marker], store, dict(os.environ), job.timeout)
        job = _job(box, 'lock-loss-' + uuid_hex(), wants_reply=True)
        job.timeout = 0.4
        try:
            box.submit(job)
            deadline = time.monotonic() + 2
            while not os.path.exists(marker) and time.monotonic() < deadline:
                time.sleep(0.01)
            path = registry._lock_path('codex', job.target_session_id)
            with registry._lock_transition():
                record = json.load(open(path))
                record['started_at'] -= record['ttl_seconds'] + 1
                json.dump(record, open(path, 'w'))
            with registry.busy_lock('codex', job.target_session_id, 'replacement') as replacement:
                _drain(box)
                check('even an active CLI stops when it loses ownership of its session lock',
                      job.state == outbox.STATE_FAILED and job.is_lock_lost
                      and job.is_stopped_after_lock_loss
                      and not registry._is_pid_alive(int(open(marker).read())))
                check('the lost owner cannot release or overwrite its replacement lock',
                      registry.read_busy_lock('codex', job.target_session_id)['token'] == replacement)
                check('lock loss is persisted instead of a stale running record',
                      outbox.read_record(job.delivery_id)['is_stopped_after_lock_loss'] is True)
        finally:
            outbox.LEASE_RENEW_SECONDS = original


# ------------------------------- sub-agent threads must never receive a relay

def test_subagent_threads_are_rejected() -> None:
    from cross_agent_mcp.appserver_shim import CodexAppServerShim

    accepts = CodexAppServerShim._accepts_direct_input
    check('a plain panel thread accepts direct input', accepts({'id': 'a'}))
    check('a thread with a parent is a sub-agent',
          not accepts({'id': 'b', 'parentThreadId': 'a'}))
    check('a thread with an agent nickname is a sub-agent',
          not accepts({'id': 'c', 'agentNickname': 'Turing'}))
    check('a thread with an agent role is a sub-agent',
          not accepts({'id': 'd', 'agentRole': 'reviewer'}))
    check('an explicit canAcceptDirectInput=false is honoured',
          not accepts({'id': 'e', 'canAcceptDirectInput': False}))

    # a notification must never be able to introduce an unvetted thread
    shim = CodexAppServerShim.__new__(CodexAppServerShim)
    shim.threads = {}
    shim.injections = {}
    shim.opens = {}
    shim.approvals = {}
    shim.item_threads = {}
    shim.open_turns = {}
    shim.state_lock = threading.Lock()
    shim.last_user_activity = 0.0
    shim.log = _quiet_log()

    shim._observe_from_server({'method': 'item/started',
                               'params': {'threadId': 'sub-agent-thread'}})
    check('a bare threadId in a notification does not create a target',
          'sub-agent-thread' not in shim.threads, str(shim.threads))

    shim._observe_from_server({'method': 'thread/started',
                               'params': {'thread': {'id': 'sub', 'parentThreadId': 'main'}}})
    check('thread/started for a sub-agent is ignored', 'sub' not in shim.threads, str(shim.threads))

    shim._observe_from_server({'method': 'thread/started',
                               'params': {'thread': {'id': 'main', 'cwd': '/w'}}})
    check('thread/started for a user thread is recorded', 'main' in shim.threads, str(shim.threads))

    # and only the extension's own thread-driving requests may register one
    shim._observe_from_client({'method': 'thread/read', 'params': {'threadId': 'peeked'}})
    check('an unrelated client request does not register a thread',
          'peeked' not in shim.threads, str(shim.threads))

    shim._observe_from_client({'method': 'turn/start', 'params': {'threadId': 'driven'}})
    check('a turn the extension started registers its thread',
          'driven' in shim.threads, str(shim.threads))


# ------------------- a new conversation is the last resort, never a silent one

def test_new_session_is_the_last_resort() -> None:
    from cross_agent_mcp import uihook

    calls = []
    originals = (uihook.is_enabled, uihook.find_live_session, uihook.find_panel_host,
                 discovery.find_active_session, discovery.find_session,
                 discovery.find_session_by_name, registry.get_pin)

    uihook.is_enabled = lambda: True
    uihook.find_panel_host = lambda agent: {'shim': {'pid': 1, 'socket': '/s'}}
    registry.get_pin = lambda agent, cwd: None

    def restore():
        (uihook.is_enabled, uihook.find_live_session, uihook.find_panel_host,
         discovery.find_active_session, discovery.find_session,
         discovery.find_session_by_name, registry.get_pin) = originals

    try:
        # an existing session on disk must win over opening a fresh conversation
        uihook.find_live_session = lambda agent, session_id=None: None
        discovery.find_active_session = lambda agent, scope, cwd, exclude=None: {
            'session_id': 'on-disk', 'source': 'discovery', 'cwd': '/w'}
        target = bridge._resolve_target('codex', None, 'cwd', '/w', False, [])
        check('an existing session outranks opening a new conversation',
              target.get('session_id') == 'on-disk', str(target))

        # only when nothing can be resumed anywhere
        discovery.find_active_session = lambda agent, scope, cwd, exclude=None: None
        target = bridge._resolve_target('codex', None, 'cwd', '/w', False, [])
        check('a new conversation is opened only when nothing exists',
              target.get('source') == 'ide-panel-new', str(target))

        # a named session that matches nothing must fail instead of starting over
        discovery.find_session = lambda agent, sid: None
        discovery.find_session_by_name = lambda agent, name, limit=500: None
        raised = ''
        try:
            bridge._resolve_target('codex', 'studio_v4_orginial', 'cwd', '/w', False, [])
        except bridge.BridgeError as e:
            raised = str(e)
        check('an unmatched session name fails loudly',
              'no codex session is named' in raised and 'no session was created' in raised,
              raised[:160])

        # a name that does match is resolved to its id
        discovery.find_session_by_name = lambda agent, name, limit=500: {
            'session_id': 'named-id', 'title': name, 'mtime': 0}
        calls.clear()

        def find_session(agent, sid):
            calls.append(sid)
            return {'session_id': sid} if sid == 'named-id' else None

        discovery.find_session = find_session
        target = bridge._resolve_target('codex', 'studio_v4_orginial', 'cwd', '/w', False, [])
        check('a conversation name resolves to its session',
              target.get('session_id') == 'named-id' and target.get('source') == 'name',
              str(target))
    finally:
        restore()


# --------------------------------------- which conversation tab a relay lands in

def test_the_receipt_says_who_chose_the_conversation() -> None:
    """The receipt is the contract, so it is what gets asserted - not the resolver behind it.

    A caller has only this to go on: a send that went where it asked and one that went
    wherever the human was looking are otherwise identical. Every way a target can be arrived
    at is checked here, including the two that produce no target object at all.
    """
    originals = (bridge.caller.detect_caller, bridge._own_session_id, bridge._resolve_target,
                 outbox.OUTBOX.submit, outbox.OUTBOX.await_outcome)
    bridge.caller.detect_caller = lambda: {'agent': config.AGENT_CLAUDE, 'chain': []}
    bridge._own_session_id = lambda agent: 'sender-sid'
    outbox.OUTBOX.submit = lambda job: 'dlv_receipt'
    outbox.OUTBOX.await_outcome = lambda job: None

    def receipt(selected_by, session_id='peer-sid', is_new_session=False, no_target=False):
        bridge._resolve_target = lambda *a, **kw: None if no_target else {
            'agent': config.AGENT_CODEX, 'session_id': session_id, 'cwd': None,
            'source': 'stub', 'ui_shim': None, 'selected_by': selected_by}
        return bridge.send_message(config.AGENT_CODEX, 'hello',
                                   is_new_session=is_new_session)

    try:
        for how, expected_flag in ((bridge.SELECTED_CALLER, True),
                                   (bridge.SELECTED_PIN, False),
                                   (bridge.SELECTED_PANEL_FOCUS, False),
                                   (bridge.SELECTED_DISCOVERY, False),
                                   (bridge.SELECTED_CREATED, False)):
            got = receipt(how)
            check(f'a {how} target is reported as {how}',
                  got.get('target_selected_by') == how, str(got.get('target_selected_by')))
            check(f'and caller_supplied_session_id is {expected_flag} for {how}',
                  got.get('caller_supplied_session_id') is expected_flag,
                  str(got.get('caller_supplied_session_id')))

        warned = receipt(bridge.SELECTED_PANEL_FOCUS, session_id='whichever-tab')
        check('an unaddressed relay warns, and names the session it actually reached',
              'whichever-tab' in (warned.get('warning') or ''), str(warned.get('warning')))
        for how in (bridge.SELECTED_CALLER, bridge.SELECTED_PIN):
            quiet = receipt(how)
            check(f'a {how} target draws no addressing warning',
                  'did not say which' not in (quiet.get('warning') or ''),
                  str(quiet.get('warning')))

        hosted = receipt(bridge.SELECTED_FORCED_NEW, session_id=None, is_new_session=True)
        check('a forced-new conversation a panel can host says forced-new',
              hosted.get('target_selected_by') == bridge.SELECTED_FORCED_NEW,
              str(hosted.get('target_selected_by')))

        # nothing could host it, so there is no target object to carry the label
        homeless = receipt(bridge.SELECTED_FORCED_NEW, is_new_session=True, no_target=True)
        check('and one nothing could host still says forced-new, not created',
              homeless.get('target_selected_by') == bridge.SELECTED_FORCED_NEW,
              str(homeless.get('target_selected_by')))

        ordinary = receipt(bridge.SELECTED_CREATED, no_target=True)
        check('while a conversation nobody asked for is created',
              ordinary.get('target_selected_by') == bridge.SELECTED_CREATED,
              str(ordinary.get('target_selected_by')))

        # `delivery` says how the message travels, and a fresh CLI session is not a resume.
        # Forcing one is not the only way to get one: ordinary resolution that finds no
        # session and no panel starts one too, and reporting that as `cli-resume` describes a
        # conversation being continued when none existed - which is also what the stale-target
        # warning keys on, so it could then warn that a session yet to exist looks retired.
        check('a forced-new conversation with no panel travels as a new CLI session',
              receipt(bridge.SELECTED_FORCED_NEW, is_new_session=True,
                      no_target=True).get('delivery') == 'cli-new-session',
              str(receipt(bridge.SELECTED_FORCED_NEW, is_new_session=True,
                          no_target=True).get('delivery')))
        unforced = receipt(bridge.SELECTED_CREATED, no_target=True)
        check('and so does one nobody forced, where nothing existed to resume',
              unforced.get('delivery') == 'cli-new-session', str(unforced.get('delivery')))
        check('while a session that does exist is still a resume',
              receipt(bridge.SELECTED_CALLER).get('delivery') == 'cli-resume',
              str(receipt(bridge.SELECTED_CALLER).get('delivery')))
    finally:
        (bridge.caller.detect_caller, bridge._own_session_id, bridge._resolve_target,
         outbox.OUTBOX.submit, outbox.OUTBOX.await_outcome) = originals


def test_an_unaddressed_relay_says_it_was_aimed_by_the_human() -> None:
    """A send with no session_id is addressed by panel focus, and must say so.

    A relay that names no session lands in whichever conversation tab the human most recently
    typed into. That is a reasonable convenience when someone is watching, and a moving target
    for anything else: a status update in an ongoing exchange was delivered into an unrelated
    thread this way, which then began acting on it. The receipt is the only place that can say
    the address came from the human rather than from the caller.
    """
    from cross_agent_mcp import uihook

    now = time.time()
    shim = {'agent': 'codex', 'pid': 1, 'socket': '/s1', 'ancestors': [99], 'started_at': now}
    status = {'ok': True, 'last_user_activity': now - 5,
              'sessions': [{'session_id': 'whatever-tab-is-open', 'cwd': '/w'}]}

    originals = (uihook.is_enabled, uihook.list_shims, uihook.process_ancestry,
                 uihook.read_status, uihook._transcript_mtime, discovery.find_session)
    uihook.is_enabled = lambda: True
    uihook.list_shims = lambda agent=None: [shim] if agent in (None, 'codex') else []
    uihook.process_ancestry = lambda pid, depth=12: [99]
    uihook.read_status = lambda s: status
    uihook._transcript_mtime = lambda agent, session_id: now - 10
    discovery.find_session = lambda agent, session_id: (
        {'agent': agent, 'session_id': session_id, 'cwd': '/w', 'mtime': now}
        if session_id == 'whatever-tab-is-open' else None)
    try:
        unaddressed = bridge._resolve_target('codex', None, 'cwd', '/w', False, [])
        addressed = bridge._resolve_target('codex', 'whatever-tab-is-open', 'cwd', '/w',
                                           False, [])
    finally:
        (uihook.is_enabled, uihook.list_shims, uihook.process_ancestry,
         uihook.read_status, uihook._transcript_mtime, discovery.find_session) = originals

    check('a relay naming no session is recorded as aimed by panel focus',
          (unaddressed or {}).get('selected_by') == bridge.SELECTED_PANEL_FOCUS,
          str(unaddressed and unaddressed.get('selected_by')))
    check('and one naming a session is recorded as the caller\'s own address',
          (addressed or {}).get('selected_by') == bridge.SELECTED_CALLER,
          str(addressed and addressed.get('selected_by')))
    check('panel focus is not treated as an address the caller chose',
          bridge.SELECTED_PANEL_FOCUS in bridge.UNADDRESSED_SELECTIONS
          and bridge.SELECTED_CALLER not in bridge.UNADDRESSED_SELECTIONS)
    check('both reached the same conversation, so only the addressing differs',
          (unaddressed or {}).get('session_id') == (addressed or {}).get('session_id')
          == 'whatever-tab-is-open')


def test_the_resolver_labels_a_pin_a_disk_find_and_a_fresh_start() -> None:
    """The labels nothing reaches through the real resolver.

    The receipt check stubs `_resolve_target`, so it pins what the receipt does with a label
    rather than which label the resolver assigns, and the addressing check covers `caller`
    and `panel-focus` only. That left the rest free to be reported as each other - a pin
    read as `caller` would claim the call named a session it never named - with nothing
    failing. `_new_panel_conversation` is stubbed because it is a leaf the resolver calls,
    not the unit under test.
    """
    from cross_agent_mcp import uihook

    now = time.time()
    pinned_session = {'agent': 'codex', 'session_id': 'pinned-sid', 'cwd': '/w', 'mtime': now}
    disk_session = {'agent': 'codex', 'session_id': 'on-disk-sid', 'cwd': '/w', 'mtime': now}
    fresh_panel = {'agent': 'codex', 'session_id': None, 'cwd': None,
                   'source': 'ide-panel-new', 'ui_shim': '/s1', 'mtime': now}

    originals = (uihook.is_enabled, registry.get_pin, discovery.find_session,
                 discovery.find_active_session, bridge._new_panel_conversation)
    uihook.is_enabled = lambda: False
    discovery.find_session = lambda agent, sid: (
        dict(pinned_session) if sid == 'pinned-sid' else None)
    bridge._new_panel_conversation = lambda agent: dict(fresh_panel)
    try:
        discovery.find_active_session = (
            lambda agent, scope, cwd, exclude=None: dict(disk_session))
        registry.get_pin = lambda agent, cwd: {'session_id': 'pinned-sid', 'is_sticky': True}
        pinned = bridge._resolve_target('codex', None, 'cwd', '/w', False, [])

        registry.get_pin = lambda agent, cwd: None
        discovered = bridge._resolve_target('codex', None, 'cwd', '/w', False, [])

        discovery.find_active_session = lambda agent, scope, cwd, exclude=None: None
        created = bridge._resolve_target('codex', None, 'cwd', '/w', False, [])
        forced = bridge._resolve_target('codex', None, 'cwd', '/w', True, [])
    finally:
        (uihook.is_enabled, registry.get_pin, discovery.find_session,
         discovery.find_active_session, bridge._new_panel_conversation) = originals

    check('a sticky pin the caller never named is recorded as a pin',
          (pinned or {}).get('selected_by') == bridge.SELECTED_PIN,
          str(pinned and pinned.get('selected_by')))
    check('and the conversation it reached is the pinned one, sourced as a pin',
          (pinned or {}).get('session_id') == 'pinned-sid'
          and (pinned or {}).get('source') == 'pin',
          f"{pinned and pinned.get('session_id')} {pinned and pinned.get('source')}")
    check('a session found on disk is recorded as discovery',
          (discovered or {}).get('selected_by') == bridge.SELECTED_DISCOVERY,
          str(discovered and discovered.get('selected_by')))
    check('and it reached the session discovery turned up',
          (discovered or {}).get('session_id') == 'on-disk-sid',
          str(discovered and discovered.get('session_id')))
    check('a conversation opened because nothing could be resumed is recorded as created',
          (created or {}).get('selected_by') == bridge.SELECTED_CREATED,
          str(created and created.get('selected_by')))
    check('and one opened because the caller asked for a new one is recorded as forced-new',
          (forced or {}).get('selected_by') == bridge.SELECTED_FORCED_NEW,
          str(forced and forced.get('selected_by')))
    check('so the two fresh conversations are told apart by the request, not by the panel '
          'they came from',
          (created or {}).get('source') == (forced or {}).get('source') == 'ide-panel-new',
          f"{created and created.get('source')} {forced and forced.get('source')}")


# ------------------------------------------------- strict addressing

PINNED_SID = '0a1b2c3d-0000-4000-8000-00000000c0de'
DISK_SID = '0a1b2c3d-0000-4000-8000-0000000d15c0'


def _strict_send(is_strict: bool, is_pinned: bool, sender: str = config.AGENT_CLAUDE,
                 **kwargs) -> dict:
    """send_message through the real resolver, with only the session store and the outbox
    stood in. Says whether it was refused, how often resolution was reached, what was handed
    to the outbox and how many hops the conversation spent."""
    from cross_agent_mcp import uihook

    cwd = os.path.realpath(tempfile.mkdtemp(prefix='strict-', dir=STATE_ROOT))
    conversation_id = 'conv_strict_' + os.urandom(4).hex()
    now = time.time()
    sessions = {sid: {'agent': 'codex', 'session_id': sid, 'cwd': cwd, 'mtime': now}
                for sid in (PINNED_SID, DISK_SID)}
    outcome = {'resolved': 0, 'submitted': []}
    real_resolve = bridge._resolve_target

    def counting_resolve(*args, **kw):
        outcome['resolved'] += 1
        return real_resolve(*args, **kw)

    if is_pinned:
        registry.set_pin('codex', cwd, PINNED_SID, cwd, is_sticky=True)
    originals = (bridge.caller.detect_caller, bridge._own_session_id, bridge._resolve_target,
                 uihook.is_enabled, discovery.find_session, discovery.find_active_session,
                 outbox.OUTBOX.submit, outbox.OUTBOX.await_outcome,
                 config.REQUIRE_EXPLICIT_TARGET)
    bridge.caller.detect_caller = lambda: {'agent': sender, 'chain': []}
    bridge._own_session_id = lambda agent: 'sender-sid'
    bridge._resolve_target = counting_resolve
    uihook.is_enabled = lambda: False
    discovery.find_session = lambda agent, sid: dict(sessions[sid]) if sid in sessions else None
    discovery.find_active_session = (
        lambda agent, scope, cwd, exclude=None: dict(sessions[DISK_SID]))
    outbox.OUTBOX.submit = lambda job: outcome['submitted'].append(job) or 'dlv_strict'
    outbox.OUTBOX.await_outcome = lambda job: None
    config.REQUIRE_EXPLICIT_TARGET = is_strict
    try:
        outcome['receipt'] = bridge.send_message(config.AGENT_CODEX, 'hello', cwd=cwd,
                                                 conversation_id=conversation_id, **kwargs)
    except bridge.BridgeError as e:
        outcome['refusal'] = str(e)
    finally:
        (bridge.caller.detect_caller, bridge._own_session_id, bridge._resolve_target,
         uihook.is_enabled, discovery.find_session, discovery.find_active_session,
         outbox.OUTBOX.submit, outbox.OUTBOX.await_outcome,
         config.REQUIRE_EXPLICIT_TARGET) = originals
    outcome['hops'] = registry.get_conversation(conversation_id).get('hops', 0)
    return outcome


def test_strict_mode_refuses_a_send_that_does_not_name_its_target() -> None:
    """Under CROSS_AGENT_REQUIRE_EXPLICIT_TARGET only what the call itself says picks a target.

    Measured against the same call with the mode off, which the real resolver delivers where
    the pin points - so a refusal here is the mode's doing, not a pin nobody found.
    """
    lenient = _strict_send(False, True)
    receipt = lenient.get('receipt') or {}
    check('without the mode, a send naming nothing goes where the pin points',
          receipt.get('target_selected_by') == bridge.SELECTED_PIN
          and receipt.get('target_session_id') == PINNED_SID,
          str(lenient.get('refusal') or receipt.get('target_selected_by')))

    for label, kwargs in (('naming nothing', {}), ('with an empty session_id', {'session_id': ''}),
                          ('with a whitespace-only session_id', {'session_id': '   '})):
        strict = _strict_send(True, True, **kwargs)
        check(f'under the mode, a send {label} is refused although a pin exists',
              config.ENV_REQUIRE_EXPLICIT_TARGET in (strict.get('refusal') or '')
              and 'receipt' not in strict, str(strict.get('receipt', {}).get('target_selected_by')))
        check(f'and a send {label} is refused before resolution: nothing looked up, queued '
              'or spent',
              strict['resolved'] == 0 and not strict['submitted'] and strict['hops'] == 0,
              f"resolved={strict['resolved']} queued={len(strict['submitted'])} "
              f"hops={strict['hops']}")

    refusal = _strict_send(True, True).get('refusal') or ''
    check('the refusal says what to pass: an id, what one looks like, or an exact name',
          'list_agent_sessions' in refusal and 'new_session=true' in refusal
          and bridge.EXAMPLE_SESSION_ID in refusal and 'match exactly' in refusal, refusal)
    check('and that a pin did not count', 'pin_agent_session does not count' in refusal, refusal)
    check('an omitted session_id is not told it was blank', 'was blank' not in refusal, refusal)
    blank = _strict_send(True, False, session_id='  ').get('refusal') or ''
    check('but a blank one is', 'session_id was blank' in blank, blank)

    named = _strict_send(True, True, session_id=PINNED_SID)
    receipt = named.get('receipt') or {}
    check('a send naming a session passes the mode, addressed by the caller',
          receipt.get('target_selected_by') == bridge.SELECTED_CALLER
          and len(named['submitted']) == 1 and named['hops'] == 1,
          str(named.get('refusal') or receipt.get('target_selected_by')))
    fresh = _strict_send(True, True, is_new_session=True)
    receipt = fresh.get('receipt') or {}
    check('and so does one asking for a new conversation',
          receipt.get('target_selected_by') == bridge.SELECTED_FORCED_NEW
          and len(fresh['submitted']) == 1,
          str(fresh.get('refusal') or receipt.get('target_selected_by')))

    for is_strict in (True, False):
        spaced = _strict_send(is_strict, False, session_id='   ', is_new_session=True)
        receipt = spaced.get('receipt') or {}
        check(f'{"under" if is_strict else "without"} the mode, a whitespace-only session_id '
              'with new_session=true asks for a new conversation rather than conflicting',
              receipt.get('target_selected_by') == bridge.SELECTED_FORCED_NEW
              and len(spaced['submitted']) == 1,
              str(spaced.get('refusal') or receipt.get('target_selected_by')))
    same = _strict_send(False, False, sender=config.AGENT_CODEX, session_id='   ',
                        is_new_session=True)
    check('and the same-agent guard still refuses it, as it would with no session_id at all',
          'refusing to relay' in (same.get('refusal') or '') and not same['submitted'],
          str(same.get('refusal') or (same.get('receipt') or {}).get('target_selected_by')))

    unspaced = _strict_send(False, True, session_id='   ')
    receipt = unspaced.get('receipt') or {}
    check('without the mode, a whitespace-only session_id with no new_session reaches the pin '
          'like naming nothing does, instead of failing as a name that matches nothing',
          receipt.get('target_selected_by') == bridge.SELECTED_PIN
          and receipt.get('target_session_id') == PINNED_SID,
          str(unspaced.get('refusal') or receipt.get('target_selected_by')))

    unaddressed = _strict_send(False, False)
    receipt = unaddressed.get('receipt') or {}
    check('with the mode off, a send naming nothing is still delivered by discovery, and warned',
          receipt.get('target_selected_by') == bridge.SELECTED_DISCOVERY
          and 'You did not say which' in (receipt.get('warning') or ''),
          str(unaddressed.get('refusal') or receipt.get('target_selected_by')))


def test_the_strict_flag_is_on_for_anything_but_an_explicit_off() -> None:
    """A safety setting a typo leaves silently off is worse than none."""
    name = config.ENV_REQUIRE_EXPLICIT_TARGET
    for raw in (None, '', '0', 'false', 'No', ' off '):
        with _environ(**{name: raw}):
            check(f'{raw!r} leaves the mode off', config.get_env_flag(name) is False)
    for raw in ('1', 'true', 'YES', 'on', 'ture', '2'):
        with _environ(**{name: raw}):
            check(f'{raw!r} turns it on', config.get_env_flag(name) is True)


def test_a_strict_bridge_hands_the_setting_to_the_cli_it_starts() -> None:
    with _environ(**{config.ENV_REQUIRE_EXPLICIT_TARGET: '1'}):
        env = bridge._child_env('conv_env', 1, 'claude', [])
    check('a CLI a strict bridge starts gets the setting in its environment',
          env.get(config.ENV_REQUIRE_EXPLICIT_TARGET) == '1',
          str(env.get(config.ENV_REQUIRE_EXPLICIT_TARGET)))


# ------------------------------------------------- headless CLI disabled

def _headless_send(is_disabled: bool, panel_ids=(), is_pinned: bool = False,
                   can_open_new: bool = False, **kwargs) -> dict:
    """send_message through the real resolver and `_run_cli`'s caller, with the session store,
    the panels and the outbox stood in. `panel_ids` are the sessions an editor panel holds.
    Says whether it was refused, what was handed to the outbox, and how many hops it spent."""
    from cross_agent_mcp import uihook

    cwd = os.path.realpath(tempfile.mkdtemp(prefix='headless-', dir=STATE_ROOT))
    conversation_id = 'conv_headless_' + os.urandom(4).hex()
    now = time.time()
    sessions = {sid: {'agent': 'codex', 'session_id': sid, 'cwd': cwd, 'mtime': now}
                for sid in (PINNED_SID, DISK_SID)}
    shim = {'pid': 4243, 'socket': STATE_ROOT + '/headless-panel.sock'}
    outcome = {'submitted': []}

    def panel(agent, wanted, exclude):
        sid = wanted or (panel_ids[0] if panel_ids else None)
        if sid is None or sid not in panel_ids:
            return None
        return {'agent': agent, 'session_id': sid, 'cwd': cwd, 'source': 'ide-panel',
                'ui_shim': shim, 'is_active': True, 'mtime': now}

    def new_host(agent):
        if not can_open_new:
            return None
        return {'agent': agent, 'session_id': None, 'cwd': None, 'source': 'ide-panel-new',
                'ui_shim': shim, 'is_active': True, 'mtime': now}

    if is_pinned:
        registry.set_pin('codex', cwd, PINNED_SID, cwd, is_sticky=True)
    originals = (bridge.caller.detect_caller, bridge._own_session_id, bridge._panel_session,
                 bridge._new_panel_conversation, uihook.is_enabled, discovery.find_session,
                 discovery.find_active_session, outbox.OUTBOX.submit,
                 outbox.OUTBOX.await_outcome, config.DISABLE_HEADLESS)
    bridge.caller.detect_caller = lambda: {'agent': config.AGENT_CLAUDE, 'chain': []}
    bridge._own_session_id = lambda agent: 'sender-sid'
    bridge._panel_session = panel
    bridge._new_panel_conversation = new_host
    uihook.is_enabled = lambda: True
    discovery.find_session = lambda agent, sid: dict(sessions[sid]) if sid in sessions else None
    discovery.find_active_session = (
        lambda agent, scope, cwd, exclude=None: dict(sessions[DISK_SID]))
    outbox.OUTBOX.submit = lambda job: outcome['submitted'].append(job) or 'dlv_headless'
    outbox.OUTBOX.await_outcome = lambda job: None
    config.DISABLE_HEADLESS = is_disabled
    try:
        outcome['receipt'] = bridge.send_message(config.AGENT_CODEX, 'hello', cwd=cwd,
                                                 conversation_id=conversation_id, **kwargs)
    except bridge.BridgeError as e:
        outcome['refusal'] = str(e)
    finally:
        (bridge.caller.detect_caller, bridge._own_session_id, bridge._panel_session,
         bridge._new_panel_conversation, uihook.is_enabled, discovery.find_session,
         discovery.find_active_session, outbox.OUTBOX.submit, outbox.OUTBOX.await_outcome,
         config.DISABLE_HEADLESS) = originals
    outcome['hops'] = registry.get_conversation(conversation_id).get('hops', 0)
    return outcome


def test_disabled_headless_refuses_every_send_a_panel_does_not_hold() -> None:
    """With the setting on, only a panel can carry a delivery - and a session that is named,
    pinned or merely found on disk is not one just because it exists.

    `CROSS_AGENT_UI_HOOK=require` let exactly the named and pinned cases through: they are
    resolved from the session store, and the CLI resumed them beside the editor's own panel.
    """
    control = _headless_send(False, session_id=DISK_SID)
    receipt = control.get('receipt') or {}
    check('without the setting, a named session no panel holds is resumed over the CLI',
          receipt.get('delivery') == 'cli-resume' and len(control['submitted']) == 1,
          str(control.get('refusal') or receipt.get('delivery')))

    cases = (
        ('names a session no panel holds', {'session_id': DISK_SID}, {}),
        ('names nothing and finds a session only on disk', {}, {}),
        ('names nothing and a pin points at a session no panel holds', {}, {'is_pinned': True}),
        ('asks for a new conversation no panel can open', {'is_new_session': True}, {}),
    )
    for label, kwargs, options in cases:
        refused = _headless_send(True, **options, **kwargs)
        check(f'a send that {label} is refused',
              config.ENV_DISABLE_HEADLESS in (refused.get('refusal') or '')
              and 'receipt' not in refused, str(refused.get('refusal') or 'delivered'))
        check(f'and one that {label} queued nothing and spent no hop',
              not refused['submitted'] and refused['hops'] == 0,
              f"queued={len(refused['submitted'])} hops={refused['hops']}")

    refusal = _headless_send(True, session_id=DISK_SID).get('refusal') or ''
    check('the refusal says nothing was sent, names the session and what to do',
          'Nothing was sent' in refusal and DISK_SID in refusal
          and 'list_agent_sessions' in refusal, refusal)

    held = _headless_send(True, panel_ids=(DISK_SID,), session_id=DISK_SID)
    receipt = held.get('receipt') or {}
    check('a named session a panel holds is delivered into that panel',
          receipt.get('delivery') == 'ide-panel' and len(held['submitted']) == 1
          and held['hops'] == 1, str(held.get('refusal') or receipt.get('delivery')))
    focused = _headless_send(True, panel_ids=(DISK_SID,))
    receipt = focused.get('receipt') or {}
    check('so is the conversation the human is working in when nothing is named',
          receipt.get('delivery') == 'ide-panel' and len(focused['submitted']) == 1,
          str(focused.get('refusal') or receipt.get('delivery')))
    fresh = _headless_send(True, can_open_new=True, is_new_session=True)
    receipt = fresh.get('receipt') or {}
    check('and a new conversation a panel can open',
          receipt.get('delivery') == 'ide-panel' and len(fresh['submitted']) == 1,
          str(fresh.get('refusal') or receipt.get('delivery')))


def test_disabled_headless_starts_no_process_whatever_reached_it() -> None:
    """The refusal in `send_message` is the courtesy; `_run_cli` is the guarantee."""
    marker = STATE_ROOT + '/headless-marker-' + os.urandom(4).hex()
    command = [sys.executable, '-B', '-c', 'import sys; open(sys.argv[1], "w").close()', marker]
    original = config.DISABLE_HEADLESS
    try:
        config.DISABLE_HEADLESS = True
        try:
            bridge._run_cli(command, STATE_ROOT, dict(os.environ), timeout=10)
            check('_run_cli refuses to start a CLI', False, 'no error raised')
        except outbox.NotDeliveredError as e:
            check('_run_cli refuses to start a CLI, as a delivery that never landed',
                  config.ENV_DISABLE_HEADLESS in str(e), str(e))
        check('and the process it was asked for never ran', not os.path.exists(marker))

        config.DISABLE_HEADLESS = False
        bridge._run_cli(command, STATE_ROOT, dict(os.environ), timeout=10)
        check('while with the setting off the same command runs', os.path.exists(marker))
    finally:
        config.DISABLE_HEADLESS = original
        with contextlib.suppress(OSError):
            os.remove(marker)

    # through a real outbox, so the record is what a sender would be told
    original = (outbox.OUTBOX, config.DISABLE_HEADLESS)
    box = outbox.Outbox()
    outbox.OUTBOX = box
    box.deliver = lambda job: bridge._run_cli(command, STATE_ROOT, dict(os.environ),
                                              timeout=job.timeout)
    try:
        config.DISABLE_HEADLESS = True
        job = _job(box, 'sid-headless', wants_reply=True)
        box.submit(job)
        _drain(box)
        check('a request that reaches the CLI is recorded as never delivered',
              job.state == outbox.STATE_FAILED and job.is_undelivered
              and config.ENV_DISABLE_HEADLESS in (job.error or ''),
              f'{job.state} undelivered={job.is_undelivered} {job.error}')
        check('and not retried into running anyway', not os.path.exists(marker))
    finally:
        outbox.OUTBOX, config.DISABLE_HEADLESS = original


def test_a_headless_disabled_bridge_hands_the_setting_to_the_cli_it_starts() -> None:
    """Nothing is started under it, but a nested server must not quietly be a lenient one."""
    with _environ(**{config.ENV_DISABLE_HEADLESS: '1'}):
        env = bridge._child_env('conv_headless_env', 1, 'claude', [])
    check('a child environment carries the setting',
          env.get(config.ENV_DISABLE_HEADLESS) == '1', str(env.get(config.ENV_DISABLE_HEADLESS)))


def test_a_session_id_that_matches_nothing_says_how_to_name_one() -> None:
    """Under the mode every send names its session, so a miss has to say how to name one."""
    originals = (bridge.caller.detect_caller, bridge._own_session_id, config.CLAUDE_PROJECTS_DIR)
    bridge.caller.detect_caller = lambda: {'agent': config.AGENT_CODEX, 'chain': []}
    bridge._own_session_id = lambda agent: 'sender-sid'
    missed = {}
    with tempfile.TemporaryDirectory(prefix='claude-near-') as root:
        project = root + '/projects/-w'
        os.makedirs(project)
        _write_claude_transcript(project + '/0a1b2c3d-0000-4000-8000-00000000a11e.jsonl',
                                 ['strict review of the bridge'], 'hello')
        config.CLAUDE_PROJECTS_DIR = root + '/projects/'
        try:
            for label, value in (('name', 'no-such-session-' + os.urandom(3).hex()),
                                 ('id', '0a1b2c3d-0000-4000-8000-0000deadbeef'),
                                 ('near', 'strict review')):
                try:
                    bridge.send_message(config.AGENT_CLAUDE, 'hello', session_id=value)
                    missed[label] = ''
                except bridge.BridgeError as e:
                    missed[label] = str(e)
        finally:
            (bridge.caller.detect_caller, bridge._own_session_id,
             config.CLAUDE_PROJECTS_DIR) = originals

    check('a near miss is offered the titles containing it, and told what an id looks like',
          "Titles containing it: 'strict review of the bridge'" in missed['near']
          and 'pass one of these in full' in missed['near']
          and bridge.EXAMPLE_SESSION_ID in missed['near'], missed['near'])
    check('a value that is not an id is told what one looks like, and that names match exactly',
          'not a session id' in missed['name'] and bridge.EXAMPLE_SESSION_ID in missed['name']
          and 'Names match exactly' in missed['name'], missed['name'])
    check('an id that matches nothing is told only that',
          'has the id' in missed['id'] and 'not a session id' not in missed['id'], missed['id'])
    check('and neither sent nor created anything',
          all('Nothing was sent and no session was created' in m for m in missed.values()),
          str(missed))


# ------------------------------- a delivery lives and dies with the server that carries it

@contextlib.contextmanager
def _environ(**changes):
    """Set (or, given None, remove) environment variables for the block, then put them back."""
    saved = {name: os.environ.get(name) for name in changes}
    try:
        for name, value in changes.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value
        yield
    finally:
        for name, value in saved.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value


def _send_receipt(ui_shim=None, mtime=None, target_id='peer-sid') -> dict:
    """What send_message hands back for a target it has already resolved to."""
    originals = (bridge.caller.detect_caller, bridge._own_session_id, bridge._resolve_target,
                 outbox.OUTBOX.submit, outbox.OUTBOX.await_outcome)
    bridge.caller.detect_caller = lambda: {'agent': config.AGENT_CLAUDE, 'chain': []}
    bridge._own_session_id = lambda agent: 'sender-sid'
    bridge._resolve_target = lambda *a, **kw: {
        'agent': config.AGENT_CODEX, 'session_id': target_id, 'cwd': None, 'source': 'stub',
        'ui_shim': ui_shim, 'selected_by': bridge.SELECTED_CALLER, 'mtime': mtime}
    outbox.OUTBOX.submit = lambda job: 'dlv_receipt'
    outbox.OUTBOX.await_outcome = lambda job: None
    try:
        return bridge.send_message(config.AGENT_CODEX, 'hello')
    finally:
        (bridge.caller.detect_caller, bridge._own_session_id, bridge._resolve_target,
         outbox.OUTBOX.submit, outbox.OUTBOX.await_outcome) = originals


def test_a_bridge_started_turn_is_told_its_delivery_ends_with_it() -> None:
    """The receipt told every sender to finish and report - the one thing that loses the delivery
    for a turn the bridge started, whose server carries it and exits when the turn ends. An
    incident: a request sent from such a turn was accepted, the turn ended fourteen seconds
    later, and the peer's turn was stopped mid-work with nobody told."""
    panel_shim = {'socket': '/s', 'agent': 'codex', 'pid': 1}
    with _environ(**{config.ENV_CONVERSATION_ID: 'conv_bridge_turn'}):
        by_cli = _send_receipt()
        by_panel = _send_receipt(ui_shim=panel_shim)
    editor = _send_receipt()

    warning = by_cli.get('warning') or ''
    check('a bridge-started turn delivering by CLI resume is warned the peer stops with it',
          'child of it' in warning and 'stopped mid-work' in warning, warning[:90])
    check('and is no longer told to finish what it is doing and report',
          'finish what you are doing' not in by_cli['note']
          and 'Read the warning' in by_cli['note'], by_cli['note'][:90])
    panel_warning = by_panel.get('warning') or ''
    check('delivering into a panel, it is warned the answer cannot be pushed back instead',
          'cannot be pushed back' in panel_warning and 'child of it' not in panel_warning,
          panel_warning[:90])
    check('a session in an editor panel gets neither the warning nor the changed note',
          'turn the bridge started' not in (editor.get('warning') or '')
          and 'finish what you are doing' in editor['note'], str(editor.get('warning')))


def test_the_receipt_says_how_long_the_target_has_been_idle() -> None:
    """A CLI resume of a session nobody has touched for days starts a turn nobody is watching."""
    now = time.time()
    panel_shim = {'socket': '/s', 'agent': 'codex', 'pid': 1}
    stale_cli = _send_receipt(mtime=now - 3 * 86400)
    stale_panel = _send_receipt(ui_shim=panel_shim, mtime=now - 3 * 86400)
    recent = _send_receipt(mtime=now - 60)
    unknown = _send_receipt(mtime=None)

    idle = stale_cli.get('target_last_activity_seconds_ago')
    check('the receipt reports how long the target has been idle',
          idle is not None and abs(idle - 3 * 86400) < 30, str(idle))
    check('a session idle for days, resumed over the CLI, is flagged',
          'last active 72h ago' in (stale_cli.get('warning') or ''), str(stale_cli.get('warning')))
    check('one open in a panel is not: it is plainly alive',
          'last active' not in (stale_panel.get('warning') or '')
          and stale_panel.get('target_last_activity_seconds_ago') is not None)
    check('and a recently active one is reported without a warning',
          55 <= (recent.get('target_last_activity_seconds_ago') or 0) <= 90
          and 'last active' not in (recent.get('warning') or ''),
          str(recent.get('target_last_activity_seconds_ago')))
    check('an unknown time is reported as unknown, not as zero',
          unknown.get('target_last_activity_seconds_ago') is None)


def test_a_bridge_started_turn_knows_which_session_it_is() -> None:
    """Sender identity came from the most recently active session in the server's directory when
    no panel hosted it - so a turn the bridge started was reported as whoever else was busy
    there, and the peer's answer was addressed to that session instead."""
    import subprocess
    from cross_agent_mcp import uihook

    resumed = '11111111-2222-4333-8444-555555555555'
    captured = {}

    class _Captured(Exception):
        pass

    def fake_run_cli(command, cwd, env, timeout):
        captured['command'], captured['env'] = command, env
        result = {'type': 'result', 'result': 'ok', 'session_id': resumed}
        return subprocess.CompletedProcess(command, 0, json.dumps(result) + '\n', '')

    def capture_only(command, cwd, env, timeout):
        captured['env'] = env
        raise _Captured()

    originals = (bridge._run_cli, uihook.is_enabled, uihook.find_own_session,
                 discovery.find_active_session)
    try:
        bridge._run_cli = fake_run_cli
        bridge._call_claude('hi', resumed, '/w', {'KEEP': '1'}, 30)
        told_id = captured['env'].get(config.ENV_SELF_SESSION)
        check('a resumed Claude turn is told which session it is running as',
              told_id == f'claude:{resumed}' and captured['env'].get('KEEP') == '1', str(told_id))

        bridge._call_claude('hi', None, '/w', {}, 30)
        created = captured['command'][captured['command'].index('--session-id') + 1]
        check('and so is one the bridge creates, under the id it chose for it',
              captured['env'].get(config.ENV_SELF_SESSION) == f'claude:{created}', created)

        bridge._run_cli = capture_only
        for session_id, expected in ((resumed, f'codex:{resumed}'), (None, None)):
            try:
                bridge._call_codex('hi', session_id, '/w', {}, 30)
            except _Captured:
                pass
            check(f'a Codex turn resuming {session_id!r} is told '
                  f'{expected!r}', captured['env'].get(config.ENV_SELF_SESSION) == expected,
                  str(captured['env'].get(config.ENV_SELF_SESSION)))

        with _environ(**{config.ENV_SELF_SESSION: f'claude:{resumed}'}):
            inherited = bridge._child_env('conv_x', 1, 'claude', [])
        check('a child never inherits its parent\'s identity',
              config.ENV_SELF_SESSION not in inherited)

        uihook.is_enabled = lambda: True
        uihook.find_own_session = lambda agent: {'session_id': 'panel-sid'}
        discovery.find_active_session = lambda *a, **kw: {'session_id': 'guessed-sid'}
        with _environ(**{config.ENV_SELF_SESSION: f'claude:{resumed}'}):
            declared = bridge._own_session_id('claude')
        with _environ(**{config.ENV_SELF_SESSION: f'codex:{resumed}'}):
            other_agent = bridge._own_session_id('claude')
        with _environ(**{config.ENV_SELF_SESSION: 'claude:*'}):
            wildcard = bridge._own_session_id('claude')
        with _environ(**{config.ENV_SELF_SESSION: None}):
            from_panel = bridge._own_session_id('claude')
            uihook.is_enabled = lambda: False
            guessed = bridge._own_session_id('claude')
    finally:
        (bridge._run_cli, uihook.is_enabled, uihook.find_own_session,
         discovery.find_active_session) = originals

    check('the session the bridge started it as wins over the panel and over a guess',
          declared == resumed, str(declared))
    check('a codex started inside a Claude turn is not that Claude session',
          other_agent == 'panel-sid', str(other_agent))
    check('a value that is not a session id is ignored', wildcard == 'panel-sid', str(wildcard))
    check('with nothing declared, the panel still answers, then the guess',
          from_panel == 'panel-sid' and guessed == 'guessed-sid', f'{from_panel} {guessed}')


def _stop_a_carried_delivery(kind_wants_reply: bool, sender_panel):
    """Start a real child under a delivery, stop it the way a server exiting does, and report
    what happened to the delivery and who was told."""
    import subprocess
    from cross_agent_mcp import uihook

    job = outbox.Job(
        target_agent=config.AGENT_CLAUDE, target_session_id='66666666-7777-4888-8999-000000000000',
        payload='p', run_cwd='/w', pin_cwd='/w', env={}, timeout=60, ui_shim=None, title=None,
        conversation_id='conv_stopped', hop=2, sender_agent=config.AGENT_CLAUDE,
        sender_session_id='sender-sid', wants_reply=kind_wants_reply, summary='dispatch the work')
    job.state = outbox.STATE_DELIVERING
    job.started_at = time.time()
    outbox.persist(job)

    told = []
    originals = (bridge._panel_session, uihook.send, uihook.is_enabled)
    bridge._panel_session = lambda agent, session_id, exclude: sender_panel
    uihook.send = lambda text, shim, session_id, timeout, **kw: told.append(
        (session_id, text)) or {'ok': True}
    uihook.is_enabled = lambda: True

    def carry() -> None:
        outbox._current.job = job
        try:
            bridge._run_cli(['sleep', '60'], '/tmp', dict(os.environ), 60)
        finally:
            outbox._current.job = None

    worker = threading.Thread(target=carry, daemon=True)
    try:
        worker.start()
        deadline = time.time() + 10
        while time.time() < deadline and not bridge._LIVE_CHILDREN:
            time.sleep(0.02)
        child = bridge._LIVE_CHILDREN[0] if bridge._LIVE_CHILDREN else None
        bridge.terminate_live_children()
        worker.join(timeout=10)
    finally:
        (bridge._panel_session, uihook.send, uihook.is_enabled) = originals
    return job, child, told


def test_a_delivery_stopped_with_its_carrier_is_closed_on_the_record() -> None:
    """Stopping the peer on the way out is deliberate, and used to leave the record exactly as it
    was last written - delivering, no error - so it read as still in progress, to nobody's
    knowledge, for as long as nobody asked."""
    panel = {'ui_shim': {'socket': '/s', 'agent': 'claude', 'pid': 1}}
    job, child, told = _stop_a_carried_delivery(True, panel)
    record = outbox.read_record(job.delivery_id) or {}

    check('the peer\'s turn was stopped', child is not None and child.poll() is not None)
    check('the delivery is closed as failed, with the reason on it',
          job.state == outbox.STATE_FAILED and 'exited' in (job.error or '')
          and job.finished_at is not None, f'{job.state} {job.error}')
    check('and the record on disk says so, and says the peer was stopped',
          record.get('state') == outbox.STATE_FAILED
          and record.get('is_stopped_with_carrier') is True
          and 'exited' in (record.get('error') or ''), str(record)[:160])
    check('it no longer counts as in flight',
          not os.path.exists(outbox._record_path(job.delivery_id, is_finished=False))
          and outbox.describe_origin(record).get('is_orphaned') is False)
    check('a sender with a live panel is told, once, with the delivery id and the word stopped',
          len(told) == 1 and told[0][0] == 'sender-sid' and job.delivery_id in told[0][1]
          and 'STOPPED' in told[0][1], str([(sid, text[:60]) for sid, text in told]))

    _, _, told_nobody = _stop_a_carried_delivery(True, None)[0:3]
    check('a sender with no live panel is not told: reaching it would resume a session',
          told_nobody == [])
    reply_job, _, told_reply = _stop_a_carried_delivery(False, panel)
    check('a reply that was stopped is closed too, but announces nothing',
          reply_job.state == outbox.STATE_FAILED and told_reply == [])


def test_a_worker_does_not_overwrite_why_a_delivery_was_stopped() -> None:
    """The worker waiting on the child sees only that it exited. Recording that would replace the
    reason with less, and its recovery and notice would start work in a process on its way out."""
    box = outbox.Outbox()
    notices = []
    replies = []
    box.build_notice = lambda job: notices.append(job) or None
    box.build_reply = lambda job, reply: replies.append(job) or None
    reason = 'the server carrying this delivery (pid 1) exited, so the bridge stopped the peer'

    def deliver(job):
        outbox.settle_stopped(job, reason)
        raise RuntimeError('claude CLI returned no result (exit=-15)')

    box.deliver = deliver
    job = outbox.Job(
        target_agent=config.AGENT_CLAUDE, target_session_id=None, payload='p', run_cwd='/w',
        pin_cwd='/w', env={}, timeout=60, ui_shim=None, title=None,
        conversation_id='conv_worker', hop=1, sender_agent=config.AGENT_CLAUDE,
        sender_session_id='sender-sid', wants_reply=True, summary='work')
    box._run(job)

    check('the reason the delivery was stopped survives the worker', job.error == reason,
          str(job.error))
    check('the record on disk still carries it',
          (outbox.read_record(job.delivery_id) or {}).get('error') == reason)
    check('and no notice or reply is started from a process that is exiting',
          notices == [] and replies == [], f'{len(notices)} {len(replies)}')


def test_panel_session_selection() -> None:
    from cross_agent_mcp import uihook

    now = time.time()
    shims = [
        {'agent': 'claude', 'pid': 1, 'socket': '/s1', 'ancestors': [99], 'started_at': now - 300},
        {'agent': 'claude', 'pid': 2, 'socket': '/s2', 'ancestors': [99], 'started_at': now - 200},
        {'agent': 'claude', 'pid': 3, 'socket': '/s3', 'ancestors': [99], 'started_at': now - 100},
    ]
    statuses = {
        '/s1': {'ok': True, 'last_user_activity': 0,
                'sessions': [{'session_id': 'old-tab', 'cwd': '/w'}]},
        '/s2': {'ok': True, 'last_user_activity': now - 5,
                'sessions': [{'session_id': 'typed-tab', 'cwd': '/w'}]},
        '/s3': {'ok': True, 'last_user_activity': 0,
                'sessions': [{'session_id': 'newest-tab', 'cwd': '/w'}]},
    }
    transcripts = {'old-tab': now - 900, 'typed-tab': now - 900, 'newest-tab': now - 10}

    originals = (uihook.list_shims, uihook.process_ancestry,
                 uihook.read_status, uihook._transcript_mtime)
    uihook.list_shims = lambda agent=None: [s for s in shims if not agent or s['agent'] == agent]
    uihook.process_ancestry = lambda pid, depth=12: [99]
    uihook.read_status = lambda shim: statuses[shim['socket']]
    uihook._transcript_mtime = lambda agent, session_id: transcripts.get(session_id, 0.0)

    try:
        check('the tab the human typed into wins',
              uihook.find_live_session('claude')['session_id'] == 'typed-tab',
              str([s['session_id'] for s in uihook.find_live_sessions('claude')]))

        check('an explicit session id overrides the ordering',
              uihook.find_live_session('claude', 'old-tab')['session_id'] == 'old-tab')
        check('a session that is not open in any panel is not matched',
              uihook.find_live_session('claude', 'not-open') is None)

        # nobody has typed since the shims started: fall back to the freshest transcript
        statuses['/s2']['last_user_activity'] = 0
        check('with no observed input the freshest transcript wins',
              uihook.find_live_session('claude')['session_id'] == 'newest-tab',
              str([s['session_id'] for s in uihook.find_live_sessions('claude')]))

        # and with no evidence at all, the most recently opened tab
        for session_id in transcripts:
            transcripts[session_id] = 0.0
        check('with no evidence at all the newest tab wins',
              uihook.find_live_session('claude')['session_id'] == 'newest-tab')
    finally:
        (uihook.list_shims, uihook.process_ancestry,
         uihook.read_status, uihook._transcript_mtime) = originals


# ------------------------------------------------------ the outbox never blocks

def _job(box: outbox.Outbox, target_session_id, wants_reply=False, summary='msg'):
    return outbox.Job(
        target_agent=config.AGENT_CODEX, target_session_id=target_session_id,
        payload='hello', run_cwd='/tmp', pin_cwd='/tmp', env={}, timeout=5,
        ui_shim=None, title=None, conversation_id='conv_outbox', hop=1,
        sender_agent=config.AGENT_CLAUDE, sender_session_id='sender-sid',
        wants_reply=wants_reply, summary=summary)


def _drain(box: outbox.Outbox, deadline_seconds: float = 5.0) -> None:
    deadline = time.time() + deadline_seconds
    while time.time() < deadline and box.snapshot()['pending']:
        time.sleep(0.02)


def test_submit_does_not_block_the_caller() -> None:
    box = outbox.Outbox()
    released = threading.Event()

    def slow_deliver(job):
        released.wait(3)
        return {'session_id': job.target_session_id, 'reply': '', 'is_new_session': False}

    box.deliver = slow_deliver

    started = time.time()
    delivery_id = box.submit(_job(box, 'sid-slow'))
    elapsed = time.time() - started

    check('submit returns without waiting for the turn', elapsed < 0.5, f'{elapsed:.2f}s')
    check('submit hands back a delivery id', delivery_id.startswith('req_'), delivery_id)
    check('the delivery is reported as in flight',
          any(d['delivery_id'] == delivery_id for d in box.snapshot()['pending']))

    released.set()
    _drain(box)
    check('the delivery finishes on its own',
          box.find(delivery_id).state == outbox.STATE_DELIVERED)


def test_same_session_deliveries_are_serialised() -> None:
    box = outbox.Outbox()
    concurrent = []
    live = []
    guard = threading.Lock()

    def watching_deliver(job):
        with guard:
            live.append(job.delivery_id)
            concurrent.append(len(live))
        time.sleep(0.05)
        with guard:
            live.remove(job.delivery_id)
        return {'session_id': job.target_session_id, 'reply': '', 'is_new_session': False}

    box.deliver = watching_deliver
    for _ in range(4):
        box.submit(_job(box, 'sid-shared'))
    _drain(box)

    check('two turns never run on the same session at once',
          concurrent and max(concurrent) == 1, f'peak={max(concurrent) if concurrent else 0}')
    check('every queued delivery still ran', len(concurrent) == 4, str(len(concurrent)))


def test_different_sessions_deliver_in_parallel() -> None:
    box = outbox.Outbox()
    entered = threading.Barrier(2, timeout=3)
    failures = []

    def blocking_deliver(job):
        try:
            entered.wait()
        except threading.BrokenBarrierError:
            failures.append(job.delivery_id)
        return {'session_id': job.target_session_id, 'reply': '', 'is_new_session': False}

    box.deliver = blocking_deliver
    box.submit(_job(box, 'sid-a'))
    box.submit(_job(box, 'sid-b'))
    _drain(box)

    check('deliveries to different sessions are not serialised', not failures,
          f'barrier broke for {failures}')


def test_a_reply_is_delivered_back_and_stops_there() -> None:
    box = outbox.Outbox()
    delivered = []

    def echo_deliver(job):
        delivered.append((job.target_session_id, job.wants_reply))
        return {'session_id': job.target_session_id, 'reply': 'the answer',
                'is_new_session': False}

    box.deliver = echo_deliver
    box.build_reply = lambda job, reply: _job(box, job.sender_session_id, wants_reply=False,
                                              summary=reply)

    box.submit(_job(box, 'sid-peer', wants_reply=True))
    _drain(box)

    check('the request is delivered to the peer', ('sid-peer', True) in delivered)
    check('the answer is delivered back to the sender', ('sender-sid', False) in delivered)
    check('the answer does not trigger another answer', len(delivered) == 2, str(delivered))


def test_a_busy_session_is_waited_out_not_refused() -> None:
    box = outbox.Outbox()
    session_id = 'sid-busy-' + uuid_hex()
    attempts = []

    box.deliver = lambda job: (attempts.append(time.time()) or
                               {'session_id': job.target_session_id, 'reply': '',
                                'is_new_session': False})

    original_retry = outbox.BUSY_RETRY_SECONDS
    outbox.BUSY_RETRY_SECONDS = 0.05
    holder = threading.Event()

    def hold_the_lock():
        with registry.busy_lock(config.AGENT_CODEX, session_id, 'conv_other'):
            holder.set()
            time.sleep(0.3)

    keeper = threading.Thread(target=hold_the_lock, daemon=True)
    keeper.start()
    holder.wait(2)

    try:
        delivery_id = box.submit(_job(box, session_id))
        _drain(box)
        job = box.find(delivery_id)
        check('a session another process holds is waited out, not refused',
              job.state == outbox.STATE_DELIVERED, f'state={job.state} error={job.error}')
        check('the delivery ran only after the lock was released', len(attempts) == 1,
              str(len(attempts)))
    finally:
        outbox.BUSY_RETRY_SECONDS = original_retry
        keeper.join(timeout=2)


def test_another_window_is_reachable_only_when_named() -> None:
    """Auto-selection stays in this window; an explicitly named session is chased anywhere."""
    from cross_agent_mcp import uihook

    now = time.time()
    shims = [
        # this window: the extension host is pid 99, which our own chain shares
        {'agent': 'codex', 'pid': 1, 'socket': '/here', 'ancestors': [99], 'started_at': now},
        # another VS Code window: a different extension host entirely
        {'agent': 'codex', 'pid': 2, 'socket': '/there', 'ancestors': [77], 'started_at': now},
    ]
    statuses = {
        '/here': {'ok': True, 'last_user_activity': now - 5,
                  'sessions': [{'session_id': 'this-window', 'cwd': '/w'}]},
        '/there': {'ok': True, 'last_user_activity': now - 1,
                   'sessions': [{'session_id': 'other-window', 'cwd': '/w2'}]},
    }

    originals = (uihook.list_shims, uihook.process_ancestry,
                 uihook.read_status, uihook._transcript_mtime)
    uihook.list_shims = lambda agent=None: [s for s in shims if not agent or s['agent'] == agent]
    uihook.process_ancestry = lambda pid, depth=12: [99]
    uihook.read_status = lambda shim: statuses[shim['socket']]
    uihook._transcript_mtime = lambda agent, session_id: 0.0

    try:
        local_ids = [s['session_id'] for s in uihook.find_live_sessions('codex')]
        check('this window lists only its own tabs', local_ids == ['this-window'], str(local_ids))

        foreign_ids = [s['session_id'] for s in uihook.find_foreign_sessions('codex')]
        check('other windows are listed separately', foreign_ids == ['other-window'],
              str(foreign_ids))

        # the other window's tab was typed into more recently, so a heuristic that ignored
        # window boundaries would pick it - auto-selection must not
        check('auto-selection never leaves this window',
              uihook.find_live_session('codex')['session_id'] == 'this-window')

        named = uihook.find_live_session('codex', 'other-window')
        check('a named session in another window is found', named is not None)
        check('it is delivered through that window\'s own shim',
              named is not None and named['shim']['socket'] == '/there')
        check('it is marked as belonging to another window',
              named is not None and named.get('is_foreign_window') is True)

        check('a named session in this window still resolves locally',
              uihook.find_live_session('codex', 'this-window')['shim']['socket'] == '/here')
        check('a session open in no window at all is still unmatched',
              uihook.find_live_session('codex', 'nowhere') is None)
    finally:
        (uihook.list_shims, uihook.process_ancestry,
         uihook.read_status, uihook._transcript_mtime) = originals


def test_the_caller_identifies_its_own_session_exactly() -> None:
    """Who we are comes from the shim hosting us, never from a pin saying where to send."""
    from cross_agent_mcp import uihook

    now = time.time()
    shims = [
        # the shim this process is running under: its pid is in our own ancestry
        {'agent': 'claude', 'pid': 500, 'socket': '/mine', 'ancestors': [99], 'started_at': now},
        # a sibling tab in the same window - local, but not hosting us
        {'agent': 'claude', 'pid': 501, 'socket': '/sibling', 'ancestors': [99],
         'started_at': now},
    ]
    statuses = {
        '/mine': {'ok': True, 'last_user_activity': 0,
                  'sessions': [{'session_id': 'me', 'cwd': '/w'}]},
        '/sibling': {'ok': True, 'last_user_activity': now,
                     'sessions': [{'session_id': 'not-me', 'cwd': '/w'}]},
    }

    originals = (uihook.list_shims, uihook.process_ancestry,
                 uihook.read_status, uihook._transcript_mtime)
    uihook.list_shims = lambda agent=None: [s for s in shims if not agent or s['agent'] == agent]
    uihook.process_ancestry = lambda pid, depth=12: [500, 99]
    uihook.read_status = lambda shim: statuses[shim['socket']]
    uihook._transcript_mtime = lambda agent, session_id: 0.0

    try:
        own = uihook.find_own_session('claude')
        # the sibling was typed into more recently, so "the active tab" would pick it
        check('our own session is the one whose shim hosts us',
              own is not None and own['session_id'] == 'me',
              str(own and own['session_id']))
    finally:
        (uihook.list_shims, uihook.process_ancestry,
         uihook.read_status, uihook._transcript_mtime) = originals


def test_a_pin_never_answers_who_the_caller_is() -> None:
    """The regression: a stale pin stood in as the return address and the reply went nowhere."""
    from cross_agent_mcp import uihook

    originals = (uihook.is_enabled, uihook.find_own_session, discovery.find_active_session)
    recorded = {}

    def record_lookup(agent, scope, cwd, exclude_ids=None, use_pin=True):
        recorded['use_pin'] = use_pin
        return {'session_id': 'from-transcript'}

    uihook.is_enabled = lambda: True
    uihook.find_own_session = lambda agent: {'session_id': 'from-panel'}
    discovery.find_active_session = record_lookup

    try:
        check('the panel answers before anything on disk is consulted',
              bridge._own_session_id('claude') == 'from-panel')

        uihook.find_own_session = lambda agent: None
        check('with no panel it falls back to the transcript',
              bridge._own_session_id('claude') == 'from-transcript')
        check('and that fallback is asked WITHOUT pins',
              recorded.get('use_pin') is False, str(recorded))
    finally:
        (uihook.is_enabled, uihook.find_own_session, discovery.find_active_session) = originals


def test_the_envelope_carries_a_return_address() -> None:
    envelope = bridge._build_envelope('claude', 'codex', 'conv_x', 1, 3, 'body', 'sender-sid')
    check('the envelope states where a reply should go',
          'reply-to: claude session sender-sid' in envelope)
    check('and tells the peer how to address a new request',
          'session_id="sender-sid"' in envelope)

    anonymous = bridge._build_envelope('claude', 'codex', 'conv_x', 1, 3, 'body', None)
    check('a sender with no session says so instead of leaving it blank',
          'reply-to: (unknown' in anonymous)
    check('and does not hand out a bogus session id',
          'session_id="' not in anonymous)


def test_a_short_timeout_is_raised_to_the_configured_budget() -> None:
    """Callers kept passing 30s and 120s from when this blocked. Peer turns run 216s..660s,
    so the short value did nothing but cut them off."""
    captured = {}
    originals = (bridge.caller.detect_caller, bridge._own_session_id,
                 bridge._resolve_target, outbox.OUTBOX.submit, outbox.OUTBOX.await_outcome)

    bridge.caller.detect_caller = lambda: {'agent': config.AGENT_CLAUDE, 'chain': []}
    bridge._own_session_id = lambda agent: 'sender-sid'
    bridge._resolve_target = lambda *a, **kw: {
        'agent': config.AGENT_CODEX, 'session_id': 'peer-sid', 'cwd': None,
        'source': 'name', 'ui_shim': None}
    outbox.OUTBOX.submit = lambda job: (captured.update(timeout=job.timeout)
                                        or 'dlv_test')
    outbox.OUTBOX.await_outcome = lambda job: None

    try:
        result = bridge.send_message(config.AGENT_CODEX, 'hello', timeout=30)
        check('a timeout below the budget is raised to it',
              captured.get('timeout') == config.SEND_TIMEOUT_SECONDS, str(captured))
        check('and the caller is told, not silently overridden',
              'was raised to' in (result.get('warning') or ''), str(result.get('warning')))

        captured.clear()
        bridge.send_message(config.AGENT_CODEX, 'hello', timeout=1800)
        check('a longer timeout is honoured', captured.get('timeout') == 1800, str(captured))
    finally:
        (bridge.caller.detect_caller, bridge._own_session_id,
         bridge._resolve_target, outbox.OUTBOX.submit, outbox.OUTBOX.await_outcome) = originals


def test_an_echoed_token_identifies_which_request_was_answered() -> None:
    """The timestamp rule cannot tell two requests apart, and the panel is the human's session
    too — anything they type there also postdates our request. An echoed id settles it."""
    import datetime

    spoke_at = datetime.datetime(2026, 9, 1, 3, 0, 0, tzinfo=datetime.timezone.utc)
    mine = 'req_1788197970127_ea5c29'
    other = 'req_1788197970127_bbbbbb'

    def transcript(text: str) -> str:
        store = tempfile.mkdtemp(prefix='token-')
        path = store + '/session.jsonl'
        with open(path, 'w', encoding='utf-8') as f:
            f.write(json.dumps({
                'type': 'assistant',
                'timestamp': spoke_at.isoformat().replace('+00:00', 'Z'),
                'message': {'content': [{'type': 'text', 'text': text}]},
            }) + '\n')
        return path

    original = discovery.find_session
    try:
        # A matching token counts as the answer even if it predates the request — evidence beats inference.
        discovery.find_session = lambda a, s: {'path': transcript(f'끝났습니다.\n{mine}')}
        check('a matching token is accepted even against the clock',
              discovery.last_agent_message(
                  'claude', 'sid', after=spoke_at.timestamp() + 999, token=mine) is not None)

        discovery.find_session = lambda a, s: {'path': transcript(f'다른 답입니다.\n{other}')}
        check('a different token is refused even though it is newer',
              discovery.last_agent_message(
                  'claude', 'sid', after=spoke_at.timestamp() - 999, token=mine) is None)

        # A request asks the peer to end its answer with the token, so when there is one the
        # echo is the only evidence. A turn written afterwards may answer a question the human
        # asked in the same session a minute later - fresh, and not ours.
        discovery.find_session = lambda a, s: {'path': transcript('토큰 없이 답합니다.')}
        check('a peer that ignored the token does not have the clock answer for it',
              discovery.last_agent_message(
                  'claude', 'sid', after=spoke_at.timestamp() - 1, token=mine) is None)
        check('but the turn is kept as context for whoever reads the report',
              (discovery.peer_progress('claude', 'sid', after=spoke_at.timestamp() - 1,
                                       token=mine) or {}).get('unmatched_turn')
              == '토큰 없이 답합니다.')
        check('a reply, which carries no token, still falls back to the clock',
              discovery.last_agent_message(
                  'claude', 'sid', after=spoke_at.timestamp() - 1, token=None) is not None)
        check('and the clock still refuses what predates it',
              discovery.last_agent_message(
                  'claude', 'sid', after=spoke_at.timestamp() + 1, token=None) is None)
    finally:
        discovery.find_session = original


def test_a_request_id_is_short_and_carries_its_time() -> None:
    token = outbox.new_request_id()
    check('the token is short enough to copy back', len(token) <= 26, token)
    check('and its millisecond prefix is readable',
          abs(int(token.split('_')[1]) / 1000 - time.time()) < 5, token)
    check('two tokens in the same millisecond still differ',
          outbox.new_request_id() != outbox.new_request_id())


def test_recovery_refuses_a_message_older_than_the_question() -> None:
    """It happened twice: one paragraph written before either request existed came back as the
    answer to both. A message that predates its own question is not an answer."""
    import datetime

    spoke_at = datetime.datetime(2026, 9, 1, 2, 5, 21, tzinfo=datetime.timezone.utc)
    with tempfile.TemporaryDirectory(prefix='transcript-') as store:
        path = store + '/session.jsonl'
        with open(path, 'w', encoding='utf-8') as f:
            f.write(json.dumps({
                'type': 'assistant',
                'timestamp': spoke_at.isoformat().replace('+00:00', 'Z'),
                'message': {'content': [{'type': 'text', 'text': '이전에 하던 말'}]},
            }) + '\n')

        original = discovery.find_session
        discovery.find_session = lambda agent, session_id: {'path': path}
        try:
            check('without a cutoff the last message is returned',
                  discovery.last_agent_message('claude', 'sid') == '이전에 하던 말')
            check('a message written before the request is not an answer',
                  discovery.last_agent_message(
                      'claude', 'sid', after=spoke_at.timestamp() + 1) is None)
            check('a message written after it still is',
                  discovery.last_agent_message(
                      'claude', 'sid', after=spoke_at.timestamp() - 1) == '이전에 하던 말')
        finally:
            discovery.find_session = original


def test_recovery_refuses_a_message_with_no_timestamp_when_asked_for_one() -> None:
    with tempfile.TemporaryDirectory(prefix='transcript-') as store:
        path = store + '/session.jsonl'
        with open(path, 'w', encoding='utf-8') as f:
            f.write(json.dumps({
                'type': 'assistant',
                'message': {'content': [{'type': 'text', 'text': '시각 없는 발화'}]},
            }) + '\n')

        original = discovery.find_session
        discovery.find_session = lambda agent, session_id: {'path': path}
        try:
            check('an undatable message cannot be shown to be an answer',
                  discovery.last_agent_message('claude', 'sid', after=0) is None)
        finally:
            discovery.find_session = original


def test_a_recovered_answer_says_it_may_not_be_finished() -> None:
    """Recovery reads the peer's last message, which is not always its answer.

    It happened: a relay timed out while the peer was still working, recovery picked up the
    line it had just written about what it was doing next, and that arrived looking exactly
    like a finished report.
    """
    plain = bridge._build_reply_envelope('codex', 'claude', 'conv_x', 1, 3, '작업 완료', 'sid')
    check('a received answer is not hedged', 'RECOVERED' not in plain)
    check('and says plainly where it came from',
          'This is the answer to a message you relayed earlier.' in plain)

    recovered = bridge._build_reply_envelope(
        'codex', 'claude', 'conv_x', 1, 3, '확인 중입니다', 'sid', is_recovered=True)
    check('a recovered answer is marked in the header',
          'recovered from transcript' in recovered)
    check('and warns it may be mid-work rather than an answer',
          'RECOVERED, NOT RECEIVED' in recovered
          and 'still doing rather than its' in recovered, recovered)


def test_an_answer_that_hands_over_work_says_how_to_report_back() -> None:
    """It happened: an answer said "go ahead, tell me when it is done", the note under it said
    "Nothing is waiting on you", and the finished report stayed in the reader's transcript until
    the sender went looking for it thirty minutes later.
    """
    plain = bridge._build_reply_envelope('claude', 'codex', 'conv_x', 2, 2, '진행하라', 'sid')
    check('an answer no longer says flatly that nothing is waiting',
          '- Nothing is waiting on you.\n' not in plain, plain)
    check('and says the bridge will not carry the next message back',
          'does not carry your next message back to Claude Code' in plain, plain)
    check('work handed over in an answer is reported back as a new request',
          'asks for a report' in plain
          and 'send_to_claude(session_id="sid", conversation_id="conv_x")' in plain
          and '(2 bridge hop(s) left)' in plain, plain)
    check('and a plain answer still leaves nothing waiting',
          'If it only answers, nothing is waiting on you' in plain, plain)

    unaddressed = bridge._build_reply_envelope('claude', 'codex', 'conv_x', 2, 2, '진행하라')
    check('a sender with no session is still reached within the same conversation',
          'send_to_claude(conversation_id="conv_x")' in unaddressed, unaddressed)

    exhausted = bridge._build_reply_envelope('claude', 'codex', 'conv_x', 4, 0, '진행하라', 'sid')
    check('with no hop left the report is not sent through the bridge',
          'Do NOT call any cross-agent tool' in exhausted
          and 'not even to report work' in exhausted
          and 'conversation_id="conv_x"' not in exhausted, exhausted)

    recovered = bridge._build_reply_envelope(
        'codex', 'claude', 'conv_x', 1, 3, '진행하라', 'sid', is_recovered=True)
    check('a recovered answer keeps its warning and the way to report back',
          'RECOVERED, NOT RECEIVED' in recovered
          and 'send_to_codex(session_id="sid", conversation_id="conv_x")' in recovered,
          recovered)


def _wait_until(predicate, seconds: float = 5.0) -> bool:
    deadline = time.time() + seconds
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return predicate()


def test_an_answer_without_its_id_is_marked_and_the_late_one_follows() -> None:
    """It happened: a peer ended its first turn on "I have handed the research to two subagents
    and will report", the bridge closed the request on that, and the real answer - written ten
    minutes later in a turn the subagents' completion opened, ending with the request id -
    reached nobody. The sender sat for half an hour on an answer already written."""
    interim = bridge._build_reply_envelope(
        'claude', 'claude', 'conv_x', 1, 3, '조사를 맡겼습니다', 'sid', request_id='req_1_aaaaaa',
        is_echoed=False, watch_until=time.time() + 600)
    check('an answer without its request id is marked as possibly interim',
          'NO REQUEST ID' in interim and 'possibly interim' in interim, interim)
    check('and says the later turn will come as a late answer',
          'keeps reading' in interim and 'LATE ANSWER' in interim, interim)
    unwatched = bridge._build_reply_envelope(
        'claude', 'claude', 'conv_x', 1, 3, '조사를 맡겼습니다', 'sid', request_id='req_1_aaaaaa',
        is_echoed=False)
    check('with nothing watching, it says where to look instead',
          'Nothing is watching' in unwatched
          and 'bridge_status(delivery_id="req_1_aaaaaa")' in unwatched, unwatched)
    echoed = bridge._build_reply_envelope(
        'claude', 'claude', 'conv_x', 1, 3, '끝\nreq_1_aaaaaa', 'sid', request_id='req_1_aaaaaa')
    check('an answer that ends with its id carries no such mark', 'NO REQUEST ID' not in echoed)
    late = bridge._build_reply_envelope(
        'claude', 'claude', 'conv_x', 1, 3, '최종\nreq_1_aaaaaa', 'sid', request_id='req_1_aaaaaa',
        is_late=True)
    check('a late answer names itself and the request it answers',
          'LATE ANSWER to request req_1_aaaaaa' in late and '| LATE ANSWER' in late
          and 'NO REQUEST ID' not in late, late)

    originals = (outbox.LATE_ANSWER_POLL_SECONDS, config.LATE_ANSWER_WATCH_SECONDS)
    outbox.LATE_ANSWER_POLL_SECONDS = 0.05
    config.LATE_ANSWER_WATCH_SECONDS = 5
    built = []
    polls = []

    def build_reply(job, reply):
        built.append({'is_late': job.is_late_answer, 'reply': reply,
                      'watch_until': job.late_answer_watch_until})
        return outbox.Job(
            target_agent=config.AGENT_CLAUDE, target_session_id='sender-sid', payload=reply,
            run_cwd='/tmp', pin_cwd='/tmp', env={}, timeout=5, ui_shim=None, title=None,
            conversation_id='conv_outbox', hop=1, sender_agent=config.AGENT_CODEX,
            sender_session_id='peer', wants_reply=False, summary='reply',
            kind=outbox.KIND_REPLY)

    def find(job):
        polls.append(job.delivery_id)
        return f'최종 답\n{job.delivery_id}' if len(polls) >= 3 else None

    box = outbox.Outbox()
    box.build_reply = build_reply
    box.find_late_answer = find
    box.deliver = lambda job: {'session_id': job.target_session_id or '',
                               'reply': '하위 에이전트에 맡겼고 끝나면 보고하겠습니다'
                               if job.wants_reply else ''}
    try:
        job = _job(box, 'late-' + uuid_hex(), wants_reply=True)
        box.submit(job)
        _wait_until(lambda: built)
        check('the interim answer goes back at once, saying it is watched',
              len(built) == 1 and not built[0]['is_late'] and built[0]['watch_until'], built)
        check('and a server watching for the late answer does not read idle', not box.is_idle())
        _wait_until(lambda: len(built) >= 2)
        check('the later turn ending with the id goes back as a late answer',
              len(built) == 2 and built[1]['is_late'] and job.delivery_id in built[1]['reply'],
              built)
        # the reply is built first, the record amended right after: wait for the amendment
        _wait_until(lambda: (outbox.read_record(job.delivery_id) or {}).get('late_reply_delivery_id'))
        record = outbox.read_record(job.delivery_id) or {}
        check('the request record says the first answer lacked its id and where the late one went',
              record.get('is_reply_echoed') is False and job.late_reply_delivery_id
              and record.get('late_reply_delivery_id') == job.late_reply_delivery_id, record)
        check('and the server is idle again once it is sent', _wait_until(box.is_idle))

        built.clear()
        polls.clear()
        box.deliver = lambda job: {'session_id': job.target_session_id or '',
                                   'reply': f'끝났습니다\n{job.delivery_id}' if job.wants_reply else ''}
        echoed_job = _job(box, 'late-' + uuid_hex(), wants_reply=True)
        box.submit(echoed_job)
        _wait_until(lambda: built and box.is_idle())
        time.sleep(0.2)
        check('an answer ending with its id is not watched',
              echoed_job.late_answer_watch_until is None and not polls and len(built) == 1)

        built.clear()
        config.LATE_ANSWER_WATCH_SECONDS = 0.3
        box.find_late_answer = lambda job: None
        box.deliver = lambda job: {'session_id': job.target_session_id or '',
                                   'reply': '진행 중' if job.wants_reply else ''}
        quiet = _job(box, 'late-' + uuid_hex(), wants_reply=True)
        box.submit(quiet)
        check('a watch that finds nothing ends on time and lets the server go idle',
              _wait_until(lambda: built and box.is_idle(), 3) and len(built) == 1)

        box.build_reply = lambda job, reply: None
        unsent = _job(box, 'late-' + uuid_hex(), wants_reply=True)
        box.submit(unsent)
        _wait_until(lambda: unsent.finished_at and box.is_idle())
        check('no watch when no answer could be sent back to begin with',
              unsent.late_answer_watch_until is None and box.is_idle())
    finally:
        outbox.LATE_ANSWER_POLL_SECONDS, config.LATE_ANSWER_WATCH_SECONDS = originals


def test_a_late_answer_is_only_a_turn_that_closes_with_the_id() -> None:
    """It happened: a session answering several senders told one of them "master set the new
    standard (req_…5d3f55)" and closed with that sender's own id. The late-answer watch found
    master's id in the text and relayed the turn to master as master's answer."""
    master_id, dev5_id = 'req_1792949541668_5d3f55', 'req_1792948788827_b05d5a'
    mention = f'dev5께. master가 새 기준을 정했습니다(`{master_id}`). 다시 그려 주세요.\n\n{dev5_id}'
    check('the closing line names the request a message answers',
          panel.answered_request_tokens(mention) == [dev5_id])
    check('two ids on the closing line answer both',
          panel.answered_request_tokens(f'끝\n{master_id} {dev5_id}') == [master_id, dev5_id])
    check('the last line naming any id decides, even with text after it',
          panel.answered_request_tokens(f'답\n{master_id}\n추신') == [master_id])
    check('a message that names no request answers none',
          panel.answered_request_tokens('진행 중입니다') == [])

    sent_at = 1_788_000_000.0
    with tempfile.TemporaryDirectory(prefix='late-misroute-') as store:
        path = store + '/session.jsonl'
        original = discovery.find_session
        discovery.find_session = lambda agent, sid: {'path': path}
        try:
            job = outbox.Job(
                target_agent=config.AGENT_CLAUDE, target_session_id='thumb', payload='x',
                run_cwd='/tmp', pin_cwd='/tmp', env={}, timeout=5, ui_shim=None, title=None,
                conversation_id='conv_x', hop=1, sender_agent=config.AGENT_CLAUDE,
                sender_session_id='master', wants_reply=True, summary='s', delivery_id=master_id)
            job.started_at = sent_at
            lines = [_claude_line('기준 초안은 끝냈고 결과는 따로 보고하겠습니다.', 'end_turn', 'r1',
                                  sent_at + 60),
                     _claude_line(mention, 'end_turn', 'r2', sent_at + 70)]
            open(path, 'w', encoding='utf-8').write('\n'.join(lines) + '\n')
            check('a turn answering another sender that mentions this request is not its late answer',
                  bridge._find_late_answer(job) is None)
            check('nor is it this request\'s answer when the delivery report reads the transcript',
                  (discovery.peer_progress('claude', 'thumb', after=sent_at, token=master_id)
                   or {}).get('answer') is None)
            final = f'master께. 최종 보고입니다.\n\n{master_id}'
            lines.append(_claude_line(final, 'end_turn', 'r3', sent_at + 600))
            open(path, 'w', encoding='utf-8').write('\n'.join(lines) + '\n')
            check('the turn that closes with this request\'s id is its late answer',
                  bridge._find_late_answer(job) == final, bridge._find_late_answer(job))
        finally:
            discovery.find_session = original

    originals = (outbox.LATE_ANSWER_POLL_SECONDS, config.LATE_ANSWER_WATCH_SECONDS)
    outbox.LATE_ANSWER_POLL_SECONDS, config.LATE_ANSWER_WATCH_SECONDS = 0.05, 0.3
    box = outbox.Outbox()
    box.find_late_answer = lambda job: None
    box.build_reply = lambda job, reply: outbox.Job(
        target_agent=config.AGENT_CLAUDE, target_session_id='sender-sid', payload=reply,
        run_cwd='/tmp', pin_cwd='/tmp', env={}, timeout=5, ui_shim=None, title=None,
        conversation_id='conv_outbox', hop=1, sender_agent=config.AGENT_CODEX,
        sender_session_id='peer', wants_reply=False, summary='reply', kind=outbox.KIND_REPLY)
    box.deliver = lambda job: {'session_id': job.target_session_id or '',
                               'reply': (f'이 요청({job.delivery_id})은 따로 보고합니다.\n\n{dev5_id}'
                                         if job.wants_reply else '')}
    try:
        quoted = _job(box, 'late-' + uuid_hex(), wants_reply=True)
        box.submit(quoted)
        _wait_until(lambda: quoted.finished_at)
        check('an answer that only quotes its request id is treated as interim and watched',
              quoted.is_reply_echoed is False and quoted.late_answer_watch_until is not None)
        _wait_until(box.is_idle, 3)
    finally:
        outbox.LATE_ANSWER_POLL_SECONDS, config.LATE_ANSWER_WATCH_SECONDS = originals


def test_a_message_that_waited_says_how_long() -> None:
    """One was taken 88 minutes after it was written, and acted on as if it were current."""
    job = _job(outbox.Outbox(), 'age-' + uuid_hex(), wants_reply=True)
    job.payload = '=== CROSS-AGENT BRIDGE MESSAGE ===\nfrom: Claude Code\n\nhello'
    check('a message handed over at once carries no queue note',
          bridge._with_queue_age(job) == job.payload)
    job.created_at = time.time() - 88 * 60
    aged = bridge._with_queue_age(job)
    check('one that waited says when it was written and how long ago, under the first line',
          aged.startswith('=== CROSS-AGENT BRIDGE MESSAGE ===\nqueued: written at ')
          and '88 min ago' in aged and aged.endswith('hello'), aged)
    job.payload = 'raw text'
    check('a raw message is left exactly as sent', bridge._with_queue_age(job) == 'raw text')


def test_the_receipt_counts_what_waits_ahead_on_every_server() -> None:
    box = outbox.Outbox()
    sid = 'ahead-' + uuid_hex()
    mine = _job(box, sid, wants_reply=True)
    written = []

    def record_of(session_id, age, origin_pid):
        other = _job(box, session_id, wants_reply=True)
        other.created_at = mine.created_at - age
        record = other.describe()
        record['origin_pid'] = origin_pid
        outbox._write_record(record, is_finished=False)
        written.append(other.delivery_id)
        return other.delivery_id

    try:
        live = record_of(sid, 300, os.getppid())
        record_of(sid, 600, 999999)            # its server is gone: nothing will deliver it
        record_of('other-' + uuid_hex(), 300, os.getppid())
        newer = record_of(sid, -5, os.getppid())
        ahead = [r['delivery_id'] for r in box.deliveries_ahead(mine)]
        check('a message queued earlier for the same session by another live server is ahead',
              ahead == [live], ahead)
        check('an orphaned one, another session\'s, and a newer one are not',
              newer not in ahead and len(ahead) == 1)
    finally:
        for delivery_id in written:
            with contextlib.suppress(OSError):
                os.remove(outbox._record_path(delivery_id, is_finished=False))


ROTATING_WRITER = '''
import logging, sys, time
sys.path.insert(0, sys.argv[1])
from cross_agent_mcp import panel
path, start_at, kind = sys.argv[2], float(sys.argv[3]), sys.argv[4]
cls = panel.SecureRotatingFileHandler if kind == 'secure' else logging.handlers.RotatingFileHandler
handler = cls(path, maxBytes=4000, backupCount=3, encoding='utf-8')
log = logging.getLogger('rot')
log.addHandler(handler)
log.setLevel(logging.INFO)
logging.raiseExceptions = False
# a server that has been writing all along holds the file at its end, as these do after
# their first line; the second line is the one a reload makes them all write at once
for at in (start_at, start_at + 0.7):
    while time.time() < at:
        time.sleep(0.001)
    log.info('drained ' + 'x' * 60)
handler.close()
'''


def _rotate_together(kind: str, writers: int) -> dict:
    """Writers that all hold one nearly full log open and each add a line at the same instant."""
    import subprocess
    source = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'src')
    with tempfile.TemporaryDirectory(prefix='rotate-') as store:
        path = store + '/bridge.log'
        with open(path, 'w') as f:
            f.write('HISTORY ' + 'h' * 3900 + '\n')
        start_at = time.time() + 1.5
        procs = [subprocess.Popen([sys.executable, '-B', '-c', ROTATING_WRITER,
                                   source, path, str(start_at), kind],
                                  stderr=subprocess.DEVNULL) for _ in range(writers)]
        for proc in procs:
            proc.wait(30)
        files = {}
        for name in ('bridge.log', 'bridge.log.1', 'bridge.log.2', 'bridge.log.3'):
            with contextlib.suppress(OSError):
                files[name] = open(os.path.join(store, name)).read()
        return files


def test_many_servers_rotating_one_log_keep_its_history() -> None:
    """It happened: a reload released dozens of servers, each wrote one line within a second,
    and every one of them rotated the shared bridge.log - megabytes of history, including the
    record of the incident being investigated, became four files of one line each."""
    secure = _rotate_together('secure', 12)
    kept = ''.join(secure.values())
    check('the history survives a dozen servers writing at once to a full log',
          'HISTORY' in kept, {k: len(v) for k, v in secure.items()})
    check('and every line written is kept', kept.count('drained') == 24, kept.count('drained'))
    check('the log was rotated once, not once per writer',
          sum(1 for v in secure.values() if v) == 2, {k: len(v) for k, v in secure.items()})


def test_the_recovered_flag_reaches_the_envelope() -> None:
    originals = (discovery.find_session, bridge._panel_session)
    discovery.find_session = lambda agent, session_id: None
    bridge._panel_session = _fake_panel('sender-sid')
    try:
        request = outbox.Job(
            target_agent=config.AGENT_CODEX, target_session_id='peer-sid', payload='x',
            run_cwd='/w', pin_cwd='/w', env={}, timeout=5, ui_shim=None, title=None,
            conversation_id='conv_r', hop=1, sender_agent=config.AGENT_CLAUDE,
            sender_session_id='sender-sid', wants_reply=True, summary='req')
        request.is_reply_recovered = True

        reply = bridge._build_reply_job(request, '확인 중입니다')
        check('a job recovered from a transcript builds a marked envelope',
              reply is not None and 'RECOVERED, NOT RECEIVED' in reply.payload)

        request.is_reply_recovered = False
        plain = bridge._build_reply_job(request, '작업 완료')
        check('and one that arrived normally does not',
              plain is not None and 'RECOVERED' not in plain.payload)
    finally:
        (discovery.find_session, bridge._panel_session) = originals


def test_a_reply_runs_where_the_senders_session_lives() -> None:
    """A Claude transcript is filed under its own project dir; resuming elsewhere fails."""
    with tempfile.TemporaryDirectory(prefix='sender-home-') as sender_home:
        originals = (discovery.find_session, bridge._panel_session)
        discovery.find_session = lambda agent, session_id: (
            {'session_id': session_id, 'cwd': sender_home} if session_id == 'sender-sid' else None)
        bridge._panel_session = _fake_panel('sender-sid')
        try:
            request = outbox.Job(
                target_agent=config.AGENT_CODEX, target_session_id='peer-sid', payload='x',
                run_cwd='/elsewhere', pin_cwd='/elsewhere', env={}, timeout=5, ui_shim=None,
                title=None, conversation_id='conv_reply', hop=1,
                sender_agent=config.AGENT_CLAUDE, sender_session_id='sender-sid',
                wants_reply=True, summary='req')
            reply = bridge._build_reply_job(request, 'the answer')

            check('the reply is aimed at the sender session',
                  reply is not None and reply.target_session_id == 'sender-sid')
            check('and runs in that session\'s own directory, not the request\'s',
                  reply is not None and reply.run_cwd == sender_home, str(reply and reply.run_cwd))
            check('a reply expects no reply of its own',
                  reply is not None and reply.wants_reply is False)
            # The request carried timeout=5, the sort of value a peer on an older build sends.
            # Inheriting it let that peer decide how long we may spend delivering our own
            # answer, and a reply that times out falls back to transcript recovery.
            check('and waits by our floor, not the timeout the requester happened to send',
                  reply is not None and reply.timeout == config.SEND_TIMEOUT_SECONDS,
                  str(reply and reply.timeout))
        finally:
            (discovery.find_session, bridge._panel_session) = originals

    orphan = outbox.Job(
        target_agent=config.AGENT_CODEX, target_session_id='peer-sid', payload='x',
        run_cwd='/elsewhere', pin_cwd='/elsewhere', env={}, timeout=5, ui_shim=None, title=None,
        conversation_id='conv_reply', hop=1, sender_agent=config.AGENT_CLAUDE,
        sender_session_id=None, wants_reply=True, summary='req')
    check('a sender with no session produces no undeliverable reply job',
          bridge._build_reply_job(orphan, 'the answer') is None)


def _request_job(conversation_id: str, sender_session_id: str = 'sender-sid') -> 'outbox.Job':
    return outbox.Job(
        target_agent=config.AGENT_CODEX, target_session_id='peer-sid', payload='x',
        run_cwd='/w', pin_cwd='/w', env={}, timeout=5, ui_shim=None, title=None,
        conversation_id=conversation_id, hop=1, sender_agent=config.AGENT_CLAUDE,
        sender_session_id=sender_session_id, wants_reply=True, summary='req')


def test_an_answer_with_no_panel_to_land_in_is_kept_rather_than_resumed() -> None:
    """The incident: a reply into a panel-less session started a second agent in that session.

    The sender was an ordinary live Claude session with no IDE panel. Its own question came
    back as an answer, the bridge found no panel to put the answer in, and fell back to
    `claude -p --resume` - a second headless agent in the same session, with the same tools
    and permissions, which ran Bash, Grep and AskUserQuestion and answered as that session.
    Nobody asked for it and nobody could see it.

    A reply is not addressed traffic. It goes where the exchange started, and the session that
    started it is by definition one that was live a moment ago - so a resume there is a rival
    agent, not a delivery. Without a panel no answer goes back: a preview of it stays on the
    record, and the answer itself stays where the peer wrote it.
    """
    originals = (discovery.find_session, bridge._panel_session)
    discovery.find_session = lambda agent, session_id: None
    try:
        bridge._panel_session = lambda agent, wanted, exclude: None
        request = _request_job('conv_held')
        request.reply = 'the peer said this'
        request.reply_length = len(request.reply)

        check('no reply job is built when the sender has no panel',
              bridge._build_reply_job(request, request.reply) is None)
        check('and the request records that the answer was not put into the sender session',
              request.is_return_status_only is True)
        record = request.describe()
        check('so bridge_status says so',
              record.get('is_return_status_only') is True, str(record.get(
                  'is_return_status_only')))
        check('while still previewing the answer, so the record is not silent about it',
              record.get('reply_preview') == 'the peer said this',
              str(record.get('reply_preview')))
        check('and the preview is a bounded summary, not the answer itself',
              outbox.REPLY_PREVIEW_LIMIT == 2000
              and record.get('reply_length') == len('the peer said this'),
              f'limit {outbox.REPLY_PREVIEW_LIMIT}, length {record.get("reply_length")}')

        # The inverse. Same request, same answer, one difference: a panel exists.
        bridge._panel_session = _fake_panel('sender-sid')
        with_panel = _request_job('conv_held')
        reply = bridge._build_reply_job(with_panel, 'the peer said this')
        check('the same answer is delivered when there is a panel to deliver it into',
              reply is not None)
        check('and goes over that panel rather than by resuming the session',
              reply is not None and (reply.ui_shim or {}).get('pid') == 4242,
              str(reply and reply.ui_shim))
        check('and nothing is marked status-only when it was in fact delivered',
              with_panel.is_return_status_only is False)
    finally:
        (discovery.find_session, bridge._panel_session) = originals


def test_a_failure_notice_with_no_panel_is_kept_rather_than_resumed() -> None:
    """A notice travels the same road as a reply, so it carries the same defect.

    `_build_notice_job` resolves the sender's panel exactly as `_build_reply_job` does and
    falls back the same way. A request that produced no answer would announce itself by
    starting an agent in the session waiting to be told.
    """
    originals = (discovery.find_session, bridge._panel_session)
    discovery.find_session = lambda agent, session_id: None
    try:
        bridge._panel_session = lambda agent, wanted, exclude: None
        failed = _request_job('conv_notice')
        failed.error = 'BridgeError: the peer never answered'
        failed.finished_at = time.time()

        check('no notice job is built when the sender has no panel',
              bridge._build_notice_job(failed) is None)
        check('and the failure is recorded as status-only rather than announced',
              failed.is_return_status_only is True)

        bridge._panel_session = _fake_panel('sender-sid')
        with_panel = _request_job('conv_notice')
        with_panel.error = 'BridgeError: the peer never answered'
        with_panel.finished_at = time.time()
        notice = bridge._build_notice_job(with_panel)
        check('the same failure is announced when there is a panel to announce it into',
              notice is not None)
        check('over that panel, not by resuming the session',
              notice is not None and (notice.ui_shim or {}).get('pid') == 4242,
              str(notice and notice.ui_shim))
    finally:
        (discovery.find_session, bridge._panel_session) = originals


def test_a_retry_that_finds_no_panel_does_not_fall_back_to_a_resume() -> None:
    """The third road back, and the one that survives a fix to the other two.

    `_reroute` runs between retries of a reply that did not land - the sender's tab closed and
    reopened behind a new socket. It re-resolved the panel and, finding none, set `ui_shim` to
    None, which is the resume. Only return traffic is ever retried (`_deliver_with_retries`
    gives a request a single attempt), so everything reaching here is a reply or a notice.
    """
    original = bridge._panel_session
    try:
        reply = outbox.Job(
            target_agent=config.AGENT_CLAUDE, target_session_id='sender-sid', payload='answer',
            run_cwd='/w', pin_cwd='/w', env={}, timeout=5,
            ui_shim={'pid': 1111, 'socket': '/tmp/gone.sock'}, title=None,
            conversation_id='conv_reroute', hop=1, sender_agent=config.AGENT_CODEX,
            sender_session_id='peer-sid', wants_reply=False, summary='answer',
            kind=outbox.KIND_REPLY)

        bridge._panel_session = _fake_panel('sender-sid')
        bridge._reroute(reply)
        check('a reroute that finds the panel again points the retry at it',
              (reply.ui_shim or {}).get('pid') == 4242, str(reply.ui_shim))

        bridge._panel_session = lambda agent, wanted, exclude: None
        bridge._reroute(reply)
        check('and one that finds no panel leaves the retry with nowhere to go',
              reply.ui_shim is None, str(reply.ui_shim))
        # The caller is spied on rather than left real: `_call_claude` raises
        # NotDeliveredError of its own for a session it cannot find, so a check that only
        # watched for the exception would pass with the guard taken out.
        reached = []
        caller = bridge.CALLERS[config.AGENT_CLAUDE]
        bridge.CALLERS[config.AGENT_CLAUDE] = lambda *a, **kw: reached.append(a) or {}
        raised = None
        try:
            bridge._deliver(reply)
        except Exception as e:
            raised = e
        finally:
            bridge.CALLERS[config.AGENT_CLAUDE] = caller
        check('so the retry is refused rather than run as a resume',
              isinstance(raised, outbox.NotDeliveredError), f'{type(raised).__name__}: {raised}')
        check('and no agent was started for it',
              reached == [], str(reached))
    finally:
        bridge._panel_session = original


def test_a_send_to_a_dormant_session_still_resumes_it() -> None:
    """The rule is about return traffic only, and this is what says so.

    Someone choosing a session and sending to it has asked for that session to run. Resuming
    it is the delivery, and nothing above should have taken that away: without this check the
    fix could be a blanket ban on the CLI path and the suite would look just as green.
    """
    called: list = []
    original = bridge.CALLERS[config.AGENT_CLAUDE]
    bridge.CALLERS[config.AGENT_CLAUDE] = lambda *a, **kw: called.append((a, kw)) or {
        'session_id': 'dormant-sid', 'reply': 'done', 'is_new_session': False}
    try:
        request = outbox.Job(
            target_agent=config.AGENT_CLAUDE, target_session_id='dormant-sid', payload='work',
            run_cwd='/w', pin_cwd='/w', env={}, timeout=5, ui_shim=None, title=None,
            conversation_id='conv_dormant', hop=1, sender_agent=config.AGENT_CODEX,
            sender_session_id='peer-sid', wants_reply=True, summary='req',
            kind=outbox.KIND_REQUEST)
        result, raised = None, None
        try:
            result = bridge._deliver(request)
        except Exception as e:
            raised = e
        check('an addressed request with no panel still reaches the caller',
              raised is None and len(called) == 1
              and (result or {}).get('session_id') == 'dormant-sid',
              f'{type(raised).__name__}: {raised}' if raised else str(called))
        check('by the resume path, which is what the sender asked for',
              bool(called) and called[0][0][5] is None,
              str(called and called[0][0][5]))
    finally:
        bridge.CALLERS[config.AGENT_CLAUDE] = original


def test_a_message_queued_in_the_wakeup_gap_is_not_lost() -> None:
    """The lost-wakeup window: a submit that notifies before the worker starts waiting.

    Reproduced deterministically by submitting from inside the worker's own empty _next, so
    the notify provably lands while nobody is waiting on the condition. A worker that then
    waits unconditionally sleeps out the full idle linger on an already-queued message.
    """
    box = outbox.Outbox()
    box.deliver = lambda job: {'session_id': job.target_session_id, 'reply': '',
                               'is_new_session': False}

    original_next = box._next
    injected = {'delivery_id': None}

    def next_with_injection(key):
        job = original_next(key)
        if job is None and injected['delivery_id'] is None:
            injected['delivery_id'] = box.submit(_job(box, 'sid-gap'))
        return job

    box._next = next_with_injection
    box.submit(_job(box, 'sid-gap'))

    _drain(box, deadline_seconds=3)

    injected_job = box.find(injected['delivery_id']) if injected['delivery_id'] else None
    check('a message queued in the wakeup gap is picked up, not slept through',
          injected_job is not None and injected_job.state == outbox.STATE_DELIVERED,
          f'state={getattr(injected_job, "state", None)} '
          f'(idle linger is {outbox.IDLE_LINGER_SECONDS}s)')


def test_a_finished_delivery_outlives_the_process_that_carried_it() -> None:
    """The observed loss: the answer arrived, then the editor reloaded and took it away."""
    original_dir = outbox.config.DELIVERY_DIR
    with tempfile.TemporaryDirectory(prefix='cross-agent-deliveries-') as store:
        outbox.config.DELIVERY_DIR = store + '/'
        try:
            box = outbox.Outbox()
            box.deliver = lambda job: {'session_id': job.target_session_id,
                                       'reply': 'the answer', 'is_new_session': False}
            delivery_id = box.submit(_job(box, 'sid-persist'))
            _drain(box)

            # a new Outbox is what the next server process starts with
            revived = outbox.Outbox().snapshot()
            kept = next((r for r in revived['earlier']
                         if r['delivery_id'] == delivery_id), None)
            check('a finished delivery is readable by the next process', kept is not None)
            check('and it still carries the answer',
                  kept is not None and kept.get('reply_preview') == 'the answer',
                  str(kept))

            raw = open(store + f'/{delivery_id}.json', encoding='utf-8').read()
            check('the record does not persist the message payload', 'hello' not in raw)
            check('nor the child environment', 'PATH' not in raw)
        finally:
            outbox.config.DELIVERY_DIR = original_dir


def test_an_answer_is_recovered_from_the_peer_transcript() -> None:
    """A delivery that breaks after the peer answered must not throw the answer away."""
    original_dir = outbox.config.DELIVERY_DIR
    with tempfile.TemporaryDirectory(prefix='cross-agent-deliveries-') as store:
        outbox.config.DELIVERY_DIR = store + '/'
        try:
            box = outbox.Outbox()
            asked = []

            def broken_deliver(job):
                raise RuntimeError('peer agent did not answer within 600s')

            box.deliver = broken_deliver
            box.recover = lambda job: (asked.append(job.target_session_id)
                                       or '트랜스크립트에서 회수한 답')

            delivery_id = box.submit(_job(box, 'sid-recover', wants_reply=True))
            replies = []
            box.build_reply = lambda job, reply: (replies.append(reply) or None)
            _drain(box)

            job = box.find(delivery_id)
            check('the transport failure is still recorded honestly',
                  job.state == outbox.STATE_FAILED and job.error is not None)
            check('but the answer is recovered from the peer transcript',
                  job.reply == '트랜스크립트에서 회수한 답', job.reply)
            check('and it is marked as recovered, not received',
                  job.is_reply_recovered is True)
            check('recovery asks about the target session', asked == ['sid-recover'], str(asked))
            check('a recovered answer is still relayed to the sender',
                  replies == ['트랜스크립트에서 회수한 답'], str(replies))
        finally:
            outbox.config.DELIVERY_DIR = original_dir


def test_a_busy_peer_is_retried_rather_than_failed() -> None:
    """Both agents handle concurrent input already — Claude waits out the turn, Codex queues —
    they just have a limit. Past it the shim says "busy", which is a moment, not a verdict."""
    original = outbox.BUSY_RETRY_SECONDS
    outbox.BUSY_RETRY_SECONDS = 0.02
    try:
        box = outbox.Outbox()
        attempts = {'count': 0}

        def busy_until_the_third_try(job):
            attempts['count'] += 1
            if attempts['count'] < 3:
                raise outbox.PeerBusyError('the panel session is busy with another turn')
            return {'session_id': job.target_session_id, 'reply': '늦게 받았습니다',
                    'is_new_session': False}

        box.deliver = busy_until_the_third_try
        delivery_id = box.submit(_job(box, 'sid-busy-peer'))
        _drain(box)

        job = box.find(delivery_id)
        check('a busy peer is retried until it is free',
              job.state == outbox.STATE_DELIVERED and attempts['count'] == 3,
              f'{job.state} after {attempts["count"]} attempts')
        check('and the message is delivered, not recovered',
              job.reply == '늦게 받았습니다' and not job.is_reply_recovered)
    finally:
        outbox.BUSY_RETRY_SECONDS = original


def test_a_peer_busy_past_the_window_is_closed_as_not_delivered() -> None:
    """A peer that stayed busy took nothing, so the sender must hear "not delivered".

    It used to close as an ordinary failure: the transcript was watched for a further fifteen
    minutes for an answer to a message the peer never saw, and the notice then said "your
    message reached" the peer and warned against resending.
    """
    original = (outbox.BUSY_RETRY_SECONDS, outbox.RECOVERY_POLL_SECONDS,
                outbox.RECOVERY_WINDOW_SECONDS, config.PANEL_PATIENCE_SECONDS)
    outbox.BUSY_RETRY_SECONDS = 0.02
    outbox.RECOVERY_POLL_SECONDS, outbox.RECOVERY_WINDOW_SECONDS = 0.02, 5
    config.PANEL_PATIENCE_SECONDS = 0.2
    try:
        box = outbox.Outbox()
        polls = {'count': 0}
        looks = {'count': 0}
        reroutes = []
        notices = []

        def always_busy(job):
            polls['count'] += 1
            raise outbox.PeerBusyError('the panel session is busy with another turn')

        box.deliver = always_busy
        box.recover = lambda job: (looks.update(count=looks['count'] + 1) or None)
        box.reroute = lambda job: reroutes.append(job.delivery_id)
        box.build_notice = lambda job: (notices.append(bridge._build_notice_envelope(job, 3))
                                        or None)

        job = _job(box, 'sid-busy-window', wants_reply=True)
        job.ui_shim = {'socket': '/panel'}
        job.timeout = 0.2
        started = time.time()
        delivery_id = box.submit(job)
        _drain(box)
        elapsed = time.time() - started

        closed = box.find(delivery_id)
        check('the busy peer was polled until the window closed', polls['count'] > 1,
              str(polls))
        check('a request the peer never took closes as failed and undelivered',
              closed.state == outbox.STATE_FAILED and closed.is_undelivered is True,
              f'{closed.state} undelivered={closed.is_undelivered}')
        check('the reason still says the peer was busy', 'PeerBusyError' in (closed.error or ''),
              str(closed.error))
        check('no transcript is watched for an answer that cannot come', looks['count'] == 0,
              str(looks))
        check('so the sender is not kept waiting past the window', elapsed < 2.0,
              f'{elapsed:.2f}s')
        check('the sender is told, and that it never landed',
              len(notices) == 1 and 'NOT delivered' in notices[0]
              and 'reached' not in notices[0].split('\n\n')[1], str(notices))

        # a reply that met the same wall is closed the same way, and still not re-aimed:
        # only NotDeliveredError earns the reroute retries, and this change leaves that alone
        reply_job = _job(box, 'sid-busy-reply')
        reply_job.ui_shim = {'socket': '/panel'}
        reply_job.timeout = 0.2
        reply_id = box.submit(reply_job)
        _drain(box)
        closed_reply = box.find(reply_id)
        check('a reply that stayed unreachable is closed as undelivered too',
              closed_reply.state == outbox.STATE_FAILED and closed_reply.is_undelivered is True,
              f'{closed_reply.state} undelivered={closed_reply.is_undelivered}')
        check('and is not re-aimed and retried', reroutes == [], str(reroutes))

        # the busy lock another process holds is the other way of hearing "not now"
        session_id = 'sid-locked-' + uuid_hex()
        holder = threading.Event()

        def hold_the_lock():
            with registry.busy_lock(config.AGENT_CODEX, session_id, 'conv_other'):
                holder.set()
                time.sleep(1.0)

        keeper = threading.Thread(target=hold_the_lock, daemon=True)
        keeper.start()
        holder.wait(2)
        try:
            box.deliver = lambda job: {'session_id': job.target_session_id, 'reply': '',
                                       'is_new_session': False}
            locked_job = _job(box, session_id, wants_reply=True)
            locked_job.timeout = 0.2  # CLI path: the window is the job timeout
            locked_id = box.submit(locked_job)
            _drain(box)
            locked = box.find(locked_id)
            check('a session held past the window is closed as undelivered too',
                  locked.state == outbox.STATE_FAILED and locked.is_undelivered is True,
                  f'{locked.state} undelivered={locked.is_undelivered} {locked.error}')
        finally:
            keeper.join(timeout=3)
    finally:
        (outbox.BUSY_RETRY_SECONDS, outbox.RECOVERY_POLL_SECONDS,
         outbox.RECOVERY_WINDOW_SECONDS, config.PANEL_PATIENCE_SECONDS) = original


def test_a_shim_busy_answer_is_told_apart_from_a_real_failure() -> None:
    busy = {'ok': False, 'error': 'the panel session is busy with another turn'}
    inflight = {'ok': False, 'error': 'another bridged message is already in flight'}
    # a write that never went through: the message did not leave, so nothing is waited for
    broken = {'ok': False, 'error': 'failed to write to the claude process: EPIPE'}
    # a turn that ended badly after the hand-over: the peer has the message, its transcript
    # is where the answer (or the failure) will be
    aborted = {'ok': False, 'accepted': True, 'error': '{"message": "model overloaded"}'}

    original = bridge.uihook.send
    try:
        for response, expected, label in [
            (busy, outbox.PeerBusyError, 'a busy panel'),
            (inflight, outbox.PeerBusyError, 'a message already in flight'),
            (broken, outbox.NotDeliveredError, 'a broken pipe'),
            (aborted, bridge.BridgeError, 'a turn that failed after the hand-over'),
        ]:
            bridge.uihook.send = lambda *a, **kw: response
            try:
                bridge._call_via_panel('hi', 'sid', {'socket': '/s'}, 5, '/w')
                check(f'{label} raises something', False, 'nothing raised')
            except Exception as e:
                check(f'{label} is classified correctly', isinstance(e, expected),
                      f'{type(e).__name__} for {response["error"]!r}')
    finally:
        bridge.uihook.send = original


def test_a_panel_delivery_keeps_watching_after_the_transport_gives_up() -> None:
    """Giving up listening is not the peer giving up working.

    On the panel path the peer is a session we neither started nor stopped, so the socket
    timing out says nothing about its turn — thirteen deliveries were closed as failed today
    while their answers were being written.
    """
    original = (outbox.RECOVERY_POLL_SECONDS, outbox.RECOVERY_WINDOW_SECONDS)
    outbox.RECOVERY_POLL_SECONDS, outbox.RECOVERY_WINDOW_SECONDS = 0.02, 2
    try:
        box = outbox.Outbox()
        box.deliver = lambda job: (_ for _ in ()).throw(
            RuntimeError('IDE panel relay failed: turn did not complete within 600s'))

        looks = {'count': 0}

        def answer_on_the_third_look(job):
            looks['count'] += 1
            return '늦게 도착한 답' if looks['count'] >= 3 else None

        box.recover = answer_on_the_third_look

        job = _job(box, 'sid-panel', wants_reply=True)
        job.ui_shim = {'socket': '/panel'}  # panel path — the peer isn't something we can kill
        delivery_id = box.submit(job)
        _drain(box)

        finished = box.find(delivery_id)
        check('an answer written after the transport failed is still collected',
              finished.reply == '늦게 도착한 답', f'{finished.state} {finished.reply!r}')
        check('and it is marked as recovered', finished.is_reply_recovered is True)
        check('the transport failure is still recorded', finished.error is not None)
        check('and the record closes as failed, not left as awaiting-peer',
              finished.state == outbox.STATE_FAILED, finished.state)
    finally:
        outbox.RECOVERY_POLL_SECONDS, outbox.RECOVERY_WINDOW_SECONDS = original


def test_a_cli_delivery_does_not_wait_for_a_turn_that_was_killed() -> None:
    """The CLI turn was our own subprocess and the timeout killed its process group, so
    nothing more will be written and waiting would only stall the queue behind it."""
    original = (outbox.RECOVERY_POLL_SECONDS, outbox.RECOVERY_WINDOW_SECONDS)
    outbox.RECOVERY_POLL_SECONDS, outbox.RECOVERY_WINDOW_SECONDS = 0.02, 5
    try:
        box = outbox.Outbox()
        box.deliver = lambda job: (_ for _ in ()).throw(
            RuntimeError('peer agent did not answer within 600s'))
        looks = {'count': 0}
        box.recover = lambda job: (looks.update(count=looks['count'] + 1) or None)

        started = time.time()
        delivery_id = box.submit(_job(box, 'sid-cli', wants_reply=True))  # no ui_shim = CLI path
        _drain(box)
        elapsed = time.time() - started

        check('a killed turn is not waited on', looks['count'] == 1, str(looks))
        check('so the queue is not held open', elapsed < 1.0, f'{elapsed:.2f}s')
        check('and the delivery closes as failed',
              box.find(delivery_id).state == outbox.STATE_FAILED)
    finally:
        outbox.RECOVERY_POLL_SECONDS, outbox.RECOVERY_WINDOW_SECONDS = original


def test_recovery_is_skipped_when_the_transport_already_answered() -> None:
    box = outbox.Outbox()
    box.deliver = lambda job: {'session_id': job.target_session_id,
                               'reply': 'received normally', 'is_new_session': False}
    attempts = []
    box.recover = lambda job: attempts.append(job.delivery_id)

    delivery_id = box.submit(_job(box, 'sid-normal'))
    _drain(box)

    job = box.find(delivery_id)
    check('a delivered answer is not second-guessed', not attempts, str(attempts))
    check('and is not labelled recovered', job.is_reply_recovered is False)


def _write_claude_transcript(path: str, names: list, first_message: str) -> None:
    """A transcript shaped like Claude Code's: the name entry repeats as the session grows."""
    lines = []
    for name in names[:1]:
        lines.append(json.dumps({'type': 'custom-title', 'customTitle': name}))
    lines.append(json.dumps({
        'type': 'user', 'isSidechain': False, 'cwd': '/w', 'entrypoint': 'claude-vscode',
        'message': {'content': first_message}}))
    for name in names[1:]:
        lines.append(json.dumps({'type': 'custom-title', 'customTitle': name}))
    with open(path, 'w', encoding='utf-8') as f:
        f.write('\n'.join(lines) + '\n')


def test_a_conversations_own_name_is_what_it_is_called_by() -> None:
    """The incident's real cause: the name was there and the bridge was not reading it.

    A Claude conversation carries the name the human gave it, shown at the top of its panel and
    stored in the transcript. The bridge was inventing a title from the first message instead,
    so "the koppa_studio session" matched nothing it should have - and matched a path quoted
    inside an unrelated session's opening prompt.
    """
    with tempfile.TemporaryDirectory(prefix='claude-titles-') as store:
        named = store + '/11111111-1111-1111-1111-111111111111.jsonl'
        _write_claude_transcript(named, ['koppa_studio'], '.')
        parsed = discovery._parse_claude_session(named)
        check('a named conversation is titled by its name, not its first message',
              parsed is not None and parsed['title'] == 'koppa_studio',
              str(parsed and parsed['title']))
        check('and is marked as named', parsed is not None and parsed['is_named'] is True)

        # renames happen - 3 of the 11 named sessions on this machine had been renamed
        renamed = store + '/22222222-2222-2222-2222-222222222222.jsonl'
        _write_claude_transcript(renamed, ['studio_v4', 'studio_v4_orginial', 'studio_v4 2nd'],
                                 'first prompt')
        parsed = discovery._parse_claude_session(renamed)
        check('a renamed conversation answers to its current name',
              parsed is not None and parsed['title'] == 'studio_v4 2nd',
              str(parsed and parsed['title']))

        unnamed = store + '/33333333-3333-3333-3333-333333333333.jsonl'
        _write_claude_transcript(unnamed, [], 'implement the thing in /src/koppa_studio')
        parsed = discovery._parse_claude_session(unnamed)
        check('an unnamed conversation still falls back to its first message',
              parsed is not None and 'koppa_studio' in parsed['title'])
        check('but is not marked as named', parsed is not None and parsed['is_named'] is False)

        # the fallback title is not a name: it must not answer to a word inside it
        originals = discovery.list_sessions
        discovery.list_sessions = lambda agent, scope, cwd, limit=500, **kw: [
            discovery._parse_claude_session(unnamed)]
        try:
            check('a word quoted in an unnamed conversation is still not a name',
                  discovery.find_session_by_name('claude', 'koppa_studio') is None)
        finally:
            discovery.list_sessions = originals


def _write_long_claude_transcript(path: str, first_message: str, name: str = '') -> None:
    """A transcript long enough that its end is past the head window, named only at the end.

    This is the shape every real conversation reaches. `_write_claude_transcript` puts the
    first name ahead of the first message, so its sessions are named inside the head no
    matter how they grow - the one shape that cannot reproduce a late rename.
    """
    lines = [json.dumps({
        'type': 'user', 'isSidechain': False, 'cwd': '/w', 'entrypoint': 'claude-vscode',
        'message': {'content': first_message}})]
    lines += [json.dumps({'type': 'assistant', 'isSidechain': False, 'cwd': '/w',
                          'message': {'content': f'turn {i}'}})
              for i in range(discovery.CLAUDE_HEAD_LINES * 2)]
    if name:
        lines.append(json.dumps({'type': 'custom-title', 'customTitle': name}))
    with open(path, 'w', encoding='utf-8') as f:
        f.write('\n'.join(lines) + '\n')


def test_a_rename_after_the_head_window_is_still_the_conversations_name() -> None:
    """A conversation named once it was long could not be reached by the name on its panel.

    The name entry is appended wherever the transcript currently ends. The head was searched
    for it and the tail was only re-read when the head had already shown one, so a session
    named for the first time after CLAUDE_HEAD_LINES lines kept answering to its generated
    title - and `session_id='<the name on the panel>'` failed, which is the one address a
    human can be expected to give. Seen on a real store: 5391 lines, renamed at line 5388.

    Naming a conversation is how you address it, and conversations are named once they have
    turned out to matter - which is to say, once they are long.
    """
    with tempfile.TemporaryDirectory(prefix='claude-late-rename-') as store:
        late = store + '/44444444-4444-4444-4444-444444444444.jsonl'
        _write_long_claude_transcript(late, 'start on the store units', name='Implementation')
        parsed = discovery._parse_claude_session(late)
        check('a conversation named after the head window answers to that name',
              parsed is not None and parsed['title'] == 'Implementation',
              str(parsed and parsed['title']))
        check('and is marked as named', parsed is not None and parsed['is_named'] is True)

        # the tail is now read for every session, so a nameless one must not acquire a name
        nameless = store + '/55555555-5555-5555-5555-555555555555.jsonl'
        _write_long_claude_transcript(nameless, 'start on the store units')
        parsed = discovery._parse_claude_session(nameless)
        check('a long conversation with no name is still unnamed',
              parsed is not None and parsed['is_named'] is False,
              str(parsed and parsed['title']))

        # A real store rather than a stubbed list_sessions: the lookup is free to reach the
        # transcripts by whichever route it likes, so this keeps testing the same thing if
        # that route changes.
        with tempfile.TemporaryDirectory(prefix='claude-late-rename-store-') as root:
            project = root + '/projects/-w'
            os.makedirs(project)
            shutil.copy(late, project + '/44444444-4444-4444-4444-444444444444.jsonl')
            shutil.copy(nameless, project + '/55555555-5555-5555-5555-555555555555.jsonl')

            saved = config.CLAUDE_PROJECTS_DIR
            config.CLAUDE_PROJECTS_DIR = root + '/projects/'
            try:
                found = discovery.find_session_by_name('claude', 'Implementation')
            finally:
                config.CLAUDE_PROJECTS_DIR = saved

            check('and the late name is what the lookup finds it by',
                  (found or {}).get('session_id') == '44444444-4444-4444-4444-444444444444',
                  str(found and found.get('session_id')))


def _transcript_with_records(path: str, records: list) -> None:
    """A Claude transcript whose given records all fall past the head window.

    Without the padding the head scan finds the name and the tail reader is never reached, so
    every check here would pass with the tail reader broken - which is how these were first
    written.
    """
    with open(path, 'w', encoding='utf-8') as f:
        f.write(json.dumps({
            'type': 'user', 'isSidechain': False, 'cwd': '/w', 'entrypoint': 'claude-vscode',
            'message': {'content': 'open the store units'}}) + '\n')
        for index in range(discovery.CLAUDE_HEAD_LINES * 2):
            f.write(json.dumps({'type': 'assistant', 'isSidechain': False, 'cwd': '/w',
                                'message': {'content': f'turn {index}'}}) + '\n')
        for record in records:
            f.write(json.dumps(record) + '\n')


def _named(name: str) -> dict:
    return {'type': 'custom-title', 'customTitle': name}


def _bulk(size: int) -> dict:
    return {'type': 'assistant', 'isSidechain': False, 'cwd': '/w',
            'message': {'content': 'x' * size}}


def test_the_current_name_is_found_however_the_transcript_ends() -> None:
    """The end of a transcript is read backwards until a name is found, not in a fixed window.

    A single record here has been measured at 481,799 bytes, so a window chosen to mean "the
    last few hundred lines" can be spent entirely inside one record and miss the name written
    just before it. These are the shapes that a fixed window gets wrong.
    """
    with tempfile.TemporaryDirectory(prefix='claude-rename-shapes-') as store:
        def title_of(records):
            path = store + '/66666666-6666-4666-8666-666666666666.jsonl'
            _transcript_with_records(path, records)
            parsed = discovery._parse_claude_session(path)
            return parsed and parsed['title'], parsed and parsed['is_named']

        title, is_named = title_of([_named('Renamed late'), _bulk(70_000)])
        check('a name followed by one record larger than 64 KiB is still found',
              title == 'Renamed late' and is_named is True, str(title))

        title, _ = title_of([_named('Renamed late'), _bulk(481_799)])
        check('and one record larger than any plausible fixed window is still found',
              title == 'Renamed late', str(title))

        title, _ = title_of([_named('First name'), _bulk(2_000),
                             _named('Second name'), _bulk(2_000),
                             _named('Current name'), _bulk(2_000)])
        check('the most recent of several names is the one it answers to',
              title == 'Current name', str(title))

        quoting = {'type': 'assistant', 'isSidechain': False, 'cwd': '/w', 'message': {
            'content': 'the entry looks like {"type":"custom-title","customTitle":"Not this"}'}}
        title, is_named = title_of([_named('The real name'), quoting])
        check('a record merely quoting "custom-title" is not mistaken for one',
              title == 'The real name', str(title))

        title, is_named = title_of([quoting])
        check('and quoting it does not name an unnamed conversation',
              is_named is False, f'{title!r} named={is_named}')

        # A record that is not a rename but carries the field anyway. The type is what makes a
        # record a rename; taking any customTitle found would answer to this one.
        # The key spelled "custom-title" puts that exact text in the raw line, so this record
        # reaches the parse rather than being dropped by the cheap pre-filter. What rejects it
        # is its type.
        impostor = {'type': 'assistant', 'isSidechain': False, 'cwd': '/w',
                    'custom-title': 'a field, not a record type',
                    'customTitle': 'Not this either', 'message': {'content': 'a tool result'}}
        title, is_named = title_of([_named('The real name'), impostor])
        check('a record of another type carrying customTitle is not a rename',
              title == 'The real name', str(title))

        title, is_named = title_of([impostor])
        check('and it alone does not name the conversation',
              is_named is False, f'{title!r} named={is_named}')

        title, is_named = title_of([_bulk(200)])
        check('a conversation with no name is not given one', is_named is False, str(title))


def test_a_name_that_straddles_a_chunk_boundary_is_still_whole() -> None:
    """The chunk boundary is not a record boundary, so records are rejoined across it.

    The read works backwards in fixed chunks. A record that begins in one chunk and ends in
    the next arrives in two pieces, and a reader that judged each piece on its own would see
    two fragments of JSON and no name. These place a rename exactly across that seam, and
    make one longer than a whole chunk so it has to survive being split more than once.
    """
    with tempfile.TemporaryDirectory(prefix='claude-chunk-seam-') as store:
        path = store + '/88888888-8888-4888-8888-888888888888.jsonl'

        def title_after(trailing: int, name: str = 'Across the seam'):
            _transcript_with_records(path, [_named(name), _bulk(trailing)])
            parsed = discovery._parse_claude_session(path)
            return parsed and parsed['title']

        # walk the rename through a whole chunk's worth of offsets: wherever the boundary
        # falls inside it, it must still be read as one record
        misses = [offset for offset in range(65_400, 65_700, 17)
                  if title_after(offset) != 'Across the seam']
        check('a rename split across a chunk boundary is rejoined',
              not misses, f'missed at trailing offsets {misses[:5]}')

        long_name = 'Name ' + 'y' * 100_000
        _transcript_with_records(path, [_named(long_name), _bulk(70_000)])
        parsed = discovery._parse_claude_session(path)
        check('and a rename record longer than a chunk survives being split repeatedly',
              parsed is not None and parsed['title'] == long_name,
              str(parsed and parsed['title'])[:60])


def test_a_record_cut_off_by_the_search_bound_is_not_half_read() -> None:
    """The record the bound lands inside is incomplete by definition and is dropped.

    Everything before it is unreachable anyway, so a partial record carries no meaning - and
    feeding half a line to the parser is how a reader invents a name that was never written.
    """
    with tempfile.TemporaryDirectory(prefix='claude-cut-record-') as store:
        path = store + '/99999999-9999-4999-8999-999999999999.jsonl'
        # a rename made enormous so the cap falls inside it rather than between records
        straddling = 'Cut in half ' + 'z' * (discovery.TAIL_BYTES // 2)
        _transcript_with_records(path, [_named(straddling), _bulk(discovery.TAIL_BYTES)])

        records = list(discovery._reversed_records(path, discovery.TAIL_BYTES))
        unparsable = []
        for line in records:
            try:
                json.loads(line)
            except ValueError:
                unparsable.append(line[:40])
        check('every record handed back is whole enough to parse', not unparsable,
              str(unparsable[:2]))

        parsed = discovery._parse_claude_session(path)
        check('and a rename the bound cuts through does not name the conversation',
              parsed is not None and parsed['is_named'] is False,
              str(parsed and parsed['title'])[:60])


def test_a_name_further_back_than_the_search_bound_is_not_found() -> None:
    """The bound is a real limit, and this is what reaching it looks like.

    The read stops after TAIL_BYTES so that listing sessions cannot be made arbitrarily
    expensive by one enormous transcript. A name buried further back than that is not found,
    and the conversation falls back to its generated title - reachable by id, not by name.
    This is a deliberate trade rather than an oversight, so it is pinned here.
    """
    with tempfile.TemporaryDirectory(prefix='claude-rename-bound-') as store:
        path = store + '/77777777-7777-4777-8777-777777777777.jsonl'
        beyond = discovery.TAIL_BYTES + 100_000
        _transcript_with_records(path, [_named('Too far back'), _bulk(beyond)])

        parsed = discovery._parse_claude_session(path)
        check('a name further back than the bound is not found',
              parsed is not None and parsed['title'] != 'Too far back', str(parsed['title']))
        check('and the conversation is reported as unnamed rather than mis-named',
              parsed is not None and parsed['is_named'] is False, str(parsed['is_named']))

        read = list(discovery._reversed_records(path, discovery.TAIL_BYTES))
        check('the reader stopped at the bound rather than reading the whole file',
              sum(len(line) for line in read) <= discovery.TAIL_BYTES,
              f'{sum(len(line) for line in read)} of {os.path.getsize(path)} bytes')


def _titled(session_id, title, mtime, is_named, is_active=True, age_minutes=5):
    return {'session_id': session_id, 'title': title, 'mtime': mtime, 'is_named': is_named,
            'updated_at': '2026-09-21 10:00', 'age_minutes': age_minutes,
            'is_active': is_active, 'cwd': '/w', 'agent': 'claude'}


def test_a_name_two_conversations_answer_to_is_refused_rather_than_guessed() -> None:
    """Taking the freshest is a guess, made where the message is about to be written.

    A retired session keeps its name until somebody renames it, so "the newest" picks the
    replacement only by luck. The caller is told which conversations answer to the name, so it
    can address one exactly, and how to stop the name meaning two things.
    """
    shared = [_titled('replacement', 'billing-api', 300.0, True),
              _titled('retired', 'billing-api', 100.0, True, is_active=False, age_minutes=28800),
              _titled('unrelated', 'Studio primer', 50.0, True)]
    original = discovery.list_sessions
    discovery.list_sessions = lambda agent, scope, cwd, limit=500, **kw: list(shared)
    try:
        raised = None
        try:
            discovery.find_session_by_name('claude', 'billing-api')
        except Exception as e:
            raised = e
        check('a name two conversations answer to is refused, not resolved',
              isinstance(raised, discovery.AmbiguousSessionName),
              f'{type(raised).__name__}: {raised}')
        check('and both are listed, so the caller can address one by id',
              raised is not None and 'replacement' in str(raised) and 'retired' in str(raised),
              str(raised))
        check('and the refusal says to address one by its id',
              raised is not None and 'by its id' in str(raised), str(raised))
        check('and points at renaming the retired one, which is what fixes it for good',
              raised is not None and 'renaming' in str(raised), str(raised))
        check('a name only one conversation answers to still resolves',
              (discovery.find_session_by_name('claude', 'Studio primer') or {})
              .get('session_id') == 'unrelated')
    finally:
        discovery.list_sessions = original


def test_the_candidates_say_whether_each_name_was_assigned_or_generated() -> None:
    """Which is how a caller tells a retired conversation from its replacement.

    A generated title is not an address at all: the same opening prompt produces the same
    title, so it can be shared by conversations that were never named anything.
    """
    generated = [_titled('first-run', 'Fix the failing build', 300.0, False),
                 _titled('second-run', 'Fix the failing build', 100.0, False)]
    original = discovery.list_sessions
    discovery.list_sessions = lambda agent, scope, cwd, limit=500, **kw: list(generated)
    try:
        raised = None
        try:
            discovery.find_session_by_name('claude', 'Fix the failing build')
        except Exception as e:
            raised = e
        check('two sessions sharing a generated title are refused as well',
              isinstance(raised, discovery.AmbiguousSessionName),
              f'{type(raised).__name__}: {raised}')
        check('and the refusal says the title was generated, not chosen',
              raised is not None and 'generated from its first message' in str(raised),
              str(raised))

        discovery.list_sessions = lambda agent, scope, cwd, limit=500, **kw: [
            _titled('named-one', 'billing-api', 300.0, True),
            _titled('named-two', 'billing-api', 100.0, True)]
        raised = None
        try:
            discovery.find_session_by_name('claude', 'billing-api')
        except Exception as e:
            raised = e
        check('while a name somebody assigned is described as assigned',
              raised is not None and 'name assigned' in str(raised)
              and 'generated from its first message' not in str(raised), str(raised))
    finally:
        discovery.list_sessions = original


def test_a_name_found_only_inside_the_search_window_is_not_called_unique() -> None:
    """One match out of a capped scan is not proof of one match.

    It looks exactly like an ordinary successful lookup from the outside, which is why it is
    refused rather than logged: the alternative is delivering on the first match found under a
    cap, which is the guess AmbiguousSessionName exists to refuse.
    """
    many = [_titled('needle', 'billing-api', 300.0, True)] + [
        _titled(f'hay-{i}', f'something else {i}', 200.0 - i, True) for i in range(3)]
    original = discovery.list_sessions
    discovery.list_sessions = lambda agent, scope, cwd, limit=500, **kw: list(many)[:limit]
    try:
        raised = None
        try:
            discovery.find_session_by_name('claude', 'billing-api', limit=3)
        except Exception as e:
            raised = e
        check('a single match from a scan that hit its cap is refused',
              isinstance(raised, discovery.UnprovenSessionName),
              f'{type(raised).__name__}: {raised}')
        check('and the refusal says how far the search actually got',
              isinstance(raised, discovery.UnprovenSessionName) and raised.scanned == 3
              and ' 3 session(s)' in str(raised),
              str(raised))
        check('and says the id addresses the conversation whatever else carries the name',
              raised is not None and 'id addresses it exactly' in str(raised), str(raised))

        check('the same name resolves once the scan can see every session',
              (discovery.find_session_by_name('claude', 'billing-api', limit=10) or {})
              .get('session_id') == 'needle')
    finally:
        discovery.list_sessions = original


def test_a_codex_name_is_read_from_the_store_and_the_scan_bound_is_respected() -> None:
    """Two things a stubbed listing cannot show, so this builds a real Codex store.

    The Codex scan gives up after CODEX_SCAN_LIMIT rollout files whatever the name cap is, so
    a short result can be a scan that ran out rather than a store that did - and the count the
    caller is told has to be what was actually reached, not the cap that was asked for. The
    same store is the only place the name in session_index.jsonl is read, which is what makes
    a Codex thread's name an assigned one rather than something generated.
    """
    saved = (config.CODEX_SESSIONS_DIR, config.CODEX_SCAN_LIMIT,
             config.CODEX_SESSION_INDEX_PATH)
    with tempfile.TemporaryDirectory(prefix='codex-truncated-') as store:
        now = time.time()
        wanted = 'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee'
        twin = 'bbbbbbbb-cccc-dddd-eeee-ffffffffffff'
        _write_rollout(store, wanted, store + '/w', now)
        _write_rollout(store, twin, store + '/w', now - 5)
        for i in range(12):
            _write_rollout(store, f'0000000{i:04d}-0000-0000-0000-00000000000{i % 10}',
                           store + '/w', now - 100 - i)

        index = store + '/session_index.jsonl'
        with open(index, 'w', encoding='utf-8') as f:
            f.write(json.dumps({'id': wanted, 'thread_name': 'billing-api'}) + '\n')
            f.write(json.dumps({'id': twin, 'thread_name': 'billing-api'}) + '\n')

        config.CODEX_SESSIONS_DIR = store + '/'
        config.CODEX_SESSION_INDEX_PATH = index
        try:
            config.CODEX_SCAN_LIMIT = 500
            raised = None
            try:
                discovery.find_session_by_name('codex', 'billing-api', limit=100)
            except Exception as e:
                raised = e
            check('two Codex threads sharing an indexed name are refused',
                  isinstance(raised, discovery.AmbiguousSessionName),
                  f'{type(raised).__name__}: {raised}')
            check('and a name that came from session_index.jsonl is described as assigned',
                  raised is not None and 'name assigned' in str(raised)
                  and 'generated from its first message' not in str(raised), str(raised))

            with open(index, 'w', encoding='utf-8') as f:
                f.write(json.dumps({'id': wanted, 'thread_name': 'billing-api'}) + '\n')

            resolved = discovery.find_session_by_name('codex', 'billing-api', limit=100)
            check('one thread carrying the name resolves when the scan reaches the whole store',
                  (resolved or {}).get('session_id') == wanted, str(resolved))

            config.CODEX_SCAN_LIMIT = 4
            raised = None
            try:
                discovery.find_session_by_name('codex', 'billing-api', limit=100)
            except Exception as e:
                raised = e
            check('a name found inside a truncated Codex scan is not called unique',
                  isinstance(raised, discovery.UnprovenSessionName),
                  f'{type(raised).__name__}: {raised}')
            check('and the refusal counts what the search reached, not the cap it was given',
                  isinstance(raised, discovery.UnprovenSessionName)
                  and raised.scanned == 4 and ' 4 session(s)' in str(raised),
                  f'scanned={raised and getattr(raised, "scanned", None)}: {raised}')
        finally:
            (config.CODEX_SESSIONS_DIR, config.CODEX_SCAN_LIMIT,
             config.CODEX_SESSION_INDEX_PATH) = saved


def test_an_ambiguous_name_stops_the_send_rather_than_reaching_a_conversation() -> None:
    """The refusal has to reach the caller as a failed tool call, with nothing sent."""
    shared = [_titled('one', 'billing-api', 300.0, True),
              _titled('two', 'billing-api', 100.0, True)]
    originals = (discovery.list_sessions, discovery.find_session)
    discovery.list_sessions = lambda agent, scope, cwd, limit=500, **kw: list(shared)
    discovery.find_session = lambda agent, sid: None
    try:
        raised = None
        try:
            bridge._requested_session_id('claude', 'billing-api', '/w')
        except Exception as e:
            raised = e
        check('the bridge refuses the send outright, as a bridge failure',
              isinstance(raised, bridge.BridgeError),
              f'{type(raised).__name__}: {raised}')
        check('and says nothing was sent and nothing was created',
              raised is not None and 'Nothing was sent' in str(raised)
              and 'no session was created' in str(raised), str(raised))
        check('and carries the candidates through to the caller',
              raised is not None and 'one' in str(raised) and 'two' in str(raised), str(raised))
    finally:
        (discovery.list_sessions, discovery.find_session) = originals


def test_a_store_entry_answers_only_for_the_session_it_actually_holds() -> None:
    """Two ways a lookup by id can answer for a conversation nobody asked about.

    A name is not a location: a transcript in the store can be a symlink to a file outside it,
    and reading it answers with whatever that file contains. And the name of a Codex rollout is
    not what makes it that session's - the record inside says whose it is - so a file whose two
    disagree answers for the session named in its payload rather than the one that was asked
    for. Both are the mistake the id-shape check fixed, one layer further in: trusting a name
    to say what something is.
    """
    saved = (config.CLAUDE_PROJECTS_DIR, config.CODEX_SESSIONS_DIR)
    asked = 'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee'
    other = 'ffffffff-9999-8888-7777-666666666666'
    try:
        with tempfile.TemporaryDirectory(prefix='codex-mismatch-') as codex_store:
            _write_rollout(codex_store, other, '/w', time.time())
            day = codex_store + '/2026/08/08'
            # a copy carrying the asked-for id in its name while still declaring `other`
            shutil.copyfile(f'{day}/rollout-2026-08-08T00-00-00-{other}.jsonl',
                            f'{day}/rollout-2026-08-08T00-00-00-{asked}.jsonl')
            config.CODEX_SESSIONS_DIR = codex_store + '/'

            check('a rollout named for one session but declaring another is not an answer',
                  discovery.find_session('codex', asked) is None,
                  str(discovery.find_session('codex', asked)))
            check('while the session it really holds is still reachable by its own id',
                  (discovery.find_session('codex', other) or {}).get('session_id') == other)

        with tempfile.TemporaryDirectory(prefix='outside-store-') as outside:
            real = outside + '/secret.jsonl'
            with open(real, 'w', encoding='utf-8') as f:
                f.write(json.dumps({'sessionId': asked, 'cwd': '/elsewhere', 'type': 'user',
                                    'message': {'role': 'user', 'content': 'outside'}}) + '\n')
            with tempfile.TemporaryDirectory(prefix='claude-store-') as claude_store:
                os.makedirs(claude_store + '/-w')
                os.symlink(real, f'{claude_store}/-w/{asked}.jsonl')
                config.CLAUDE_PROJECTS_DIR = claude_store + '/'

                check('a transcript that resolves outside the store is not read from it',
                      discovery.find_session('claude', asked) is None,
                      str(discovery.find_session('claude', asked)))
                check('and the containment test agrees about where that file really is',
                      not discovery.is_inside(f'{claude_store}/-w/{asked}.jsonl', claude_store)
                      and discovery.is_inside(real, outside))

            _write_rollout(outside, asked, '/elsewhere', time.time())
            with tempfile.TemporaryDirectory(prefix='codex-store-') as codex_store:
                day = codex_store + '/2026/08/08'
                os.makedirs(day)
                os.symlink(f'{outside}/2026/08/08/rollout-2026-08-08T00-00-00-{asked}.jsonl',
                           f'{day}/rollout-2026-08-08T00-00-00-{asked}.jsonl')
                config.CODEX_SESSIONS_DIR = codex_store + '/'

                check('nor is a rollout that resolves outside the Codex store',
                      discovery.find_session('codex', asked) is None,
                      str(discovery.find_session('codex', asked)))
    finally:
        (config.CLAUDE_PROJECTS_DIR, config.CODEX_SESSIONS_DIR) = saved


def test_a_session_id_cannot_name_a_lock_outside_the_lock_directory() -> None:
    """The id a reply is addressed with is whatever the calling client declared about itself.

    `caller_session_from_meta` takes the thread id out of the turn metadata and nothing checks
    its shape, so it reaches the lock name as it arrived. Interpolated into that name, a `/`
    puts the claim somewhere other than where every other claim is looked for: the bridge would
    believe it held a lock that nothing else consults, which is exclusion that silently is not.
    """
    ordinary = '01a0b4b3-c75a-77d2-95b6-be4299edf5f9'
    check('an ordinary id still names a lock, in the lock directory',
          os.path.dirname(os.path.realpath(registry._lock_path(config.AGENT_CODEX, ordinary)))
          == os.path.realpath(config.LOCK_DIR))

    for crafted in ('../../../../tmp/escaped', 'a/b', '../sibling'):
        raised = None
        try:
            registry._lock_path(config.AGENT_CODEX, crafted)
        except Exception as e:
            raised = e
        check(f'{crafted!r} is refused as a lock name',
              isinstance(raised, registry.UnusableSessionId),
              f'{type(raised).__name__}: {raised}')

    check('asking whether such an id is busy is answered, not raised',
          registry.read_busy_lock(config.AGENT_CODEX, '../../../../tmp/escaped') is None)


def test_a_session_named_in_capitals_still_reaches_its_own_panel() -> None:
    """A uuid is case-insensitive; the panel registry is not, and the two disagreed.

    `find_session` lowercases before it looks, so an id given in capitals resolves perfectly
    well - but the caller's own spelling was what got carried forward, and `find_live_session`
    compares ids as plain strings. So the panel showing that very conversation was not
    recognised as its panel, and the message was delivered by resuming the session in a new
    process instead: a second agent started for a conversation open in the editor.

    Nothing rejects a capitalised id, and nothing warns - the send succeeds and reports a
    `cli-resume`, which is exactly what it would say for a session that really was dormant.
    """
    from cross_agent_mcp import uihook

    canonical = 'a1b2c3d4-0000-4000-8000-0123456789ab'
    shouted = canonical.upper()
    panel = {'session_id': canonical, 'cwd': '/w', 'shim': {'pid': 7, 'socket': '/tmp/p.sock'},
             'last_seen': 1.0, 'is_foreign_window': False}

    originals = (uihook.is_enabled, uihook.find_live_sessions, uihook.find_foreign_sessions,
                 discovery.find_session)
    uihook.is_enabled = lambda: True
    uihook.find_live_sessions = lambda agent: [panel]
    uihook.find_foreign_sessions = lambda agent: []
    # the store answers for either spelling, because find_session lowercases before looking
    discovery.find_session = lambda agent, sid: (
        {'session_id': canonical, 'cwd': '/w', 'mtime': 1.0, 'is_active': True,
         'agent': agent, 'source': 'disk'} if str(sid).lower() == canonical else None)
    try:
        check('the lowercase spelling reaches the panel, as it always did',
              (bridge._resolve_target(config.AGENT_CLAUDE, canonical, 'cwd', '/w', False, [])
               or {}).get('ui_shim') is not None)

        wanted, requested = bridge._requested_session_id(config.AGENT_CLAUDE, shouted, '/w')
        check('a capitalised id resolves to the one the store knows it by',
              wanted == canonical, str(wanted))
        check("while the caller's own spelling is kept for reporting back to them",
              requested == shouted, str(requested))

        target = bridge._resolve_target(config.AGENT_CLAUDE, shouted, 'cwd', '/w', False, [])
        check('so the same session reaches the same panel when it is named in capitals',
              (target or {}).get('ui_shim') is not None,
              f'routed to {"panel" if (target or {}).get("ui_shim") else "cli resume"}')
        check('and it is the panel for that conversation, not some other one',
              (target or {}).get('session_id') == canonical, str((target or {}).get('session_id')))
    finally:
        (uihook.is_enabled, uihook.find_live_sessions, uihook.find_foreign_sessions,
         discovery.find_session) = originals


def test_a_session_name_matches_exactly_or_not_at_all() -> None:
    """The incident: 'koppa_studio' matched a path quoted inside an old session's first message.

    A Claude session has no name of its own - its title is whatever the human typed first - so
    substring matching turned any quoted path into a name and resumed a months-old session
    headlessly, where nobody was watching it work.
    """
    sessions = [
        {'session_id': 'old-one', 'title': 'K-Oppa Studio 4를 구현하라. 쓰기는 '
                                            '/Users/x/source_code/koppa_studio 아래', 'mtime': 200.0},
        {'session_id': 'audit', 'title': 'Codex 감사 — koppa_studio_v4 결함', 'mtime': 100.0},
        {'session_id': 'named', 'title': 'Studio primer', 'mtime': 50.0},
    ]
    original = discovery.list_sessions
    discovery.list_sessions = lambda agent, scope, cwd, limit=500, **kw: list(sessions)

    try:
        check('a name that only appears inside a title does not match',
              discovery.find_session_by_name('claude', 'koppa_studio') is None)
        check('an exact title still matches',
              (discovery.find_session_by_name('claude', 'Studio primer') or {})
              .get('session_id') == 'named')
        check('matching ignores case and spacing',
              (discovery.find_session_by_name('claude', '  studio   PRIMER ') or {})
              .get('session_id') == 'named')

        near = discovery.suggest_session_names('claude', 'koppa_studio')
        check('the near misses are offered as suggestions instead', len(near) == 2, str(near))
    finally:
        discovery.list_sessions = original


def test_a_session_id_is_recognised_by_its_shape_and_never_used_as_a_pattern() -> None:
    """`find_session` spliced whatever it was given into a glob, so `*` found some other session.

    A session is looked up by file name, and a name, a wildcard or a path is not an id. Answering
    a wildcard with whichever session the glob listed first sent a relay to a conversation nobody
    named, and the receipt reported it as the caller's own address.
    """
    from cross_agent_mcp import uihook

    real_id = '6c09c546-1111-4222-8333-444455556666'
    other_id = '01a0c298-aaaa-4bbb-8ccc-ddddeeeeffff'
    not_ids = ['*', '????????-*', '[0-9a-f]*', real_id[:8] + '*', '*' + real_id[-12:],
               '', ' ' + real_id, real_id + '\n', real_id[:-1],
               '../projects/-w/' + real_id, None]

    saved = (config.CLAUDE_PROJECTS_DIR, config.CODEX_SESSIONS_DIR, uihook.is_enabled)
    with tempfile.TemporaryDirectory(prefix='claude-id-shape-') as root, \
            tempfile.TemporaryDirectory(prefix='codex-id-shape-') as codex_store:
        project = root + '/projects/-w'
        os.makedirs(project)
        _write_claude_transcript(project + f'/{real_id}.jsonl', ['The named one'], 'hello')
        _write_claude_transcript(project + f'/{other_id}.jsonl', [], 'something else')
        now = time.time()
        _write_rollout(codex_store, real_id, '/w', now)
        _write_rollout(codex_store, other_id, '/w', now - 5)

        config.CLAUDE_PROJECTS_DIR = root + '/projects/'
        config.CODEX_SESSIONS_DIR = codex_store + '/'
        uihook.is_enabled = lambda: False
        try:
            for agent in (config.AGENT_CLAUDE, config.AGENT_CODEX):
                found = discovery.find_session(agent, real_id)
                check(f'{agent}: an id is looked up exactly',
                      (found or {}).get('session_id') == real_id,
                      str(found and found.get('session_id')))

                capitals = discovery.find_session(agent, real_id.upper())
                check(f'{agent}: the same id in capitals finds the same session',
                      (capitals or {}).get('session_id') == real_id,
                      str(capitals and capitals.get('session_id')))

                leaked = [(value, discovery.find_session(agent, value)['session_id'])
                          for value in not_ids if discovery.find_session(agent, value)]
                check(f'{agent}: a wildcard, a path, or anything else that is not an id finds '
                      'nothing', not leaked, str(leaked[:3]))

                for value in ('*', '????????-*'):
                    try:
                        target = bridge._resolve_target(agent, value, 'cwd', '/w', False, [])
                        check(f'{agent}: session_id={value!r} is refused, not resolved to '
                              'another session', False, str(target and target.get('session_id')))
                    except bridge.BridgeError:
                        check(f'{agent}: session_id={value!r} is refused, not resolved to '
                              'another session', True)

            by_id = bridge._requested_session_id(config.AGENT_CLAUDE, real_id, '/w')
            check('an exact id still resolves to itself', by_id == (real_id, real_id), str(by_id))
            by_name = bridge._requested_session_id(config.AGENT_CLAUDE, 'The named one', '/w')
            check('and a conversation name still resolves to its session',
                  by_name == (real_id, 'The named one'), str(by_name))
        finally:
            (config.CLAUDE_PROJECTS_DIR, config.CODEX_SESSIONS_DIR, uihook.is_enabled) = saved


def test_a_named_session_is_never_silently_created() -> None:
    originals = (discovery.find_session, discovery.find_session_by_name,
                 discovery.suggest_session_names)
    discovery.find_session = lambda agent, session_id: None
    discovery.find_session_by_name = lambda agent, name: None
    discovery.suggest_session_names = lambda agent, name, **kw: ['Some other title']

    try:
        bridge._requested_session_id('codex', 'no-such-name', '/w')
        check('an unknown session name fails instead of opening a new conversation', False,
              'no error raised')
    except bridge.BridgeError as e:
        message = str(e)
        check('an unknown session name fails instead of opening a new conversation',
              'no session was created' in message, message)
        check('and the error offers the titles it did see',
              'Some other title' in message, message)
    finally:
        (discovery.find_session, discovery.find_session_by_name,
         discovery.suggest_session_names) = originals


def test_naming_a_session_and_forcing_a_new_one_is_refused() -> None:
    try:
        bridge.send_message('codex', 'hello', session_id='some-name', is_new_session=True)
        check('session_id and new_session cannot be combined', False, 'no error raised')
    except bridge.BridgeError as e:
        check('session_id and new_session cannot be combined',
              'cannot be combined' in str(e) and 'Nothing was sent' in str(e), str(e))


def test_a_delivery_does_not_outlive_the_server_that_started_it() -> None:
    """An orphaned delivery keeps working unwatched, and frees the lock guarding its session.

    So the delivery's *process* must not outlive the server: shutting down kills the CLI and its
    tool tree, and that still holds. What changed on 2026-09-14, at the user's request relayed
    by koppa, is the delivery's *record*: it now does outlive the server, written from the moment
    the delivery is queued, so another server can report it as orphaned and read its answer from
    the peer transcript. Nothing is resumed or resent from it - see
    test_an_orphaned_delivery_is_reported_by_another_server.
    """
    with tempfile.TemporaryDirectory(prefix='orphan-') as work_dir:
        marker = work_dir + '/child.pid'
        command = ['/bin/bash', '-c', f'sleep 45 & echo $! > {marker}; wait']
        started = threading.Event()

        def deliver():
            started.set()
            with contextlib_suppress():
                bridge._run_cli(command, work_dir, dict(os.environ), timeout=40)

        worker = threading.Thread(target=deliver, daemon=True)
        worker.start()
        started.wait(5)

        deadline = time.time() + 5
        while not os.path.exists(marker) and time.time() < deadline:
            time.sleep(0.05)
        grandchild = int(open(marker).read().strip())
        check('the delivery is running before we shut down',
              registry._is_pid_alive(grandchild))

        bridge.terminate_live_children()

        deadline = time.time() + 10
        while registry._is_pid_alive(grandchild) and time.time() < deadline:
            time.sleep(0.1)
        check('shutting the server down takes its deliveries with it',
              not registry._is_pid_alive(grandchild), f'pid {grandchild} still alive')
        worker.join(timeout=5)


def test_a_stopping_server_stops_every_delivery_under_one_grace() -> None:
    """Deliveries used to be stopped one after another, a grace each, and each record written and
    its sender told before the next was touched. A front now kills a worker that is slow to go,
    so with a few deliveries running the last ones would have been left behind, still working."""
    with tempfile.TemporaryDirectory(prefix='orphan-') as work_dir:
        markers = [f'{work_dir}/child{n}.pid' for n in range(3)]
        workers = []
        for marker in markers:
            # ignores SIGTERM, as a busy CLI may: only the SIGKILL after the grace ends it
            command = ['/bin/bash', '-c', f'trap "" TERM; sleep 45 & echo $! > {marker}; wait']

            def deliver(command=command):
                with contextlib_suppress():
                    bridge._run_cli(command, work_dir, dict(os.environ), timeout=40)

            worker = threading.Thread(target=deliver, daemon=True)
            worker.start()
            workers.append(worker)

        def pids():
            found = []
            for marker in markers:
                with contextlib_suppress():
                    found.append(int(open(marker).read().strip()))
            return found

        deadline = time.time() + 10
        while len(pids()) < len(markers) and time.time() < deadline:
            time.sleep(0.05)
        grandchildren = pids()
        check('three deliveries are running before we shut down',
              len(grandchildren) == 3 and all(registry._is_pid_alive(p) for p in grandchildren),
              grandchildren)

        started = time.time()
        bridge.terminate_live_children()
        took = time.time() - started
        deadline = time.time() + 5
        while any(registry._is_pid_alive(p) for p in grandchildren) and time.time() < deadline:
            time.sleep(0.1)
        alive = [p for p in grandchildren if registry._is_pid_alive(p)]
        check('every one is gone, within one grace rather than one each',
              not alive and took < 2 * bridge.KILL_GRACE_SECONDS, (round(took, 2), alive))
        for worker in workers:
            worker.join(timeout=5)


# ------------------------------------------- recovery reads finished turns, not fragments

def _claude_line(text: str, stop_reason, request_id: str, at: float, kind: str = 'text') -> str:
    import datetime
    stamp = datetime.datetime.fromtimestamp(at, datetime.timezone.utc).isoformat()
    block = ({'type': 'thinking', 'thinking': text} if kind == 'thinking'
             else {'type': 'text', 'text': text})
    return json.dumps({
        'type': 'assistant', 'requestId': request_id,
        'timestamp': stamp.replace('+00:00', 'Z'),
        'message': {'stop_reason': stop_reason, 'content': [block]},
    })


def _human_line(text: str, at: float) -> str:
    import datetime
    stamp = datetime.datetime.fromtimestamp(at, datetime.timezone.utc).isoformat()
    return json.dumps({'type': 'user', 'timestamp': stamp.replace('+00:00', 'Z'),
                       'message': {'role': 'user', 'content': [{'type': 'text', 'text': text}]}})


def test_recovery_waits_for_a_claude_turn_to_finish() -> None:
    """The incident: a 600s relay timed out, recovery read "reverting provenance now", and the
    requester acted on it as a report. That line was written between two tool calls, and the
    transcript says so - stop_reason=tool_use. Only a turn that ended has an answer."""
    sent_at = 1_788_000_000.0
    with tempfile.TemporaryDirectory(prefix='claude-turns-') as store:
        path = store + '/session.jsonl'
        original = discovery.find_session
        discovery.find_session = lambda agent, sid: {'path': path}
        try:
            lines = [_claude_line('`--source`를 넣느라 provenance가 갈렸습니다. 원래 값으로 되돌립니다.',
                                  'tool_use', 'r1', sent_at + 60)]
            open(path, 'w', encoding='utf-8').write('\n'.join(lines) + '\n')
            progress = discovery.peer_progress('claude', 'sid', after=sent_at)
            check('a message written between tool calls is not an answer',
                  progress['answer'] is None, str(progress))
            check('and the peer is reported as still working', progress['is_working'] is True)

            # the turn ends: thinking and text arrive as two entries of one response
            lines += [_claude_line('정리하자면', 'end_turn', 'r2', sent_at + 300, kind='thinking'),
                      _claude_line('원복 완료. 11장 등록했습니다.', 'end_turn', 'r2', sent_at + 301)]
            open(path, 'w', encoding='utf-8').write('\n'.join(lines) + '\n')
            progress = discovery.peer_progress('claude', 'sid', after=sent_at)
            check('the finished turn is the answer',
                  progress['answer'] == '원복 완료. 11장 등록했습니다.', str(progress['answer']))
            check('and the peer is no longer working', progress['is_working'] is False)
            check('last_agent_message reads the same finished turn',
                  discovery.last_agent_message('claude', 'sid', after=sent_at)
                  == '원복 완료. 11장 등록했습니다.')

            # the human asks something next: the answer stands, and the peer is busy again
            lines.append(_human_line('다음 건 진행해', sent_at + 400))
            open(path, 'w', encoding='utf-8').write('\n'.join(lines) + '\n')
            progress = discovery.peer_progress('claude', 'sid', after=sent_at)
            check('a new human question does not unmake the finished answer',
                  progress['answer'] == '원복 완료. 11장 등록했습니다.')
            check('but does mean the peer is working again', progress['is_working'] is True)
        finally:
            discovery.find_session = original


def _codex_line(kind: str, payload: dict, at: float) -> str:
    import datetime
    stamp = datetime.datetime.fromtimestamp(at, datetime.timezone.utc).isoformat()
    return json.dumps({'timestamp': stamp.replace('+00:00', 'Z'), 'type': kind,
                       'payload': payload})


def test_recovery_reads_the_codex_turn_the_app_server_closed() -> None:
    """A rollout brackets each turn with task_started/task_complete, and the completion names
    the answer. Anything the agent said in between is narration between tool calls."""
    sent_at = 1_788_000_000.0
    token = 'req_1788000000000_abcdef'
    with tempfile.TemporaryDirectory(prefix='codex-turns-') as store:
        path = store + '/rollout.jsonl'
        original = discovery.find_session
        discovery.find_session = lambda agent, sid: {'path': path}
        try:
            lines = [
                _codex_line('event_msg', {'type': 'task_started', 'turn_id': 'tA'}, sent_at + 5),
                _codex_line('response_item', {'type': 'message', 'role': 'assistant',
                                              'content': [{'type': 'output_text',
                                                           'text': '2차 요청서를 확인했습니다. 시작합니다.'}]},
                            sent_at + 30),
            ]
            open(path, 'w', encoding='utf-8').write('\n'.join(lines) + '\n')
            progress = discovery.peer_progress('codex', 'sid', after=sent_at, token=token)
            check('an assistant message inside an open turn is not an answer',
                  progress['answer'] is None, str(progress))
            check('and the thread is reported as working', progress['is_working'] is True)

            lines.append(_codex_line('event_msg', {
                'type': 'task_complete', 'turn_id': 'tA',
                'last_agent_message': f'생성 완료: 11장.\n{token}'}, sent_at + 500))
            open(path, 'w', encoding='utf-8').write('\n'.join(lines) + '\n')
            progress = discovery.peer_progress('codex', 'sid', after=sent_at, token=token)
            check('task_complete carries the answer',
                  (progress['answer'] or '').startswith('생성 완료: 11장.'), str(progress['answer']))
            check('and the thread is idle', progress['is_working'] is False)

            # a completion that names no message falls back to the turn's last spoken item
            lines = [
                _codex_line('event_msg', {'type': 'task_started', 'turn_id': 'tB'}, sent_at + 5),
                _codex_line('event_msg', {'type': 'item_completed', 'turn_id': 'tB',
                                          'item': {'type': 'AgentMessage', 'text': '마지막 항목 발화'}},
                            sent_at + 40),
                _codex_line('event_msg', {'type': 'task_complete', 'turn_id': 'tB',
                                          'last_agent_message': None}, sent_at + 41),
            ]
            open(path, 'w', encoding='utf-8').write('\n'.join(lines) + '\n')
            check('an empty completion is filled from the turn\'s last agent item',
                  discovery.last_agent_message('codex', 'sid', after=sent_at) == '마지막 항목 발화')

            # a rollout without task events (older Codex) still yields its last message
            lines = [_codex_line('response_item', {'type': 'message', 'role': 'assistant',
                                                   'content': [{'type': 'output_text',
                                                                'text': '옛 형식의 답'}]},
                                 sent_at + 10)]
            open(path, 'w', encoding='utf-8').write('\n'.join(lines) + '\n')
            check('a legacy rollout falls back to its last message',
                  discovery.last_agent_message('codex', 'sid', after=sent_at) == '옛 형식의 답')
        finally:
            discovery.find_session = original


def test_a_later_human_turn_does_not_hide_the_echoed_answer() -> None:
    """The panel is the human's session too. After the peer answered us, the human asked it
    something else - both turns postdate our request, and only one of them echoes our id."""
    sent_at = 1_788_000_000.0
    mine = 'req_1788000000000_aaaaaa'
    with tempfile.TemporaryDirectory(prefix='claude-turns-') as store:
        path = store + '/session.jsonl'
        original = discovery.find_session
        discovery.find_session = lambda agent, sid: {'path': path}
        try:
            lines = [_claude_line(f'등록 완료했습니다.\n{mine}', 'end_turn', 'r1', sent_at + 100),
                     _claude_line('네, 다음은 소라 세트입니다.', 'end_turn', 'r2', sent_at + 900)]
            open(path, 'w', encoding='utf-8').write('\n'.join(lines) + '\n')
            check('the turn that echoes our id is the answer, not the newer human exchange',
                  (discovery.last_agent_message('claude', 'sid', after=sent_at, token=mine) or '')
                  .startswith('등록 완료했습니다.'))

            # a peer that echoes nothing has not answered *this* request, however fresh
            lines = [_claude_line('토큰 없이 답합니다.', 'end_turn', 'r1', sent_at + 100)]
            open(path, 'w', encoding='utf-8').write('\n'.join(lines) + '\n')
            check('a turn that echoes nothing is not reported as the answer',
                  discovery.last_agent_message('claude', 'sid', after=sent_at, token=mine)
                  is None)
            progress = discovery.peer_progress('claude', 'sid', after=sent_at, token=mine)
            check('it is offered as context instead',
                  progress.get('unmatched_turn') == '토큰 없이 답합니다.'
                  and progress.get('answer') is None, str(progress)[:200])
        finally:
            discovery.find_session = original


# ------------------------------------ the outbox tells the truth about how a delivery ended

def test_giving_up_watching_closes_the_delivery_as_failed() -> None:
    """The residue: 26 records sat in awaiting-peer forever, because the watch set that state
    and nothing set it back when the watch ended empty."""
    original = (outbox.RECOVERY_POLL_SECONDS, outbox.RECOVERY_WINDOW_SECONDS)
    outbox.RECOVERY_POLL_SECONDS, outbox.RECOVERY_WINDOW_SECONDS = 0.02, 0.1
    try:
        box = outbox.Outbox()
        box.deliver = lambda job: (_ for _ in ()).throw(
            RuntimeError('IDE panel relay failed: turn still running after 3600s'))
        box.recover = lambda job: None

        job = _job(box, 'sid-silent', wants_reply=True)
        job.ui_shim = {'socket': '/panel'}
        delivery_id = box.submit(job)
        _drain(box)

        finished = box.find(delivery_id)
        check('a watch that ends empty closes the delivery as failed',
              finished.state == outbox.STATE_FAILED, finished.state)
        check('and keeps the transport error', finished.error is not None)
    finally:
        outbox.RECOVERY_POLL_SECONDS, outbox.RECOVERY_WINDOW_SECONDS = original


def test_a_reply_counts_as_delivered_once_the_peer_takes_it() -> None:
    """36 replies were recorded as failed today. Each had landed; what timed out was the
    sender's own next turn, which nobody needed to wait for."""
    awaits = []
    original = (bridge.uihook.send, bridge.uihook.await_turn)
    bridge.uihook.send = lambda *a, **kw: {
        'ok': False, 'pending': True, 'accepted': True, 'injectionId': 'xagent-1',
        'sessionId': 'sender-sid', 'error': 'turn still running after 0s'}
    bridge.uihook.await_turn = lambda shim, injection_id, timeout: (
        awaits.append(injection_id) or {'ok': True, 'sessionId': 'sender-sid', 'reply': 'x'})
    accepted = []
    try:
        result = bridge._call_via_panel('answer', 'sender-sid', {'socket': '/s'}, 600, '/w',
                                        on_accepted=lambda r: accepted.append(r), wants_result=False)
        check('a reply returns as soon as the peer has it', result['session_id'] == 'sender-sid')
        check('without waiting for the sender\'s next turn', awaits == [], str(awaits))
        check('and acceptance is reported', len(accepted) == 1)
    finally:
        bridge.uihook.send, bridge.uihook.await_turn = original


def test_a_panel_request_is_listened_to_until_the_turn_ends() -> None:
    """Turns of 500..820s were routine and the socket wait was 600s. Now the first wait only
    covers the hand-over; the answer is collected with as many awaits as the turn takes."""
    awaits = []
    original = (bridge.uihook.send, bridge.uihook.await_turn)
    bridge.uihook.send = lambda *a, **kw: {
        'ok': False, 'pending': True, 'accepted': True, 'injectionId': 'xagent-2',
        'sessionId': 'peer-sid'}

    def await_turn(shim, injection_id, timeout):
        awaits.append(timeout)
        if len(awaits) < 3:
            return {'ok': False, 'pending': True, 'accepted': True, 'injectionId': injection_id,
                    'sessionId': 'peer-sid', 'partial': '아직'}
        return {'ok': True, 'sessionId': 'peer-sid', 'reply': '11장 등록 완료'}

    bridge.uihook.await_turn = await_turn
    try:
        result = bridge._call_via_panel('do it', 'peer-sid', {'socket': '/s'}, 600, '/w',
                                        wants_result=True, patience=3600)
        check('the answer is collected after the turn ends', result['reply'] == '11장 등록 완료')
        check('across as many awaits as it took', len(awaits) == 3, str(awaits))
        check('each bounded by the await chunk',
              all(t <= bridge.PANEL_AWAIT_CHUNK_SECONDS for t in awaits), str(awaits))

        # Accepted turns outlive patience; it is an informational threshold, not a failure.
        long_awaits = []
        progress = []

        def ends_late(shim, injection_id, timeout):
            long_awaits.append(timeout)
            time.sleep(0.02)
            if len(long_awaits) == 4:
                return {'ok': True, 'sessionId': 'peer-sid', 'reply': 'long turn finished'}
            return {'ok': False, 'pending': True, 'injectionId': injection_id}

        bridge.uihook.await_turn = ends_late
        result = bridge._call_via_panel('do it', 'peer-sid', {'socket': '/s'}, 600, '/w',
                                        wants_result=True, patience=0.01,
                                        on_progress=lambda note: progress.append(note))
        check('an accepted panel turn keeps running beyond patience',
              result['reply'] == 'long turn finished' and len(long_awaits) == 4)
        check('one informational update replaces the old failure',
              len(progress) == 1 and 'still running' in progress[0]
              and 'will send it back' in progress[0], str(progress))
        long_awaits.clear()

        def broken_notice(note):
            raise RuntimeError('failed to build progress notice')

        result = bridge._call_via_panel('do it', 'peer-sid', {'socket': '/s'}, 600, '/w',
                                        wants_result=True, patience=0.01,
                                        on_progress=broken_notice)
        check('a failed informational notice never stops final answer collection',
              result['reply'] == 'long turn finished')
    finally:
        bridge.uihook.send, bridge.uihook.await_turn = original


def test_a_refusal_is_told_apart_from_a_broken_transport() -> None:
    cases = [
        ({'ok': False, 'accepted': False, 'error': 'thread x is not open in this panel'},
         outbox.NotDeliveredError, 'a current shim saying it never landed'),
        ({'ok': False, 'accepted': True, 'error': '{"message": "turn failed"}'},
         bridge.BridgeError, 'a current shim reporting a failed turn'),
        ({'ok': False, 'error': 'IDE panel relay failed: {"code": -32600, "message": "thread not found: 01a0"}'},
         outbox.NotDeliveredError, 'an older shim saying thread not found'),
        ({'ok': False, 'error': 'turn did not complete within 600s'},
         bridge.BridgeError, 'an older shim timing out'),
        ({'ok': False, 'error': 'the panel session is busy with another turn'},
         outbox.PeerBusyError, 'a busy peer'),
        ({'ok': False, 'accepted': False, 'error': 'panel shim unreachable: ConnectionRefusedError'},
         outbox.NotDeliveredError, 'a socket nobody answers'),
    ]
    for response, expected, label in cases:
        try:
            bridge._raise_for_panel_failure(response)
            check(f'{label} raises', False, 'nothing raised')
        except Exception as e:
            check(f'{label} is classified as {expected.__name__}', isinstance(e, expected),
                  type(e).__name__)
    check('a pending answer is not a failure',
          bridge._raise_for_panel_failure({'ok': False, 'pending': True}) is None)


def test_an_undelivered_request_is_refused_while_the_caller_is_still_there() -> None:
    """The lost-order case: send_to_codex said accepted=true, the app server said "thread not
    found" a second later, and nobody was told. The caller is still on the line for that
    second, so the refusal goes straight back to it."""
    notices = []
    originals = (bridge.caller.detect_caller, bridge._own_session_id, bridge._resolve_target,
                 bridge.uihook.send, outbox.OUTBOX.build_notice, bridge.registry.touch_pin)
    bridge.caller.detect_caller = lambda: {'agent': config.AGENT_CLAUDE, 'chain': []}
    bridge._own_session_id = lambda agent: 'sender-sid'
    bridge._resolve_target = lambda *a, **kw: {
        'agent': config.AGENT_CODEX, 'session_id': 'peer-' + uuid_hex(), 'cwd': None,
        'source': 'ide-panel', 'ui_shim': {'socket': '/nowhere', 'pid': 1}}
    bridge.uihook.send = lambda *a, **kw: {
        'ok': False, 'accepted': False,
        'error': '{"code": -32600, "message": "thread not found: 01a06f72"}'}
    outbox.OUTBOX.build_notice = lambda job: notices.append(job.delivery_id)
    bridge.registry.touch_pin = lambda agent, cwd: None
    try:
        started = time.time()
        result = bridge.send_message(config.AGENT_CODEX, 'register the images',
                                     conversation_id='conv_refused_' + uuid_hex())
        check('the refusal comes back in the tool result',
              result.get('ok') is False and result.get('accepted') is False, str(result)[:200])
        check('naming the cause', 'thread not found' in (result.get('error') or ''),
              str(result.get('error')))
        check('and saying the peer never got it', result.get('is_undelivered') is True)
        check('within seconds, not after a recovery window',
              time.time() - started < outbox.EARLY_FAILURE_WINDOW_SECONDS + 2,
              f'{time.time() - started:.1f}s')
        time.sleep(0.2)
        check('no notice is sent on top of the direct answer', notices == [], str(notices))
    finally:
        (bridge.caller.detect_caller, bridge._own_session_id, bridge._resolve_target,
         bridge.uihook.send, outbox.OUTBOX.build_notice, bridge.registry.touch_pin) = originals


def test_a_late_failure_is_announced_into_the_senders_session() -> None:
    """When the caller has already been told "accepted" and the delivery then fails, the
    failure has to travel the same way an answer would."""
    box = outbox.Outbox()
    outcomes = []

    def deliver(job):
        if job.kind == outbox.KIND_NOTICE:
            outcomes.append(('notice', job.target_session_id))
            return {'session_id': job.target_session_id, 'reply': '', 'is_new_session': False}
        raise outbox.NotDeliveredError('IDE panel relay refused: thread not found: 01a0')

    box.deliver = deliver
    box.recover = lambda job: outcomes.append(('recover', job.delivery_id))
    box.build_notice = lambda job: _notice(box, job)

    job = _job(box, 'sid-gone', wants_reply=True)
    job.report_failures_until = 0.0  # the caller left long ago
    delivery_id = box.submit(job)
    _drain(box)

    failed = box.find(delivery_id)
    check('the request closes as failed', failed.state == outbox.STATE_FAILED)
    check('marked as never delivered', failed.is_undelivered is True)
    check('nothing is recovered for a message that never landed',
          ('recover', delivery_id) not in outcomes, str(outcomes))
    check('and a notice is delivered to the sender', ('notice', 'sender-sid') in outcomes,
          str(outcomes))

    # the same failure inside the caller's window is the caller's to hear, not a notice
    outcomes.clear()
    job = _job(box, 'sid-gone', wants_reply=True)
    job.report_failures_until = time.time() + 5
    box.submit(job)
    _drain(box)
    check('a failure the caller is told about directly is not also announced',
          not any(kind == 'notice' for kind, _ in outcomes), str(outcomes))


def _notice(box: outbox.Outbox, failed: outbox.Job) -> outbox.Job:
    return outbox.Job(
        target_agent=failed.sender_agent, target_session_id=failed.sender_session_id,
        payload='=== CROSS-AGENT BRIDGE DELIVERY FAILED ===', run_cwd='/tmp', pin_cwd='/tmp',
        env={}, timeout=5, ui_shim=None, title=None, conversation_id=failed.conversation_id,
        hop=failed.hop, sender_agent=failed.target_agent,
        sender_session_id=failed.target_session_id, wants_reply=False, summary='notice',
        kind=outbox.KIND_NOTICE)


def test_a_reply_that_did_not_land_is_rerouted_and_retried() -> None:
    """The sender's tab was reopened while the peer worked: new process, new socket, and the
    old route refuses the connection. The answer is re-aimed and tried again."""
    original = outbox.UNDELIVERED_RETRY_SECONDS
    outbox.UNDELIVERED_RETRY_SECONDS = 0.01
    try:
        box = outbox.Outbox()
        attempts = {'count': 0}
        rerouted = []

        def deliver(job):
            attempts['count'] += 1
            if attempts['count'] == 1:
                raise outbox.NotDeliveredError('panel shim unreachable: ConnectionRefusedError')
            return {'session_id': job.target_session_id, 'reply': '', 'is_new_session': False}

        box.deliver = deliver
        box.reroute = lambda job: rerouted.append(job.delivery_id)

        delivery_id = box.submit(_job(box, 'sender-sid'))  # wants_reply=False: a reply
        _drain(box)
        job = box.find(delivery_id)
        check('a reply that never landed is tried again', job.state == outbox.STATE_DELIVERED,
              f'{job.state} {job.error}')
        check('after being re-aimed', rerouted == [delivery_id], str(rerouted))
        check('and the attempt count says so', job.attempts == 2, str(job.attempts))

        # a request is not retried blindly: its sender is told and decides
        attempts['count'] = 0
        rerouted.clear()
        delivery_id = box.submit(_job(box, 'peer-sid', wants_reply=True))
        _drain(box)
        job = box.find(delivery_id)
        check('a request that never landed is not resent on its own',
              job.state == outbox.STATE_FAILED and job.attempts == 1 and not rerouted,
              f'{job.state} attempts={job.attempts} rerouted={rerouted}')
    finally:
        outbox.UNDELIVERED_RETRY_SECONDS = original


# --------------------------------------------------- the shims keep a turn past the socket

class FakeAppServer:
    """Answers the shim's injected requests the way `codex app-server` would."""

    def __init__(self, shim, is_thread_loaded: bool) -> None:
        self.shim = shim
        self.is_thread_loaded = is_thread_loaded
        self.writes = []
        self.completes_turns = True

    def write(self, payload: str) -> None:
        message = json.loads(payload)
        self.writes.append(message['method'])
        threading.Timer(0.01, self._respond, args=(message,)).start()

    def _respond(self, message: dict) -> None:
        method, request_id, params = message['method'], message['id'], message['params']
        if method == 'thread/resume':
            self.is_thread_loaded = True
            self.shim._observe_from_server({'id': request_id, 'result': {
                'thread': {'id': params['threadId']}}})
        elif method == 'turn/start':
            if not self.is_thread_loaded:
                self.shim._observe_from_server({'id': request_id, 'error': {
                    'code': -32600, 'message': f'thread not found: {params["threadId"]}'}})
                return
            self.shim._observe_from_server({'id': request_id, 'result': {'turn': {'id': 'turn-1'}}})
            if self.completes_turns:
                self.complete(params['threadId'])

    def complete(self, thread_id: str) -> None:
        self.shim._observe_from_server({'method': 'item/completed', 'params': {
            'threadId': thread_id, 'turnId': 'turn-1',
            'item': {'type': 'agentMessage', 'text': 'PANEL_OK'}}})
        self.shim._observe_from_server({'method': 'turn/completed', 'params': {
            'threadId': thread_id, 'turn': {'id': 'turn-1', 'status': 'completed'}}})


def test_the_codex_launcher_uses_extension_discovery() -> None:
    """The launcher must not pin an old npm CLI ahead of extension discovery."""
    import subprocess

    root_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    with tempfile.TemporaryDirectory(prefix='codex-launcher-') as directory:
        extension_dir = directory + '/.vscode/extensions'
        bundled_dir = extension_dir + '/openai.chatgpt-26.1117.31558/bin/macos-aarch64'
        path_dir = directory + '/bin'
        os.makedirs(bundled_dir)
        os.makedirs(path_dir)
        for path, label in ((bundled_dir + '/codex', 'bundled'),
                            (path_dir + '/codex', 'path'),
                            (directory + '/override', 'override')):
            with open(path, 'w') as handle:
                handle.write(f'#!/bin/sh\nprintf "{label}\\n"\n')
            os.chmod(path, 0o700)

        environment = os.environ.copy()
        environment['HOME'] = directory
        environment['PATH'] = path_dir + ':/usr/bin:/bin'
        environment.pop('CROSS_AGENT_REAL_CODEX', None)

        def launch() -> str:
            result = subprocess.run(
                [root_dir + '/codex-shim.sh', '--version'], env=environment,
                capture_output=True, text=True, timeout=10,
            )
            check('Codex launcher exits successfully', result.returncode == 0,
                  result.stderr[:200])
            return result.stdout.strip()

        check('Codex launcher prefers the extension CLI over npm on PATH',
              launch() == 'bundled')
        environment['CROSS_AGENT_REAL_CODEX'] = directory + '/override'
        check('Codex launcher preserves an explicit CLI override', launch() == 'override')
        environment.pop('CROSS_AGENT_REAL_CODEX')
        shutil.rmtree(extension_dir)
        check('Codex launcher falls back to PATH without an extension', launch() == 'path')


def _codex_shim():
    from cross_agent_mcp.appserver_shim import CodexAppServerShim
    shim = CodexAppServerShim.__new__(CodexAppServerShim)
    shim.threads = {}
    shim.injections = {}
    shim.opens = {}
    shim.turns = {}
    shim.approvals = {}
    shim.item_threads = {}
    shim.open_turns = {}
    shim.state_lock = threading.Lock()
    shim.stdin_lock = threading.Lock()
    shim.last_user_activity = 0.0
    shim.argv = []
    shim.real_codex = ''
    shim.log = _quiet_log()
    return shim


def _claude_shim(session_id: str = 'sess-1'):
    from cross_agent_mcp.claude_shim import ClaudeStreamShim
    shim = ClaudeStreamShim.__new__(ClaudeStreamShim)
    shim.session_id = session_id
    shim.has_conversation = session_id is not None
    shim.cwd = '/w'
    shim.is_turn_active = False
    shim.injection = None
    shim.turns = {}
    shim.awaiting_approval = None
    shim.state_lock = threading.Lock()
    shim.stdin_lock = threading.Lock()
    shim.last_seen = time.time()
    shim.last_user_activity = 0.0
    shim.argv = []
    shim.real_binary = ''
    shim.log = _quiet_log()
    return shim


def test_the_codex_shim_reloads_a_thread_the_app_server_forgot() -> None:
    """Six orders were lost to "thread not found" today, and the only cure was a human typing
    into the Codex panel - which makes the extension send thread/resume. The shim sends it."""
    shim = _codex_shim()
    server = FakeAppServer(shim, is_thread_loaded=False)
    shim.write_to_child = server.write
    shim._observe_from_client({'method': 'turn/start', 'params': {'threadId': 'thr-1'}})

    result = shim.inject('hello', 'thr-1', timeout=5)
    check('a thread the app server forgot is resumed and the turn goes through',
          result.get('ok') is True and result.get('reply') == 'PANEL_OK', str(result)[:200])
    check('by resuming between the two attempts',
          server.writes == ['turn/start', 'thread/resume', 'turn/start'], str(server.writes))
    check('and the thread is known to be loaded again', shim._is_loaded('thr-1'))

    # a resume that fails leaves an honest refusal, marked as never delivered
    shim = _codex_shim()
    server = FakeAppServer(shim, is_thread_loaded=False)
    original_respond = server._respond

    def never_resumes(message):
        if message['method'] == 'thread/resume':
            shim._observe_from_server({'id': message['id'], 'error': {
                'code': -32600, 'message': 'no rollout found for thread'}})
            return
        original_respond(message)

    server._respond = never_resumes
    shim.write_to_child = server.write
    shim._observe_from_client({'method': 'turn/start', 'params': {'threadId': 'thr-2'}})
    result = shim.inject('hello', 'thr-2', timeout=5)
    check('a thread that cannot be brought back is refused, not waited on',
          result.get('ok') is False and result.get('accepted') is False
          and 'thread not found' in result.get('error', '')
          and 'thread/resume' in result.get('error', ''), str(result)[:300])


def test_the_codex_shim_resumes_first_when_it_saw_the_thread_close() -> None:
    shim = _codex_shim()
    server = FakeAppServer(shim, is_thread_loaded=True)
    shim.write_to_child = server.write
    shim._observe_from_client({'method': 'turn/start', 'params': {'threadId': 'thr-3'}})

    shim._observe_from_server({'method': 'thread/closed', 'params': {'threadId': 'thr-3'}})
    check('thread/closed marks the thread as unloaded', not shim._is_loaded('thr-3'))
    check('but does not forget it', 'thr-3' in shim.threads)

    server.is_thread_loaded = False
    result = shim.inject('hello', None, timeout=5)
    check('a thread seen closing is resumed before the turn is started',
          server.writes[:2] == ['thread/resume', 'turn/start'] and result.get('ok') is True,
          f'{server.writes} {str(result)[:120]}')

    shim._observe_from_server({'method': 'thread/status/changed', 'params': {
        'threadId': 'thr-3', 'status': {'type': 'notLoaded'}}})
    check('status notLoaded marks it as unloaded too', not shim._is_loaded('thr-3'))


def test_a_codex_turn_outliving_the_first_wait_can_be_awaited() -> None:
    """The 600s cut. The shim used to drop the turn when the socket wait ended; now the socket
    returns a receipt at acceptance and the turn is collected later, however long it takes."""
    shim = _codex_shim()
    server = FakeAppServer(shim, is_thread_loaded=True)
    server.completes_turns = False
    shim.write_to_child = server.write
    shim._observe_from_client({'method': 'turn/start', 'params': {'threadId': 'thr-4'}})

    receipt = shim.inject('long task', 'thr-4', timeout=600, accept_timeout=2)
    check('the hand-over returns a receipt, not an answer',
          receipt.get('pending') is True and receipt.get('accepted') is True
          and receipt.get('injectionId'), str(receipt)[:200])
    check('with the turn id the app server assigned', receipt.get('turnId') == 'turn-1')

    still = shim.await_turn(receipt['injectionId'], timeout=0.05)
    check('awaiting before the turn ends says so', still.get('pending') is True, str(still)[:120])

    threading.Timer(0.05, server.complete, args=('thr-4',)).start()
    done = shim.await_turn(receipt['injectionId'], timeout=2)
    check('awaiting after the turn ends returns the answer',
          done.get('ok') is True and done.get('reply') == 'PANEL_OK', str(done)[:200])

    again = shim.await_turn(receipt['injectionId'], timeout=0.05)
    check('a collected turn is gone', again.get('ok') is False and 'no turn' in again.get('error', ''))

    server.completes_turns = True
    old_style = shim.inject('x', 'thr-4', timeout=5)
    check('an old-style send without acceptTimeout still waits for the whole turn',
          old_style.get('ok') is True and old_style.get('reply') == 'PANEL_OK', str(old_style)[:160])


def test_the_claude_shim_hands_over_and_reports_later() -> None:
    from cross_agent_mcp.claude_shim import ClaudeStreamShim
    shim = ClaudeStreamShim.__new__(ClaudeStreamShim)
    shim.session_id = 'sess-1'
    shim.has_conversation = True
    shim.cwd = '/w'
    shim.is_turn_active = False
    shim.injection = None
    shim.turns = {}
    shim.awaiting_approval = None
    shim.state_lock = threading.Lock()
    shim.stdin_lock = threading.Lock()
    shim.last_seen = time.time()
    shim.last_user_activity = 0.0
    shim.log = _quiet_log()
    writes = []
    shim.write_to_child = lambda payload: writes.append(json.loads(payload))

    receipt = shim.inject('hello', 'sess-1', timeout=600, accept_timeout=2)
    check('the write going through is the receipt',
          receipt.get('pending') is True and receipt.get('accepted') is True, str(receipt)[:160])
    check('and the panel session is marked busy with it', shim.is_turn_active is True)

    shim._observe_from_agent({'type': 'assistant', 'session_id': 'sess-1',
                              'message': {'content': [{'type': 'text', 'text': '작업 중'}]}})
    still = shim.await_turn(receipt['injectionId'], timeout=0.05)
    check('mid-turn narration is only a partial', still.get('pending') is True
          and still.get('partial') == '작업 중', str(still)[:160])

    shim._observe_from_agent({'type': 'result', 'session_id': 'sess-1', 'result': '완료했습니다'})
    done = shim.await_turn(receipt['injectionId'], timeout=1)
    check('the CLI\'s own result ends the turn', done.get('ok') is True
          and done.get('reply') == '완료했습니다', str(done)[:160])
    check('and frees the session for the next message',
          shim.injection is None and shim.is_turn_active is False)

    check('a message for another session is refused as never landed',
          shim.inject('x', 'other', timeout=1).get('accepted') is False)


def test_a_long_panel_turn_keeps_its_busy_lock() -> None:
    """Patience now runs past two turn budgets, which is where another process used to judge a
    lock abandoned and start a second turn on the same session."""
    session_id = 'unit-ttl-' + os.urandom(4).hex()
    path = registry._lock_path(config.AGENT_CODEX, session_id)

    def age(by_seconds: float) -> None:
        record = json.load(open(path, encoding='utf-8'))
        record['started_at'] -= by_seconds
        json.dump(record, open(path, 'w', encoding='utf-8'))

    with registry.busy_lock(config.AGENT_CODEX, session_id, 'conv_ttl', ttl_seconds=5000):
        age(config.SEND_TIMEOUT_SECONDS * 2 + 60)
        check('a lock that declared its patience survives past two turn budgets',
              registry.read_busy_lock(config.AGENT_CODEX, session_id) is not None)
        age(5000)
        check('but not past its own patience',
              registry.read_busy_lock(config.AGENT_CODEX, session_id) is None)

    with registry.busy_lock(config.AGENT_CODEX, session_id, 'conv_ttl'):
        age(config.SEND_TIMEOUT_SECONDS * 2 + 60)
        check('a lock without a declared patience is judged as before',
              registry.read_busy_lock(config.AGENT_CODEX, session_id) is None)


def test_running_delivery_leases_are_renewed_without_stealing_locks() -> None:
    box = outbox.Outbox()
    job = _job(box, 'lease-' + uuid_hex(), wants_reply=True)
    job.state = outbox.STATE_AWAITING
    job.started_at = time.time()
    job.expires_at = time.time() + 0.05
    waiting = _job(box, job.target_session_id, wants_reply=True)
    waiting.expires_at = time.time() + 0.05
    box._queues[job.key()] = [waiting]
    outbox.persist(waiting)
    original = box._longest_run
    box._longest_run = lambda job: 0.12
    try:
        with registry.busy_lock('codex', job.target_session_id, job.conversation_id,
                                ttl_seconds=0.15) as token:
            with box._keep_alive(job, 0.15, token):
                time.sleep(0.3)
                record = outbox.read_record(job.delivery_id)
                check('a running delivery renews its on-disk lease past the original expiry',
                      record is not None and record['expires_at'] > time.time())
                queued_record = outbox.read_record(waiting.delivery_id)
                check('queued requests behind a long turn renew their leases without starting',
                      queued_record['expires_at'] > record['expires_at']
                      and queued_record['state'] == outbox.STATE_QUEUED
                      and queued_record['started_at'] is None)
                check('and its lock remains exclusive beyond its original TTL',
                      registry.read_busy_lock('codex', job.target_session_id) is not None)
                try:
                    with registry.busy_lock('codex', job.target_session_id, 'other'):
                        check('a second delivery cannot claim the renewed session', False)
                except registry.SessionBusyError:
                    check('a second delivery cannot claim the renewed session', True)
                check('an incorrect owner token cannot renew or replace the lock',
                      registry.renew_busy_lock('codex', job.target_session_id, 'wrong', 60)
                      is False)
        with registry.busy_lock('codex', job.target_session_id, 'replacement') as replacement:
            check('the original token cannot overwrite a replacement claim',
                  registry.renew_busy_lock('codex', job.target_session_id, token, 60) is False
                  and registry.read_busy_lock('codex', job.target_session_id)['token'] == replacement)
        check('the lease keeper stops and the busy lock is released at completion',
              registry.read_busy_lock('codex', job.target_session_id) is None)
    finally:
        box._longest_run = original


def test_a_long_panel_turn_pushes_information_then_its_final_answer_once() -> None:
    original = (outbox.OUTBOX, bridge.uihook.send, bridge.uihook.await_turn,
                bridge._panel_session, bridge.registry.touch_pin, config.PANEL_PATIENCE_SECONDS)
    box = outbox.Outbox()
    outbox.OUTBOX = box
    config.PANEL_PATIENCE_SECONDS = 0.01
    bridge._panel_session = _fake_panel('sender-sid')
    bridge.registry.touch_pin = lambda *a: None
    bridge.uihook.send = lambda *a, **kw: {
        'ok': False, 'pending': True, 'accepted': True, 'injectionId': 'long-turn',
        'sessionId': 'long-peer'}
    traffic = []
    awaits = []

    def await_turn(*a):
        awaits.append(1)
        time.sleep(0.02)
        if len(awaits) == 5:
            return {'ok': True, 'sessionId': 'long-peer', 'reply': 'late final answer'}
        return {'ok': False, 'pending': True, 'accepted': True, 'injectionId': 'long-turn',
                'sessionId': 'long-peer'}

    def deliver(job):
        if job.kind == outbox.KIND_REQUEST:
            return bridge._deliver(job)
        traffic.append((job.kind, job.target_session_id, job.payload))
        return {'session_id': job.target_session_id, 'reply': '', 'is_new_session': False}

    bridge.uihook.await_turn = await_turn
    box.deliver = deliver
    box.build_reply = bridge._build_reply_job
    box.build_notice = bridge._build_notice_job
    try:
        job = _job(box, 'long-peer', wants_reply=True)
        job.ui_shim = {'socket': '/fake-panel'}
        job.timeout = 0.01
        box.submit(job)
        _drain(box)
        check('the long panel request completes as delivered without a timeout error',
              job.state == outbox.STATE_DELIVERED and job.error is None)
        check('one INFO notice goes back to the sender, followed by one final reply',
              [kind for kind, sid, payload in traffic] == [outbox.KIND_PROGRESS, outbox.KIND_REPLY]
              and all(sid == 'sender-sid' for kind, sid, payload in traffic), str(traffic)[:200])
        check('the progress message is informational and asks for no resend',
              'PROGRESS (INFO)' in traffic[0][2] and 'Do not resend' in traffic[0][2]
              and 'DELIVERY FAILED' not in traffic[0][2])
        check('the final reply is collected through the normal route',
              'late final answer' in traffic[1][2])
        check('progress and final return deliveries are separate and persisted',
              job.progress_delivery_id != job.return_delivery_id
              and outbox.read_record(job.delivery_id)['progress_delivery_id'] == job.progress_delivery_id
              and job.return_delivery_id is not None)
    finally:
        (outbox.OUTBOX, bridge.uihook.send, bridge.uihook.await_turn,
         bridge._panel_session, bridge.registry.touch_pin, config.PANEL_PATIENCE_SECONDS) = original


def test_progress_never_waits_ahead_of_the_final_answer() -> None:
    box = outbox.Outbox()
    parent = _job(box, 'info-peer', wants_reply=True)
    parent.reply = 'final answer is ready'
    box._history.append(parent)
    info = _notice(box, parent)
    info.kind = outbox.KIND_PROGRESS
    info.parent_delivery_id = parent.delivery_id
    calls = []
    box.deliver = lambda job: calls.append(job.kind) or {
        'session_id': job.target_session_id, 'reply': '', 'is_new_session': False}
    box.submit(info)
    _drain(box)
    check('queued INFO is skipped once the final answer is already ready',
          info.is_undelivered and calls == [] and 'superseded' in info.error)

    def busy(job):
        calls.append(job.kind)
        raise outbox.PeerBusyError('the sender is busy with another turn')

    box.deliver = busy
    info = _notice(box, parent)
    info.kind = outbox.KIND_PROGRESS
    started = time.monotonic()
    try:
        box._deliver_with_retries(info)
        check('INFO does not busy-wait or retry in front of the final reply', False)
    except outbox.PeerBusyError:
        check('INFO does not busy-wait or retry in front of the final reply',
              time.monotonic() - started < 0.5 and calls == [outbox.KIND_PROGRESS])

    original = bridge.panel_state
    bridge.panel_state = lambda *a: {'is_turn_active': True}
    info.ui_shim = {'socket': '/fake'}
    try:
        try:
            bridge._deliver(info)
            check('INFO never queues a new panel turn behind a busy sender', False)
        except outbox.NotDeliveredError as e:
            check('INFO never queues a new panel turn behind a busy sender', 'sender is busy' in str(e))
    finally:
        bridge.panel_state = original


def test_delivery_report_rereads_the_peer_transcript() -> None:
    """The follow-up read koppa asked for: a recovered fragment, or a notice that the peer may
    still be working, and a way to look again once it has finished."""
    original_dir = outbox.config.DELIVERY_DIR
    original_progress = bridge.discovery.peer_progress
    with tempfile.TemporaryDirectory(prefix='cross-agent-deliveries-') as store:
        outbox.config.DELIVERY_DIR = store + '/'
        try:
            box = outbox.Outbox()
            box.deliver = lambda job: (_ for _ in ()).throw(RuntimeError('turn still running'))
            box.recover = lambda job: None
            job = _job(box, 'peer-sid', wants_reply=True)
            delivery_id = box.submit(job)
            _drain(box)
            outbox._write_record(box.find(delivery_id).describe())

            asked = {}

            def progress(agent, session_id, after=None, token=None):
                asked.update(agent=agent, session_id=session_id, after=after, token=token)
                return {'answer': '늦게 완성된 최종 보고', 'answered_at': 1.0, 'is_working': False,
                        'last_turn_finished_at': 1.0, 'transcript_mtime': 1.0}

            bridge.discovery.peer_progress = progress
            report = bridge.delivery_report(delivery_id)
            check('a known delivery is reported', report.get('ok') is True, str(report)[:200])
            check('with a fresh read of the peer transcript',
                  report.get('peer_transcript', {}).get('answer') == '늦게 완성된 최종 보고')
            check('filtered by the request time and matched by its id',
                  asked.get('after') == job.started_at and asked.get('token') == delivery_id,
                  str(asked))
            check('an unknown delivery says so',
                  bridge.delivery_report('req_0_000000').get('ok') is False)
        finally:
            outbox.config.DELIVERY_DIR = original_dir
            bridge.discovery.peer_progress = original_progress


# ------------------------------------- the koppa report: four defects seen from the other side

def test_a_finished_turn_that_echoes_the_request_ends_the_wait() -> None:
    """Defect 1: the shim said "still running" for an hour while the answer - request id and
    all - sat finished in the transcript, and five messages queued up behind the lock."""
    original = (bridge.uihook.send, bridge.uihook.await_turn, bridge.discovery.peer_progress)
    awaits = []
    asked = []
    bridge.uihook.send = lambda *a, **kw: {
        'ok': False, 'pending': True, 'accepted': True, 'injectionId': 'inj-1',
        'sessionId': 'peer-sid'}

    def never_ends(shim, injection_id, timeout):
        awaits.append(timeout)
        time.sleep(0.01)
        return {'ok': False, 'pending': True, 'accepted': True, 'injectionId': injection_id,
                'sessionId': 'peer-sid'}

    def progress(agent, session_id, after=None, token=None):
        asked.append((agent, session_id, token))
        return {'answer': f'{token} 등록 완료' if token else '등록 완료',
                'answered_at': (after or 0) + 1, 'is_working': False}

    bridge.uihook.await_turn = never_ends
    bridge.discovery.peer_progress = progress
    try:
        result = bridge._call_via_panel('do it', 'peer-sid', {'socket': '/s'}, 600, '/w',
                                        wants_result=True, patience=5, target_agent='codex',
                                        request_token='req_1_abcdef')
        check('a finished turn that echoes the request id is the answer',
              result['reply'] == 'req_1_abcdef 등록 완료'
              and result['is_reply_confirmed_by_transcript'] is True, str(result)[:200])
        check('found without waiting for the shim to say so', not awaits, str(awaits))
        check('and looked up by the request id',
              asked and asked[0] == ('codex', 'peer-sid', 'req_1_abcdef'), str(asked))

        # A pending response can omit acceptance/session metadata already acknowledged.
        awaits.clear()

        def omitted_metadata(shim, injection_id, timeout):
            awaits.append(timeout)
            return {'ok': False, 'pending': True, 'injectionId': injection_id}

        bridge.uihook.await_turn = omitted_metadata
        bridge.discovery.peer_progress = lambda *a, **kw: {
            'answer': 'req_1_abcdef final from transcript' if awaits else None,
            'is_working': not bool(awaits)}
        result = bridge._call_via_panel('do it', 'peer-sid', {'socket': '/s'}, 600, '/w',
                                        patience=0.05, target_agent='codex',
                                        request_token='req_1_abcdef')
        check('accepted metadata remains valid when later pending responses omit it',
              result['reply'] == 'req_1_abcdef final from transcript'
              and result['session_id'] == 'peer-sid'
              and result['is_reply_confirmed_by_transcript'] is True and len(awaits) == 1)

        # a finished turn that does not echo the request is somebody else's turn
        bridge.discovery.peer_progress = lambda agent, session_id, after=None, token=None: {
            'answer': '다른 턴의 답', 'answered_at': 1.0, 'is_working': False}
        def ends_after_wait(shim, injection_id, timeout):
            awaits.append(timeout)
            return {'ok': True, 'sessionId': 'peer-sid', 'reply': 'the shim final answer'}

        bridge.uihook.await_turn = ends_after_wait
        result = bridge._call_via_panel('do it', 'peer-sid', {'socket': '/s'}, 600, '/w',
                                        wants_result=True, patience=0.05, target_agent='codex',
                                        request_token='req_1_abcdef')
        check('a finished turn without the echo does not end the wait',
              result['reply'] == 'the shim final answer' and awaits
              and not result['is_reply_confirmed_by_transcript'])

        # with no request id there is nothing to match, so the transcript is not consulted
        asked.clear()
        bridge.discovery.peer_progress = lambda *a, **kw: asked.append(kw) or {'answer': 'x'}
        bridge._call_via_panel('do it', 'peer-sid', {'socket': '/s'}, 600, '/w',
                               wants_result=True, patience=0.05, target_agent='codex',
                               request_token=None)
        check('without a request id the transcript is not consulted', not asked, str(asked))
        check('and a shim that lost the turn is asked again within half a minute',
              bridge.PANEL_AWAIT_CHUNK_SECONDS <= 30, str(bridge.PANEL_AWAIT_CHUNK_SECONDS))
    finally:
        bridge.uihook.send, bridge.uihook.await_turn, bridge.discovery.peer_progress = original


def test_the_caller_named_by_its_metadata_is_the_return_address() -> None:
    """Defect 2: four replies went to the busiest thread of the window instead of the thread
    that asked. Codex names its thread on every tool call; that name outranks the guess."""
    from cross_agent_mcp import server
    check('codex names its thread on every tool call',
          server.caller_session_from_meta(
              {'x-codex-turn-metadata': {'thread_id': 'thr-9', 'turn_id': 't-1'}}) == 'thr-9')
    check('claude attaches nothing of the kind, and that is fine',
          server.caller_session_from_meta({'progressToken': 3}) is None
          and server.caller_session_from_meta(None) is None)

    captured = []
    originals = (bridge.caller.detect_caller, bridge._own_session_id, bridge._resolve_target,
                 outbox.OUTBOX.submit, outbox.OUTBOX.await_outcome, bridge.registry.touch_pin)
    bridge.caller.detect_caller = lambda: {'agent': config.AGENT_CODEX, 'chain': []}
    bridge._own_session_id = lambda agent: 'busiest-thread'
    bridge._resolve_target = lambda *a, **kw: {
        'agent': config.AGENT_CLAUDE, 'session_id': 'peer-sid', 'cwd': None,
        'source': 'ide-panel', 'ui_shim': {'socket': '/s', 'pid': 1}}
    outbox.OUTBOX.submit = lambda job: captured.append(job) or job.delivery_id
    outbox.OUTBOX.await_outcome = lambda job: None
    bridge.registry.touch_pin = lambda agent, cwd: None
    try:
        bridge.send_message(config.AGENT_CLAUDE, 'question', caller_session_id='thr-9')
        check('the thread that called is the return address',
              captured[-1].sender_session_id == 'thr-9', str(captured[-1].sender_session_id))
        check('and is what the envelope tells the peer to answer',
              'thr-9' in captured[-1].payload and 'busiest-thread' not in captured[-1].payload)

        bridge.send_message(config.AGENT_CLAUDE, 'question')
        check('a caller that does not name itself is placed by the process tree, as before',
              captured[-1].sender_session_id == 'busiest-thread',
              str(captured[-1].sender_session_id))
    finally:
        (bridge.caller.detect_caller, bridge._own_session_id, bridge._resolve_target,
         outbox.OUTBOX.submit, outbox.OUTBOX.await_outcome, bridge.registry.touch_pin) = originals


def test_the_receipt_says_up_front_when_no_answer_will_arrive_here() -> None:
    """The other half of the rule: a sender that will never be written to has to be told now.

    Being quietly given no answer is the failure this replaces, not an improvement on it. The
    sender is told at send time, in the receipt it already reads, rather than finding out by
    waiting - or by never finding out.
    """
    originals = (bridge.caller.detect_caller, bridge._own_session_id, bridge._resolve_target,
                 bridge._panel_session, outbox.OUTBOX.submit, outbox.OUTBOX.await_outcome,
                 bridge.registry.touch_pin)
    bridge.caller.detect_caller = lambda: {'agent': config.AGENT_CODEX, 'chain': []}
    bridge._own_session_id = lambda agent: 'sender-sid'
    bridge._resolve_target = lambda *a, **kw: {
        'agent': config.AGENT_CLAUDE, 'session_id': 'peer-sid', 'cwd': None,
        'source': 'ide-panel', 'ui_shim': {'socket': '/s', 'pid': 1}}
    outbox.OUTBOX.submit = lambda job: job.delivery_id
    outbox.OUTBOX.await_outcome = lambda job: None
    bridge.registry.touch_pin = lambda agent, cwd: None
    try:
        bridge._panel_session = lambda agent, wanted, exclude: None
        receipt = bridge.send_message(config.AGENT_CLAUDE, 'question')
        check('a sender with no panel is told there is none to answer into',
              receipt.get('return_panel_available_now') is False,
              str(receipt.get('return_panel_available_now')))
        check('and the warning says where to read the answer instead',
              'bridge_status' in (receipt.get('warning') or ''), str(receipt.get('warning')))
        check('and says why, so it does not read as a fault to work around',
              'second agent' in (receipt.get('warning') or ''), str(receipt.get('warning')))
        check('while claiming only what a probe can prove - no panel now, not no answer ever',
              'Unless one is open when the peer answers' in (receipt.get('warning') or ''),
              str(receipt.get('warning')))
        check('and the note is conditional in the same way',
              'most likely no answer will arrive' in receipt.get('note', ''),
              receipt.get('note', '')[:180])

        # The inverse: the same send from a session that does have a panel.
        bridge._panel_session = _fake_panel('sender-sid')
        receipt = bridge.send_message(config.AGENT_CLAUDE, 'question')
        check('a sender with a panel is told there is one',
              receipt.get('return_panel_available_now') is True,
              str(receipt.get('return_panel_available_now')))
        check('with no warning about it',
              'bridge_status(delivery_id=' not in (receipt.get('warning') or ''),
              str(receipt.get('warning')))
        check('and the note that has always said so',
              'arrives later as a separate message in this session' in receipt.get('note', ''),
              receipt.get('note', '')[:160])
    finally:
        (bridge.caller.detect_caller, bridge._own_session_id, bridge._resolve_target,
         bridge._panel_session, outbox.OUTBOX.submit, outbox.OUTBOX.await_outcome,
         bridge.registry.touch_pin) = originals


def test_the_route_back_is_resolved_when_the_answer_exists_not_when_it_was_asked_for() -> None:
    """The receipt reports a probe, and a probe is a moment, not a promise.

    Minutes pass between a send and its answer. A panel that was closed at send time can be
    open by then, and one that was open can be gone. So the receipt says what is true now and
    the route is resolved again when there is something to deliver - these are the two
    transitions that would make a receipt read as a guarantee into a lie.
    """
    originals = (discovery.find_session, bridge._panel_session)
    discovery.find_session = lambda agent, session_id: None
    try:
        # absent at send time, present when the answer comes: the answer is delivered
        bridge._panel_session = lambda agent, wanted, exclude: None
        opened = _request_job('conv_opened')
        bridge._panel_session = _fake_panel('sender-sid')
        reply = bridge._build_reply_job(opened, 'the answer')
        check('a panel opened during the turn is used, whatever the receipt said',
              reply is not None and (reply.ui_shim or {}).get('pid') == 4242,
              str(reply and reply.ui_shim))
        check('and nothing is marked status-only, because the answer did go back',
              opened.is_return_status_only is False)

        # present at send time, gone when the answer comes: nothing is resumed
        bridge._panel_session = _fake_panel('sender-sid')
        closed = _request_job('conv_closed')
        closed.reply = 'the answer'
        closed.reply_length = len(closed.reply)
        bridge._panel_session = lambda agent, wanted, exclude: None
        check('a panel closed during the turn is not replaced by a resume',
              bridge._build_reply_job(closed, closed.reply) is None)
        check('and the request says the answer never went back',
              closed.is_return_status_only is True)
    finally:
        (discovery.find_session, bridge._panel_session) = originals


def test_a_request_records_where_its_answer_went() -> None:
    """A request is finalised before its answer is delivered, so it cannot report the outcome.

    It can report *where the outcome is*. Without the link a reader holding the request id has
    no way to reach the delivery that carries the answer, and the request on its own looks
    like an exchange that completed - which is exactly the case where the answer was built,
    queued, and then failed because the panel closed.
    """
    box = outbox.Outbox()
    submitted = []
    box.submit = lambda job: submitted.append(job) or job.delivery_id

    request = _request_job('conv_linked')
    request.reply = 'the answer'
    answer = outbox.Job(
        target_agent=config.AGENT_CLAUDE, target_session_id='sender-sid', payload='answer',
        run_cwd='/w', pin_cwd='/w', env={}, timeout=5, ui_shim={'pid': 4242}, title=None,
        conversation_id='conv_linked', hop=1, sender_agent=config.AGENT_CODEX,
        sender_session_id='peer-sid', wants_reply=False, summary='answer',
        kind=outbox.KIND_REPLY)
    box.build_reply = lambda job, reply: answer
    box._send_reply(request, 'the answer')

    check('the request names the delivery carrying its answer',
          request.return_delivery_id == answer.delivery_id, str(request.return_delivery_id))
    check('and the answer names the request it belongs to',
          answer.parent_delivery_id == request.delivery_id, str(answer.parent_delivery_id))
    check('both ends are on the records bridge_status reads',
          request.describe().get('return_delivery_id') == answer.delivery_id
          and answer.describe().get('parent_delivery_id') == request.delivery_id)
    check('and the link is set before the delivery is queued, since the record closes after',
          submitted == [answer]
          and submitted[0].parent_delivery_id == request.delivery_id, str(submitted))

    # a notice travels the same road and is linked the same way
    failed = _request_job('conv_linked_notice')
    failed.error = 'BridgeError: no answer'
    notice = outbox.Job(
        target_agent=config.AGENT_CLAUDE, target_session_id='sender-sid', payload='notice',
        run_cwd='/w', pin_cwd='/w', env={}, timeout=5, ui_shim={'pid': 4242}, title=None,
        conversation_id='conv_linked_notice', hop=1, sender_agent=config.AGENT_CODEX,
        sender_session_id='peer-sid', wants_reply=False, summary='notice',
        kind=outbox.KIND_NOTICE)
    box.build_notice = lambda job: notice
    box._send_notice(failed)
    check('a failure notice is linked to its request in the same way',
          failed.return_delivery_id == notice.delivery_id
          and notice.parent_delivery_id == failed.delivery_id,
          f'{failed.return_delivery_id} / {notice.parent_delivery_id}')


def test_a_request_report_carries_the_fate_of_its_answer() -> None:
    """The reader holds one id - the request's - and that record cannot answer the question.

    It is written final before the answer is delivered, so a request whose answer was built,
    queued, and then failed because the panel closed still reads as an exchange that finished.
    `bridge_status` on the request follows the link and reports what actually became of it.
    """
    request = _request_job('conv_report')
    request.reply = 'the answer'
    request.reply_length = len(request.reply)
    request.state = outbox.STATE_DELIVERED
    request.started_at = time.time() - 5
    request.finished_at = time.time()

    answer = outbox.Job(
        target_agent=config.AGENT_CLAUDE, target_session_id='sender-sid', payload='answer',
        run_cwd='/w', pin_cwd='/w', env={}, timeout=5, ui_shim=None, title=None,
        conversation_id='conv_report', hop=1, sender_agent=config.AGENT_CODEX,
        sender_session_id='peer-sid', wants_reply=False, summary='answer',
        kind=outbox.KIND_REPLY)
    answer.parent_delivery_id = request.delivery_id
    answer.state = outbox.STATE_FAILED
    answer.is_undelivered = True
    answer.error = 'NotDeliveredError: no live panel to deliver into'
    answer.started_at = time.time() - 2
    answer.finished_at = time.time()
    request.return_delivery_id = answer.delivery_id

    outbox.persist(answer)
    outbox.persist(request)

    report = bridge.delivery_report(request.delivery_id)
    check('the request is reported as before',
          report.get('ok') and report['delivery']['delivery_id'] == request.delivery_id,
          str(report)[:200])
    returned = report.get('return_delivery') or {}
    check('and the delivery carrying its answer is reported with it',
          returned.get('delivery_id') == answer.delivery_id, str(returned)[:200])
    check('so a reader holding only the request id learns the answer never landed',
          returned.get('state') == outbox.STATE_FAILED
          and returned.get('is_undelivered') is True, str(returned)[:200])

    # and when no answer was ever sent back, the report says that instead of staying silent
    quiet = _request_job('conv_report_none')
    quiet.reply = 'the answer'
    quiet.reply_length = len(quiet.reply)
    quiet.is_return_status_only = True
    quiet.state = outbox.STATE_DELIVERED
    quiet.started_at = time.time() - 5
    quiet.finished_at = time.time()
    outbox.persist(quiet)

    report = bridge.delivery_report(quiet.delivery_id)
    note = (report.get('return_delivery') or {}).get('note', '')
    check('a request whose answer was never sent back says so in the same place',
          'The answer was not sent back' in note, str(report.get('return_delivery'))[:200])
    check('and points at the preview and the transcript rather than claiming to hold it all',
          'reply_preview' in note and 'peer_transcript' in note, note[:200])

    # `is_return_status_only` also covers a request that produced NO answer, where the notice
    # was the thing not sent. There is no preview to point at, so pointing at one would be
    # pointing at nothing.
    silent = _request_job('conv_report_notice')
    silent.is_return_status_only = True
    silent.state = outbox.STATE_FAILED
    silent.error = 'BridgeError: the peer never answered'
    silent.started_at = time.time() - 5
    silent.finished_at = time.time()
    outbox.persist(silent)

    note = (bridge.delivery_report(silent.delivery_id).get('return_delivery') or {}).get('note', '')
    check('a request that produced no answer says the notice was not sent, not the answer',
          'No notice was sent back' in note, note[:200])
    check('and sends the reader to the error rather than to a preview that does not exist',
          'delivery.error' in note and 'reply_preview' not in note, note[:200])


def test_a_recovered_reply_says_why_the_transport_failed() -> None:
    """Defect 3: "RECOVERED, NOT RECEIVED" with no reason left the reader unable to tell a panel
    that refused the message from a socket that ran out of patience."""
    reason = 'IDE panel relay failed: the peer turn is still running after 3600s'
    told = bridge._build_reply_envelope('codex', 'claude', 'conv_x', 1, 3, '답', 'sid',
                                        is_recovered=True, failure_reason=reason)
    check('a recovered reply names the transport failure in its header',
          f'transport failure: {reason}' in told, told)
    check('and again in the note', f'Why the transport failed: {reason}' in told)

    untold = bridge._build_reply_envelope('codex', 'claude', 'conv_x', 1, 3, '답', 'sid',
                                          is_recovered=True)
    check('a reason that was not recorded says so rather than nothing',
          'Why the transport failed: not recorded' in untold)
    plain = bridge._build_reply_envelope('codex', 'claude', 'conv_x', 1, 3, '답', 'sid')
    check('a reply that arrived normally carries no failure talk',
          'transport failure' not in plain and 'Why the transport failed' not in plain)

    originals = (discovery.find_session, bridge._panel_session)
    discovery.find_session = lambda agent, session_id: None
    bridge._panel_session = _fake_panel('sender-sid')
    try:
        request = outbox.Job(
            target_agent=config.AGENT_CODEX, target_session_id='peer-sid', payload='x',
            run_cwd='/w', pin_cwd='/w', env={}, timeout=5, ui_shim=None, title=None,
            conversation_id='conv_r', hop=1, sender_agent=config.AGENT_CLAUDE,
            sender_session_id='sender-sid', wants_reply=True, summary='req')
        request.is_reply_recovered = True
        request.error = 'BridgeError: ' + reason
        reply = bridge._build_reply_job(request, '확인 중입니다')
        check('the job\'s recorded error is the reason the reader gets',
              reply is not None and f'Why the transport failed: BridgeError: {reason}' in reply.payload,
              str(reply and reply.payload)[:300])
    finally:
        (discovery.find_session, bridge._panel_session) = originals


def test_the_claude_shim_sees_a_turn_waiting_on_a_human() -> None:
    """Defect 4: a turn paused on a permission prompt writes nothing, so from the transcript
    it looks exactly like a turn that is working. The shim sees the prompt go by."""
    shim = _claude_shim()
    shim._observe_from_client({'type': 'user', 'message': {'role': 'user', 'content': 'go'}})
    shim._observe_from_agent({'type': 'control_request', 'request_id': 'r1',
                              'request': {'subtype': 'can_use_tool', 'tool_name': 'Bash'}})
    session = shim.status()['sessions'][0]
    check('a permission prompt marks the session as waiting on a human',
          (session.get('awaiting_approval') or {}).get('kind') == 'can_use_tool'
          and session['awaiting_approval'].get('tool') == 'Bash'
          and session.get('is_turn_active') is True, str(session)[:200])
    check('and says how long it has waited',
          'waiting_seconds' in (session.get('awaiting_approval') or {}), str(session)[:200])

    shim._observe_from_client({'type': 'control_response',
                               'response': {'request_id': 'r1', 'subtype': 'success'}})
    check('the human answering clears it',
          shim.status()['sessions'][0].get('awaiting_approval') is None)

    shim._observe_from_agent({'type': 'control_request', 'request_id': 'r2',
                              'request': {'subtype': 'request_user_dialog'}})
    check('a dialog counts too',
          (shim.status()['sessions'][0].get('awaiting_approval') or {}).get('kind')
          == 'request_user_dialog')
    shim._observe_from_agent({'type': 'result', 'session_id': 'sess-1', 'result': 'done'})
    session = shim.status()['sessions'][0]
    check('the turn ending clears it whatever happened to the prompt',
          session.get('awaiting_approval') is None and session.get('is_turn_active') is False,
          str(session)[:200])

    shim._observe_from_agent({'type': 'control_request', 'request_id': 'r3',
                              'request': {'subtype': 'initialize'}})
    check('a control request that is not a prompt is not a wait',
          shim.status()['sessions'][0].get('awaiting_approval') is None)


def test_the_codex_shim_sees_a_turn_waiting_on_a_human() -> None:
    shim = _codex_shim()
    shim._observe_from_client({'method': 'turn/start', 'params': {'threadId': 'thr-1'}})
    shim._observe_from_server({'method': 'turn/started',
                               'params': {'threadId': 'thr-1', 'turn': {'id': 'turn-1'}}})
    shim._observe_from_server({'method': 'item/started', 'params': {
        'threadId': 'thr-1', 'item': {'id': 'item-1', 'type': 'commandExecution'}}})

    is_swallowed = shim._observe_from_server({
        'id': 7, 'method': 'item/commandExecution/requestApproval',
        'params': {'itemId': 'item-1', 'threadId': 'thr-1', 'command': 'rm -rf build'}})
    check('an approval request still reaches the extension', is_swallowed is False)
    thread = shim.status()['threads'][0]
    check('and the thread is reported as waiting on a human',
          thread.get('is_turn_active') is True
          and (thread.get('awaiting_approval') or {}).get('kind')
          == 'item/commandExecution/requestApproval', str(thread)[:240])

    shim._observe_from_server({'id': 8, 'method': 'item/permissions/requestApproval',
                               'params': {'itemId': 'item-1'}})
    check('a request naming only the item is tied to its thread through the item',
          shim.approvals[8]['thread_id'] == 'thr-1', str(shim.approvals.get(8)))

    shim._observe_from_client({'id': 7, 'result': {'decision': 'accept'}})
    check('the human answering clears that prompt and no other',
          7 not in shim.approvals and 8 in shim.approvals, str(list(shim.approvals)))

    shim._observe_from_server({'method': 'turn/completed', 'params': {
        'threadId': 'thr-1', 'turn': {'id': 'turn-1', 'status': 'completed'}}})
    thread = shim.status()['threads'][0]
    check('the turn ending clears the rest',
          thread.get('is_turn_active') is False and thread.get('awaiting_approval') is None,
          str(thread)[:240])

    is_swallowed = shim._observe_from_server({'id': 9, 'method': 'item/tool/call',
                                              'params': {'threadId': 'thr-1'}})
    check('a server request that is not a prompt is forwarded and not counted',
          is_swallowed is False and not shim.approvals)


def test_a_codex_turn_is_settled_by_its_echo_when_the_ids_never_match() -> None:
    """The mechanism behind defect 1: the app server answered `turn/start` with one id and ran
    the turn under another, so no completion event ever matched and the shim waited forever.
    The peer's own words carry the request id, and those are evidence enough."""
    shim = _codex_shim()
    sent = []

    def write(payload):
        message = json.loads(payload)
        sent.append(message)
        threading.Timer(0.01, shim._observe_from_server, args=(
            {'id': message['id'], 'result': {'turn': {'id': 'turn-A'}}},)).start()

    shim.write_to_child = write
    shim._observe_from_client({'method': 'turn/start', 'params': {'threadId': 'thr-1'}})
    receipt = shim.inject('hello req_5_abcdef', 'thr-1', timeout=5, accept_timeout=2)
    check('the message is taken under one turn id',
          receipt.get('accepted') is True and receipt.get('pending') is True
          and receipt.get('turnId') == 'turn-A', str(receipt)[:200])

    # ...and run under another; nothing the app server sends will ever say "turn-A"
    shim._observe_from_server({'method': 'turn/started',
                               'params': {'threadId': 'thr-1', 'turn': {'id': 'turn-B'}}})
    shim._observe_from_server({'method': 'turn/completed', 'params': {
        'threadId': 'thr-1', 'turn': {'id': 'turn-C', 'status': 'completed'}}})
    still = shim.await_turn(receipt['injectionId'], timeout=0.05)
    check('another turn ending on the thread does not end ours',
          still.get('pending') is True, str(still)[:200])

    shim._observe_from_server({'method': 'item/completed', 'params': {
        'threadId': 'thr-1', 'turnId': 'turn-B',
        'item': {'type': 'agentMessage', 'text': 'req_5_abcdef 처리 완료'}}})
    shim._observe_from_server({'method': 'turn/completed', 'params': {
        'threadId': 'thr-1', 'turn': {'id': 'turn-B', 'status': 'completed'}}})
    done = shim.await_turn(receipt['injectionId'], timeout=1)
    check('a turn that echoed our request id ends ours when it ends',
          done.get('ok') is True and done.get('reply') == 'req_5_abcdef 처리 완료',
          str(done)[:200])
    check('and the slot is released', not shim.injections, str(shim.injections))

    # an echo on another thread is somebody else quoting us, not our answer
    receipt = shim.inject('again req_6_abcdef', 'thr-1', timeout=5, accept_timeout=2)
    shim._observe_from_client({'method': 'turn/start', 'params': {'threadId': 'thr-2'}})
    shim._observe_from_server({'method': 'item/completed', 'params': {
        'threadId': 'thr-2', 'turnId': 'turn-Z',
        'item': {'type': 'agentMessage', 'text': 'req_6_abcdef 를 봤다'}}})
    shim._observe_from_server({'method': 'turn/completed', 'params': {
        'threadId': 'thr-2', 'turn': {'id': 'turn-Z', 'status': 'completed'}}})
    still = shim.await_turn(receipt['injectionId'], timeout=0.05)
    check('an echo on another thread does not count', still.get('pending') is True,
          str(still)[:200])

    # on our own thread, a message that names our request in passing and closes with another
    # sender's id answers that sender, not us
    shim._observe_from_server({'method': 'item/completed', 'params': {
        'threadId': 'thr-1', 'turnId': 'turn-Y',
        'item': {'type': 'agentMessage', 'text': 'req_6_abcdef 건은 따로 보고합니다.\n\nreq_7_abcdef'}}})
    shim._observe_from_server({'method': 'turn/completed', 'params': {
        'threadId': 'thr-1', 'turn': {'id': 'turn-Y', 'status': 'completed'}}})
    still = shim.await_turn(receipt['injectionId'], timeout=0.05)
    check('a message that only mentions our id does not end ours', still.get('pending') is True,
          str(still)[:200])


# --------------- a delivery is on disk from the moment it is queued (koppa, 2026-09-14)

# A bridge server that carries requests and is then killed with them still in flight.
_ORIGIN_SERVER = r'''
import sys, threading
sys.path.insert(0, sys.argv[1])
from cross_agent_mcp import outbox

mode = sys.argv[2]
box = outbox.Outbox()


def deliver(job):
    if mode == 'accepted':
        job.mark_accepted(job.target_session_id)
    threading.Event().wait()  # the peer's turn outlives this server


box.deliver = deliver


def request(summary):
    return outbox.Job(
        target_agent='codex', target_session_id='peer-sid', payload='SECRET-PAYLOAD',
        run_cwd='/w', pin_cwd='/w', env={'SECRET_ENV': 'SECRET-VALUE'}, timeout=600,
        ui_shim={'socket': '/nowhere'}, title=None, conversation_id='conv_orphan', hop=1,
        sender_agent='claude', sender_session_id='sender-sid', wants_reply=True, summary=summary)


ids = [box.submit(request('first'))]
if mode == 'queued':
    ids.append(box.submit(request('second')))
print(' '.join(ids), flush=True)
threading.Event().wait()
'''

# A bridge server that carries a burst of requests to the end and exits.
_BUSY_SERVER = r'''
import os, sys, time
sys.path.insert(0, sys.argv[1])
from cross_agent_mcp import outbox

box = outbox.Outbox()
box.deliver = lambda job: {'session_id': job.target_session_id, 'reply': 'ok',
                           'is_new_session': False}
for index in range(int(sys.argv[2])):
    box.submit(outbox.Job(
        target_agent='codex', target_session_id=f'peer-{os.getpid()}-{index % 3}', payload='x',
        run_cwd='/w', pin_cwd='/w', env={}, timeout=5, ui_shim=None, title=None,
        conversation_id='conv_race', hop=1, sender_agent='claude', sender_session_id=None,
        wants_reply=True, summary=str(index)))
deadline = time.time() + 30
while box._pending and time.time() < deadline:
    time.sleep(0.01)
print('done' if not box._pending else 'stuck', flush=True)
'''


def _spawn_server(script: str, home: str, *args: str):
    import subprocess
    src_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__))) + '/src'
    return subprocess.Popen([sys.executable, '-c', script, src_dir, *args],
                            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True,
                            env={**os.environ, 'CROSS_AGENT_HOME': home})


def _kill(process) -> None:
    with contextlib_suppress():
        process.kill()
    with contextlib_suppress():
        process.wait(timeout=5)


def _await_record(delivery_id: str, state: str, deadline_seconds: float = 5.0):
    deadline = time.time() + deadline_seconds
    record = None
    while time.time() < deadline:
        record = outbox.read_record(delivery_id)
        if record and record.get('state') == state:
            return record
        time.sleep(0.02)
    return record


def _collapse(states: list) -> list:
    return [s for index, s in enumerate(states) if index == 0 or states[index - 1] != s]


def test_a_delivery_is_on_disk_from_the_moment_it_is_queued() -> None:
    """koppa, 2026-09-14: Studio started a bridge server, sent a request and quit before the
    peer's turn ended. The server went with it, and every later bridge_status answered "no
    delivery is known" for a request the peer did carry out - three times that day. A record
    written only at the end cannot outlive the server it lives in; this one is written as the
    delivery is queued, and again at every change of state."""
    original_write = outbox._write_record
    writes = []

    def spy(record, is_finished=True):
        writes.append((record['delivery_id'], record['state'], is_finished))
        original_write(record, is_finished)

    outbox._write_record = spy
    try:
        box = outbox.Outbox()
        entered, go_accept, accepted, go_finish = (threading.Event() for _ in range(4))

        def deliver(job):
            if job.summary == 'first':
                entered.set()
                go_accept.wait(5)
                job.mark_accepted(job.target_session_id)
                accepted.set()
                go_finish.wait(5)
            return {'session_id': job.target_session_id, 'reply': '', 'is_new_session': False}

        box.deliver = deliver
        first = box.submit(_job(box, 'sid-record', summary='first'))
        entered.wait(5)
        second = box.submit(_job(box, 'sid-record', summary='second'))

        queued = outbox.read_record(second) or {}
        check('a delivery is on disk as soon as submit returns',
              queued.get('state') == outbox.STATE_QUEUED, str(queued)[:200])
        check('apart from finished records, where an older server would prune it',
              not os.path.exists(outbox.config.DELIVERY_DIR + f'{second}.json')
              and os.path.exists(outbox._in_flight_dir() + f'{second}.json'))
        check('with no finish time, and an expiry to be judged by',
              'finished_at' in queued and queued['finished_at'] is None
              and (queued.get('expires_at') or 0) > time.time(), str(queued)[:200])

        delivering = outbox.read_record(first) or {}
        check('a started delivery is recorded as delivering',
              delivering.get('state') == outbox.STATE_DELIVERING
              and delivering.get('started_at') is not None, str(delivering)[:200])
        check('expiring after the longest it may legitimately take',
              abs((delivering.get('expires_at') or 0) - (delivering.get('started_at') or 0)
                  - box._longest_run(box.find(first))) < 1, str(delivering)[:200])
        check('while the one queued behind it allows for it too',
              (queued.get('expires_at') or 0) > (delivering.get('expires_at') or 0))

        go_accept.set()
        accepted.wait(5)
        awaiting = outbox.read_record(first) or {}
        check('the hand-over is recorded the moment the peer takes the message',
              awaiting.get('state') == outbox.STATE_AWAITING
              and awaiting.get('accepted_at') is not None, str(awaiting)[:200])

        go_finish.set()
        _drain(box)
        done = outbox.read_record(first) or {}
        check('the end is recorded where finished records have always been',
              done.get('state') == outbox.STATE_DELIVERED and done.get('finished_at')
              and done.get('expires_at') is None
              and os.path.exists(outbox.config.DELIVERY_DIR + f'{first}.json'), str(done)[:200])
        check('and the in-flight record is gone',
              not os.path.exists(outbox._in_flight_dir() + f'{first}.json'))

        states = _collapse([state for delivery_id, state, _ in writes if delivery_id == first])
        check('every change of state was written, in order',
              states[-3:] == [outbox.STATE_DELIVERING, outbox.STATE_AWAITING,
                              outbox.STATE_DELIVERED]
              and states[0] in (outbox.STATE_QUEUED, outbox.STATE_DELIVERING), str(states))
        check('only the last write is the finished one',
              [f for delivery_id, _, f in writes if delivery_id == first][-1] is True
              and not any([f for delivery_id, _, f in writes if delivery_id == first][:-1]))

        outbox.persist(box.find(first))
        check('a finished record is never reopened as in flight',
              not os.path.exists(outbox._in_flight_dir() + f'{first}.json'))
    finally:
        outbox._write_record = original_write


def test_a_watched_transport_failure_is_recorded_as_awaiting_the_peer() -> None:
    original = (outbox.RECOVERY_POLL_SECONDS, outbox.RECOVERY_WINDOW_SECONDS,
                outbox._write_record)
    seen = []

    def spy(record, is_finished=True):
        seen.append(dict(record, is_finished_write=is_finished))
        original[2](record, is_finished)

    outbox.RECOVERY_POLL_SECONDS, outbox.RECOVERY_WINDOW_SECONDS = 0.02, 2
    outbox._write_record = spy
    try:
        box = outbox.Outbox()

        def deliver(job):
            job.mark_accepted(job.target_session_id)
            raise RuntimeError('IDE panel relay failed: the peer turn is still running after 3600s')

        box.deliver = deliver
        looks = {'count': 0}
        box.recover = lambda job: (looks.update(count=looks['count'] + 1)
                                   or ('늦게 도착한 답' if looks['count'] >= 3 else None))
        job = _job(box, 'sid-watch', wants_reply=True)
        job.ui_shim = {'socket': '/panel'}
        delivery_id = box.submit(job)
        _drain(box)

        mine = [r for r in seen if r['delivery_id'] == delivery_id]
        watching = [r for r in mine if r['state'] == outbox.STATE_AWAITING and r.get('error')]
        check('while the transcript is watched the record says awaiting-peer, with the failure',
              bool(watching) and watching[0]['is_finished_write'] is False,
              str([(r['state'], r.get('error')) for r in mine])[:300])
        check('and it closes as failed with the recovered answer',
              bool(mine) and mine[-1]['state'] == outbox.STATE_FAILED
              and mine[-1]['is_finished_write'] is True
              and mine[-1].get('is_reply_recovered') is True, str(mine[-1:])[:300])
    finally:
        outbox.RECOVERY_POLL_SECONDS, outbox.RECOVERY_WINDOW_SECONDS, outbox._write_record = original


def test_a_delivery_record_is_replaced_whole_or_not_at_all() -> None:
    box = outbox.Outbox()
    job = _job(box, 'sid-atomic', summary='atomic')
    job.expires_at = time.time() + 60
    outbox.persist(job)
    path = outbox._in_flight_dir() + f'{job.delivery_id}.json'
    temporaries = lambda: [n for n in os.listdir(outbox._in_flight_dir())
                           if n.startswith(job.delivery_id) and n.endswith('.tmp')]

    original_replace = outbox.os.replace
    original_error = outbox.logger.error
    logged = []
    outbox.logger.error = lambda message: logged.append(message)

    def failing_replace(source, destination):
        raise OSError('the disk went away mid-write')

    outbox.os.replace = failing_replace
    try:
        job.state = outbox.STATE_DELIVERING
        outbox.persist(job)
    finally:
        outbox.os.replace = original_replace
    kept = json.load(open(path, encoding='utf-8'))
    check('a write that fails leaves the previous record whole',
          kept.get('state') == outbox.STATE_QUEUED, str(kept)[:200])
    check('and no temporary behind', not temporaries(), str(temporaries()))

    logged.clear()
    errors = []
    stop = threading.Event()

    def writer() -> None:
        for attempt in range(150):
            job.attempts = attempt
            outbox.persist(job)

    def reader() -> None:
        while not stop.is_set():
            try:
                with open(path, encoding='utf-8') as f:
                    json.load(f)
            except Exception as e:
                errors.append(repr(e))

    try:
        watcher = threading.Thread(target=reader, daemon=True)
        watcher.start()
        writers = [threading.Thread(target=writer) for _ in range(6)]
        for thread in writers:
            thread.start()
        for thread in writers:
            thread.join(30)
        stop.set()
        watcher.join(5)
    finally:
        outbox.logger.error = original_error
    check('a reader never sees a torn or missing record while writers replace it',
          not errors, str(errors[:3]))
    check('writers never trip over each other\'s temporary', not logged, str(logged[:3]))
    check('and leave none behind', not temporaries(), str(temporaries()))


def test_an_orphaned_delivery_is_reported_by_another_server() -> None:
    """The koppa case end to end: the server carrying a request is killed mid-turn, and a
    server that never saw the request answers for it - still carried while that server runs,
    orphaned once it is gone, with the answer read from the peer transcript. Nothing is resent."""
    original_dir = outbox.config.DELIVERY_DIR
    originals = (bridge.discovery.peer_progress, bridge.panel_state, outbox.OUTBOX.submit,
                 bridge.uihook.send)
    original_callers = dict(bridge.CALLERS)
    resent = []
    asked = []
    with tempfile.TemporaryDirectory(prefix='orphan-home-') as home:
        outbox.config.DELIVERY_DIR = home + '/deliveries/'
        bridge.panel_state = lambda agent, session_id: {'is_open_in_a_panel': False}
        outbox.OUTBOX.submit = lambda job: resent.append(('submit', job.delivery_id))
        bridge.uihook.send = lambda *a, **kw: resent.append(('send', a[:1]))
        for name in list(bridge.CALLERS):
            bridge.CALLERS[name] = lambda *a, **kw: resent.append(('call', a[:1]))
        server = _spawn_server(_ORIGIN_SERVER, home, 'accepted')
        try:
            ids = server.stdout.readline().split()
            check('the carrying server queued a request', len(ids) == 1, str(ids))
            delivery_id = ids[0] if ids else 'req_0_000000'
            carried = _await_record(delivery_id, outbox.STATE_AWAITING)
            raw = (open(outbox._in_flight_dir() + f'{delivery_id}.json', encoding='utf-8').read()
                   if carried else '')
            check('its in-flight record is on disk, without the payload or the environment',
                  bool(raw) and 'SECRET-PAYLOAD' not in raw and 'SECRET' not in raw, raw[:200])

            def working(agent, session_id, after=None, token=None):
                asked.append((agent, session_id, after, token))
                return {'answer': None, 'answered_at': None, 'is_working': True,
                        'last_turn_finished_at': None, 'transcript_mtime': 1.0}

            bridge.discovery.peer_progress = working
            live = bridge.delivery_report(delivery_id)
            record = live.get('delivery') or {}
            check('another server reports a delivery it never carried',
                  live.get('ok') is True and record.get('state') == outbox.STATE_AWAITING,
                  str(live)[:300])
            check('as still carried while its server runs',
                  record.get('is_origin_alive') is True and record.get('is_orphaned') is False
                  and record.get('origin_pid') == server.pid and 'note' not in live,
                  str(record)[:300])

            _kill(server)
            orphaned = bridge.delivery_report(delivery_id)
            record = orphaned.get('delivery') or {}
            note = str(orphaned.get('note') or '')
            check('once its server is gone it is reported as orphaned, not unknown',
                  orphaned.get('ok') is True and record.get('is_orphaned') is True
                  and record.get('is_origin_alive') is False, str(orphaned)[:300])
            check('in the state its server last recorded',
                  record.get('state') == outbox.STATE_AWAITING, str(record.get('state')))
            check('saying so, and that it is not resent',
                  note.startswith('ORPHANED') and 'not resent' in note, note)
            check('with the peer read as still working',
                  (orphaned.get('peer_transcript') or {}).get('is_working') is True)
            check('read as for a live delivery: from the request time, matched by its id',
                  bool(asked) and asked[-1] == ('codex', 'peer-sid', record.get('started_at'),
                                                delivery_id), str(asked[-1:]))

            answer = f'이미지 11장 등록 완료\n{delivery_id}'
            bridge.discovery.peer_progress = lambda agent, session_id, after=None, token=None: {
                'answer': answer, 'answered_at': time.time(), 'is_working': False,
                'last_turn_finished_at': time.time(), 'transcript_mtime': 1.0}
            answered = bridge.delivery_report(delivery_id)
            check('once the peer finishes, its answer comes back through the orphaned record',
                  (answered.get('peer_transcript') or {}).get('answer') == answer,
                  str(answered)[:300])
            check('and nothing was resent at any point', not resent, str(resent))

            listing = outbox.Outbox().snapshot()
            listed = next((r for r in listing['in_flight_elsewhere']
                           if r.get('delivery_id') == delivery_id), None)
            check('the overall status lists it among other servers\' in-flight deliveries',
                  listed is not None and listed.get('is_orphaned') is True,
                  str(listing['in_flight_elsewhere'])[:300])
            check('and not among finished ones',
                  all(r.get('delivery_id') != delivery_id for r in listing['earlier']))
        finally:
            _kill(server)
            outbox.config.DELIVERY_DIR = original_dir
            (bridge.discovery.peer_progress, bridge.panel_state, outbox.OUTBOX.submit,
             bridge.uihook.send) = originals
            bridge.CALLERS.update(original_callers)


def test_a_delivery_orphaned_in_the_queue_is_known_never_to_have_landed() -> None:
    original_dir = outbox.config.DELIVERY_DIR
    originals = (bridge.discovery.peer_progress, bridge.panel_state)
    asked = []
    with tempfile.TemporaryDirectory(prefix='orphan-queue-') as home:
        outbox.config.DELIVERY_DIR = home + '/deliveries/'
        bridge.panel_state = lambda agent, session_id: {'is_open_in_a_panel': False}
        # a peer whose last word is about something else entirely
        bridge.discovery.peer_progress = lambda agent, session_id, after=None, token=None: (
            asked.append(token) or {'answer': '다른 요청에 대한 답', 'answered_at': 1.0,
                                    'is_working': False})
        server = _spawn_server(_ORIGIN_SERVER, home, 'queued')
        try:
            ids = server.stdout.readline().split()
            check('the carrying server has one delivery started and one queued behind it',
                  len(ids) == 2, str(ids))
            first, second = (ids + ['req_0_000000', 'req_0_000001'])[:2]
            _await_record(first, outbox.STATE_DELIVERING)
            _await_record(second, outbox.STATE_QUEUED)
            _kill(server)

            report = bridge.delivery_report(second)
            record = report.get('delivery') or {}
            check('a delivery orphaned in the queue is reported as queued and orphaned',
                  report.get('ok') is True and record.get('state') == outbox.STATE_QUEUED
                  and record.get('is_orphaned') is True, str(report)[:300])
            check('its peer transcript is not searched for an answer it cannot have',
                  (report.get('peer_transcript') or {}).get('answer') is None
                  and second not in asked, str(report.get('peer_transcript')))
            check('and the note says the peer never received it',
                  'never received' in str(report.get('note')), str(report.get('note')))

            started = bridge.delivery_report(first)
            check('one orphaned mid-hand-over says it may or may not have landed',
                  (started.get('delivery') or {}).get('is_orphaned') is True
                  and 'never acknowledged' in str(started.get('note')), str(started)[:300])
        finally:
            _kill(server)
            outbox.config.DELIVERY_DIR = original_dir
            bridge.discovery.peer_progress, bridge.panel_state = originals


def test_in_flight_records_expire_and_are_pruned() -> None:
    original = (outbox.config.DELIVERY_DIR, outbox.config.DELIVERY_TTL_SECONDS)
    with tempfile.TemporaryDirectory(prefix='delivery-ttl-') as store:
        outbox.config.DELIVERY_DIR = store + '/'
        outbox.config.DELIVERY_TTL_SECONDS = 100
        try:
            in_flight_dir = outbox._in_flight_dir()
            os.makedirs(in_flight_dir, exist_ok=True)
            now = time.time()
            alive_pid = os.getppid()

            def put(directory, delivery_id, **fields):
                with open(directory + f'{delivery_id}.json', 'w', encoding='utf-8') as f:
                    json.dump({'delivery_id': delivery_id, 'state': outbox.STATE_AWAITING,
                               'target_agent': 'codex', 'target_session_id': 'peer-sid',
                               **fields}, f)

            put(in_flight_dir, 'req_1_aaaaaa', finished_at=None, origin_pid=alive_pid,
                updated_at=now, expires_at=now + 50, created_at=now - 40, started_at=now - 30,
                queued_seconds=0.0, elapsed_seconds=0.0)
            put(in_flight_dir, 'req_2_aaaaaa', finished_at=None, origin_pid=alive_pid,
                updated_at=now - 60, expires_at=now - 50)
            put(in_flight_dir, 'req_3_aaaaaa', finished_at=None, origin_pid=alive_pid,
                updated_at=now - 300, expires_at=now - 200)
            put(in_flight_dir, 'req_4_aaaaaa', finished_at=None, origin_pid=os.getpid(),
                updated_at=now, expires_at=now + 50)
            put(in_flight_dir, 'req_5_aaaaaa', finished_at=None, updated_at=now - 200)
            put(store + '/', 'req_6_aaaaaa', state=outbox.STATE_DELIVERED, finished_at=now - 50)
            put(store + '/', 'req_7_aaaaaa', state=outbox.STATE_DELIVERED, finished_at=now - 200)
            with open(in_flight_dir + 'req_8_aaaaaa.json', 'w', encoding='utf-8') as f:
                f.write('{"delivery_id": "req_8_')
            stale_temp = in_flight_dir + 'req_9_aaaaaa.json.1.deadbeef.tmp'
            fresh_temp = in_flight_dir + 'req_10_aaaaaa.json.2.deadbeef.tmp'
            for path in (stale_temp, fresh_temp):
                with open(path, 'w', encoding='utf-8') as f:
                    f.write('{')
            os.utime(stale_temp, (now - outbox.STALE_TEMP_SECONDS - 10,) * 2)

            def origin(delivery_id):
                record = outbox.read_record(delivery_id)
                return outbox.describe_origin(record) if record else None

            fresh = origin('req_1_aaaaaa') or {}
            check('an in-flight record whose server runs, before its expiry, is carried',
                  fresh.get('is_origin_alive') is True and fresh.get('is_orphaned') is False,
                  str(fresh))
            check('its durations are as of now, not as of the write that froze them',
                  fresh.get('queued_seconds') == 10.0
                  and 29 <= (fresh.get('elapsed_seconds') or 0) <= 35, str(fresh))
            reused = origin('req_2_aaaaaa') or {}
            check('past its expiry it is orphaned even if the pid runs - pids are reused',
                  reused.get('is_origin_alive') is True and reused.get('is_orphaned') is True,
                  str(reused))
            mine = origin('req_4_aaaaaa') or {}
            check('a record naming our own pid that we do not carry was a previous process\'s',
                  mine.get('is_origin_alive') is False and mine.get('is_orphaned') is True,
                  str(mine))

            gone = bridge.delivery_report('req_3_aaaaaa')
            check('an in-flight record a TTL past its expiry is pruned, and is unknown again',
                  gone == {'ok': False, 'error': 'no delivery req_3_aaaaaa is known to this '
                                                 'server or kept on disk'}
                  and not os.path.exists(in_flight_dir + 'req_3_aaaaaa.json'), str(gone))
            check('one that never recorded an expiry ages out from its last update',
                  outbox.read_record('req_5_aaaaaa') is None
                  and not os.path.exists(in_flight_dir + 'req_5_aaaaaa.json'))
            check('finished records keep their TTL from when they finished',
                  outbox.read_record('req_6_aaaaaa') is not None
                  and outbox.read_record('req_7_aaaaaa') is None)
            check('a torn record is removed',
                  outbox.read_record('req_8_aaaaaa') is None
                  and not os.path.exists(in_flight_dir + 'req_8_aaaaaa.json'))

            outbox.read_records()
            check('a temporary no write can still own is removed, a fresh one is left alone',
                  not os.path.exists(stale_temp) and os.path.exists(fresh_temp))

            escape = bridge.delivery_report('../req_6_aaaaaa')
            check('a delivery id is never joined to a path',
                  outbox.read_record('../req_6_aaaaaa') is None and escape.get('error')
                  == 'no delivery ../req_6_aaaaaa is known to this server or kept on disk',
                  str(escape))
        finally:
            outbox.config.DELIVERY_DIR, outbox.config.DELIVERY_TTL_SECONDS = original


def test_servers_sharing_the_delivery_directory_do_not_trip_over_each_other() -> None:
    """Every bridge server of every editor window writes and prunes the same directory."""
    original_dir = outbox.config.DELIVERY_DIR
    with tempfile.TemporaryDirectory(prefix='delivery-race-') as home:
        outbox.config.DELIVERY_DIR = home + '/deliveries/'
        servers = []
        try:
            servers = [_spawn_server(_BUSY_SERVER, home, '40') for _ in range(4)]
            failures = []
            stop = threading.Event()

            def reader() -> None:
                # reads and prunes both directories, as every bridge_status does
                while not stop.is_set():
                    try:
                        outbox.Outbox().snapshot()
                    except Exception as e:
                        failures.append(repr(e))

            watcher = threading.Thread(target=reader, daemon=True)
            watcher.start()
            outputs = [server.communicate(timeout=60)[0].strip() for server in servers]
            stop.set()
            watcher.join(10)

            names = [n for n in os.listdir(outbox.config.DELIVERY_DIR) if n.endswith('.json')]
            records = [json.load(open(outbox.config.DELIVERY_DIR + n, encoding='utf-8'))
                       for n in names]
            left = os.listdir(outbox._in_flight_dir()) if os.path.isdir(outbox._in_flight_dir()) else []
            check('four servers finished their deliveries side by side',
                  outputs == ['done'] * 4, str(outputs))
            check('every delivery of every server has its finished record - none lost to a '
                  'reader pruning at the same moment', len(records) == 160, str(len(records)))
            check('all readable, all delivered',
                  all(r.get('state') == outbox.STATE_DELIVERED for r in records))
            check('from four distinct servers',
                  len({r.get('origin_pid') for r in records}) == 4)
            check('no in-flight record or temporary left behind', not left, str(left[:5]))
            check('the reader never tripped', not failures, str(failures[:3]))
        finally:
            for server in servers:
                _kill(server)
            outbox.config.DELIVERY_DIR = original_dir


def _legacy_write_record(record) -> None:
    """`outbox._write_record` as of 9327e26, verbatim: how a server from before in-flight
    records writes a finished record."""
    try:
        config.ensure_dirs()
        path = config.DELIVERY_DIR + f"{record['delivery_id']}.json"
        tmp = path + '.tmp'
        with open(tmp, 'w', encoding='utf-8') as f:
            json.dump({**record, 'finished_at': time.time()}, f, ensure_ascii=False, indent=2)
        os.replace(tmp, path)
    except Exception:
        pass


def _legacy_read_records(limit: int = 20) -> list:
    """`outbox.read_records` as of 9327e26, verbatim: what such a server runs over the shared
    delivery directory on every bridge_status, deleting whatever it judges aged out."""
    records = []
    try:
        config.ensure_dirs()
        names = os.listdir(config.DELIVERY_DIR)
    except OSError:
        return records

    now = time.time()
    for name in names:
        if not name.endswith('.json'):
            continue
        path = config.DELIVERY_DIR + name
        try:
            with open(path, 'r', encoding='utf-8') as f:
                record = json.load(f)
        except Exception:
            with contextlib_suppress():
                os.remove(path)
            continue

        if now - float(record.get('finished_at') or 0) > config.DELIVERY_TTL_SECONDS:
            with contextlib_suppress():
                os.remove(path)
            continue
        records.append(record)

    records.sort(key=lambda r: float(r.get('finished_at') or 0), reverse=True)
    return records[:limit]


def test_servers_from_before_in_flight_records_share_the_directory_safely() -> None:
    """koppa, 2026-09-14: until every running server has been restarted, old and new code write
    and prune one directory. The old pruning deletes every `*.json` there without a recent
    finished_at - which is exactly what an in-flight record would be, kept beside finished ones."""
    original_dir = outbox.config.DELIVERY_DIR
    originals = (bridge.discovery.peer_progress, bridge.panel_state)
    with tempfile.TemporaryDirectory(prefix='delivery-mixed-') as store:
        outbox.config.DELIVERY_DIR = store + '/'
        bridge.discovery.peer_progress = lambda agent, session_id, after=None, token=None: {
            'answer': None, 'answered_at': None, 'is_working': True}
        bridge.panel_state = lambda agent, session_id: {'is_open_in_a_panel': False}
        try:
            box = outbox.Outbox()
            in_flight = _job(box, 'sid-mixed', wants_reply=True, summary='in flight')
            in_flight.expires_at = time.time() + 600
            outbox.persist(in_flight)

            finished_new = _job(box, 'sid-mixed', summary='finished by a new server')
            finished_new.state, finished_new.finished_at = outbox.STATE_DELIVERED, time.time()
            outbox.persist(finished_new)

            finished_old = _job(box, 'sid-mixed', summary='finished by an old server')
            finished_old.state, finished_old.finished_at = outbox.STATE_DELIVERED, time.time()
            _legacy_write_record({k: v for k, v in finished_old.describe().items()
                                  if k not in ('created_at', 'expires_at', 'origin_pid')})

            seen_by_old = {r['delivery_id'] for r in _legacy_read_records(limit=1000)}
            in_flight_path = outbox._in_flight_dir() + f'{in_flight.delivery_id}.json'
            check('an old server leaves a record still in flight alone',
                  os.path.exists(in_flight_path))
            check('and does not mistake it for a finished delivery',
                  in_flight.delivery_id not in seen_by_old, str(seen_by_old))
            check('it reads a new server\'s finished record as it always read finished records',
                  {finished_new.delivery_id, finished_old.delivery_id} <= seen_by_old,
                  str(seen_by_old))

            carried = outbox.read_record(in_flight.delivery_id) or {}
            check('the in-flight record is whole after the old server has been through',
                  carried.get('state') == outbox.STATE_QUEUED and carried.get('finished_at') is None,
                  str(carried)[:200])

            report = bridge.delivery_report(finished_old.delivery_id)
            record = report.get('delivery') or {}
            check('a new server reports a record an old server wrote',
                  report.get('ok') is True and record.get('state') == outbox.STATE_DELIVERED
                  and record.get('is_orphaned') is False and 'note' not in report, str(report)[:300])

            # an old server's write in progress uses one fixed temporary name
            legacy_temporary = store + f'/{finished_old.delivery_id}.json.tmp'
            with open(legacy_temporary, 'w', encoding='utf-8') as f:
                f.write('{')
            outbox.read_records()
            check('a new server leaves an old server\'s fresh temporary alone',
                  os.path.exists(legacy_temporary))
        finally:
            outbox.config.DELIVERY_DIR = original_dir
            bridge.discovery.peer_progress, bridge.panel_state = originals


def contextlib_suppress():
    import contextlib
    return contextlib.suppress(Exception)


def uuid_hex() -> str:
    import uuid
    return uuid.uuid4().hex[:8]


def test_the_busy_lock_survives_a_sustained_race() -> None:
    """Eight threads reach for one session at once, and exactly one may hold it.

    Every racer is held at a rendezvous until all of them have tried, so the winner still owns
    the claim when the last one arrives. Holding it for a fixed time instead made the verdict a
    property of the machine rather than of the lock: a racer scheduled after the winner had
    already released acquired it legitimately, and was counted as a second winner. Sweeping
    that hold shows it plainly - 157 bad rounds in 240 with no hold at all, 54 at 2ms, none at
    the 10ms this used to use - which is why the rounds here are few and decisive instead of
    many and probabilistic.

    A rendezvous that times out, or a worker that fails some other way, is recorded apart from
    the outcomes: it says the round never became a test of exclusivity, which is not the same
    as the lock letting two claimers through.
    """
    rounds, racers = 12, 8
    bad_rounds = []

    for round_number in range(rounds):
        session_id = f'unit-race-{round_number}-' + os.urandom(3).hex()
        outcomes = []
        mishaps = []
        guard = threading.Lock()
        ready = threading.Barrier(racers)
        attempted = threading.Barrier(racers)

        def rendezvous() -> None:
            try:
                attempted.wait(timeout=30)
            except threading.BrokenBarrierError:
                with guard:
                    mishaps.append('rendezvous never completed')

        def worker() -> None:
            try:
                ready.wait(timeout=30)
                try:
                    with registry.busy_lock(config.AGENT_CODEX, session_id, 'conv_race'):
                        with guard:
                            outcomes.append('won')
                        rendezvous()
                except registry.SessionBusyError:
                    with guard:
                        outcomes.append('refused')
                    rendezvous()
            except Exception as e:
                with guard:
                    mishaps.append(f'{type(e).__name__}: {e}')

        threads = [threading.Thread(target=worker) for _ in range(racers)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)

        still_running = [t for t in threads if t.is_alive()]
        if still_running:
            bad_rounds.append((round_number, f'{len(still_running)} worker(s) never finished'))
        if mishaps:
            bad_rounds.append((round_number, f'round did not test exclusivity: {mishaps[:2]}'))
        elif outcomes.count('won') != 1 or len(outcomes) != racers:
            bad_rounds.append((round_number, list(outcomes)))
        if registry.read_busy_lock(config.AGENT_CODEX, session_id) is not None:
            bad_rounds.append((round_number, 'lock left behind'))

    check(f'exactly one of {racers} claimers wins, in every one of {rounds} rounds',
          not bad_rounds, str(bad_rounds[:3]))


def test_a_lock_being_written_is_never_mistaken_for_debris() -> None:
    """The mechanism of the race: the loser read a file the winner had not finished writing."""
    session_id = 'unit-halfwritten-' + os.urandom(4).hex()
    path = registry._lock_path(config.AGENT_CODEX, session_id)
    config.ensure_dirs()

    # exactly what the old claim left on disk between its create and its write
    with open(path, 'w', encoding='utf-8') as f:
        f.write('')
    try:
        check('an unreadable lock that has just appeared is left alone',
              registry.read_busy_lock(config.AGENT_CODEX, session_id) is None
              and os.path.exists(path))

        os.utime(path, (time.time() - registry.UNREADABLE_LOCK_GRACE_SECONDS - 5,) * 2)
        check('while one old enough to be real debris is cleared',
              registry.read_busy_lock(config.AGENT_CODEX, session_id) is None
              and not os.path.exists(path))
    finally:
        with contextlib.suppress(OSError):
            os.remove(path)


def test_a_claimed_lock_is_readable_the_instant_it_exists() -> None:
    """Whatever a concurrent claimer sees, it sees a whole record."""
    session_id = 'unit-whole-' + os.urandom(4).hex()
    path = registry._lock_path(config.AGENT_CODEX, session_id)
    seen = []
    stop = threading.Event()

    def reader() -> None:
        while not stop.is_set():
            try:
                with open(path, 'r', encoding='utf-8') as f:
                    seen.append(json.load(f).get('conversation_id'))
            except FileNotFoundError:
                pass
            except Exception as e:
                seen.append(f'torn: {type(e).__name__}')

    watcher = threading.Thread(target=reader, daemon=True)
    watcher.start()
    try:
        for _ in range(200):
            with registry.busy_lock(config.AGENT_CODEX, session_id, 'conv_whole'):
                pass
    finally:
        stop.set()
        watcher.join(timeout=5)

    torn = [s for s in seen if s != 'conv_whole']
    check('a reader racing 200 claims never sees a partial lock file', not torn,
          str(torn[:3]) + f' of {len(seen)} reads')
    check('and it did actually observe the lock', len(seen) > 0, str(len(seen)))


def test_a_claim_is_linked_into_place_already_complete() -> None:
    """The claim reaches `os.link`, and what it links is already the whole record.

    The racing-reader test above can only catch a torn read if the reader thread happens to be
    scheduled inside the window between the create and the write. That is a property of the
    machine, not of the code: reverting the atomic claim fails it on one host and passes ten
    runs on another. This observes the claim directly instead, so it fails on any host.
    """
    session_id = 'unit-link-' + os.urandom(4).hex()
    path = registry._lock_path(config.AGENT_CODEX, session_id)
    config.ensure_dirs()

    observed = []
    real_link = os.link

    def watched_link(src, dst, *args, **kwargs):
        with open(src, 'r', encoding='utf-8') as f:
            payload = f.read()
        observed.append({'payload': payload, 'target_existed': os.path.exists(dst)})
        return real_link(src, dst, *args, **kwargs)

    os.link = watched_link
    try:
        with registry.busy_lock(config.AGENT_CODEX, session_id, 'conv_link'):
            pass
    finally:
        os.link = real_link

    check('the claim goes through os.link at all', len(observed) == 1, str(len(observed)))
    if observed:
        try:
            record = json.loads(observed[0]['payload'])
        except ValueError as e:
            record = None
            check('what is linked parses as JSON', False, f'{type(e).__name__}: {e}')
        check('the record is already whole when it is linked',
              bool(record) and record.get('conversation_id') == 'conv_link',
              str(observed[0]['payload'])[:120])
        check('and the lock name is still free at that instant',
              observed[0]['target_existed'] is False, str(observed[0]['target_existed']))

    check('no temporary is left behind',
          not [n for n in os.listdir(config.LOCK_DIR) if n.endswith('.tmp')],
          str([n for n in os.listdir(config.LOCK_DIR) if n.endswith('.tmp')]))
    with contextlib.suppress(OSError):
        os.remove(path)


def test_a_stale_clear_cannot_delete_the_lock_that_replaced_it() -> None:
    """The second race, in the other direction: a reader decides a lock is abandoned, somebody
    else clears and reclaims it first, and the reader's unlink then deletes their good lock."""
    session_id = 'unit-replace-' + os.urandom(4).hex()
    path = registry._lock_path(config.AGENT_CODEX, session_id)
    config.ensure_dirs()
    dead_pid = 2 ** 22 - 1

    # a lock whose holder is long gone: the reader will decide to clear it
    with open(path, 'w', encoding='utf-8') as f:
        json.dump({'pid': dead_pid, 'token': 'ghost', 'agent': config.AGENT_CODEX,
                   'session_id': session_id, 'conversation_id': 'conv_ghost',
                   'started_at': time.time(), 'ttl_seconds': 1}, f)

    reader_is_inside = threading.Event()
    let_reader_finish = threading.Event()
    claimed = threading.Event()
    may_release = threading.Event()
    held = {}

    original_is_alive = registry._is_pid_alive
    pause_once = threading.Lock()
    has_paused = []

    def pausing_is_alive(pid: int) -> bool:
        # Pause the FIRST reader mid-decision and nobody else. Pausing every caller would stop
        # the claimer inside this patch rather than on the guard, and the test would then pass
        # with no guard at all - which is what it did before this line existed.
        if pid == dead_pid:
            with pause_once:
                is_first = not has_paused
                has_paused.append(pid)
            if is_first:
                reader_is_inside.set()
                let_reader_finish.wait(timeout=10)
            return False
        return original_is_alive(pid)

    def reader() -> None:
        registry.read_busy_lock(config.AGENT_CODEX, session_id)

    def claimer() -> None:
        try:
            with registry.busy_lock(config.AGENT_CODEX, session_id, 'conv_real'):
                with open(path, 'r', encoding='utf-8') as f:
                    held['token'] = json.load(f).get('token')
                claimed.set()
                # keep holding it until the assertions below have looked
                may_release.wait(timeout=10)
        except Exception as e:
            held['error'] = f'{type(e).__name__}: {e}'
            claimed.set()

    registry._is_pid_alive = pausing_is_alive
    reading = threading.Thread(target=reader)
    claiming = threading.Thread(target=claimer)
    try:
        reading.start()
        check('the reader reached its decision about the stale lock',
              reader_is_inside.wait(timeout=10))

        claiming.start()
        # the reader is holding the transition, so the claimer cannot act on the same lock yet
        check('a claimer cannot slip in while a stale clear is half-done',
              not claimed.wait(timeout=1.0), str(held))

        let_reader_finish.set()
        reading.join(timeout=10)
        check('and once the clear is finished the claim goes through',
              claimed.wait(timeout=10) and 'error' not in held, str(held))

        # read while the claimer is still inside its `with`, and after the reader has done
        # whatever unlinking it was going to do
        survivor = None
        if os.path.exists(path):
            with open(path, 'r', encoding='utf-8') as f:
                survivor = json.load(f).get('token')
        check("the new holder's lock is still on disk, not deleted by the older reader",
              survivor is not None and survivor == held.get('token'),
              f'on_disk={survivor} held={held.get("token")}')
    finally:
        may_release.set()
        let_reader_finish.set()
        claiming.join(timeout=10)
        reading.join(timeout=10)
        registry._is_pid_alive = original_is_alive
        with contextlib.suppress(OSError):
            os.remove(path)


def test_the_no_hard_link_fallback_is_still_exclusive_under_contention() -> None:
    """A filesystem without hard links takes the older claim; the guard has to carry it."""
    original_link = os.link

    def no_links(src, dst):
        raise OSError(errno.EPERM, 'hard links not supported here')

    rounds, racers = 12, 6
    bad_rounds = []
    os.link = no_links
    try:
        for round_number in range(rounds):
            session_id = f'unit-nolink-{round_number}-' + os.urandom(3).hex()
            outcomes = []
            guard = threading.Lock()
            barrier = threading.Barrier(racers)

            def worker() -> None:
                barrier.wait()
                try:
                    with registry.busy_lock(config.AGENT_CODEX, session_id, 'conv_nolink'):
                        with guard:
                            outcomes.append('won')
                        time.sleep(0.01)
                except registry.SessionBusyError:
                    with guard:
                        outcomes.append('refused')

            threads = [threading.Thread(target=worker) for _ in range(racers)]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=30)
            if outcomes.count('won') != 1 or len(outcomes) != racers:
                bad_rounds.append((round_number, list(outcomes)))
    finally:
        os.link = original_link

    check('the fallback claim admits exactly one winner too', not bad_rounds,
          str(bad_rounds[:3]))
    check('and hard links are back for everything else', os.link is original_link)


def test_the_transition_guard_cannot_be_held_hostage_by_another_account() -> None:
    """flock is granted on any open descriptor, whatever its access mode. A world-readable
    guard is one any account on the machine can hold exclusively and never release, which
    stops every delivery without touching anything else."""
    import stat as stat_module
    previous_umask = os.umask(0o022)
    try:
        config.ensure_dirs()
        guard = registry._guard_path()
        with contextlib.suppress(OSError):
            os.remove(guard)

        with registry.busy_lock(config.AGENT_CODEX, 'unit-guardmode-' + os.urandom(3).hex(),
                                'conv_guard'):
            pass

        mode = stat_module.S_IMODE(os.lstat(guard).st_mode)
        check('the guard is created owner-only under a permissive umask', mode == 0o600,
              oct(mode))

        # a guard left behind by a build that created it with the umask
        os.chmod(guard, 0o644)
        with registry.busy_lock(config.AGENT_CODEX, 'unit-guardrepair-' + os.urandom(3).hex(),
                                'conv_guard'):
            pass
        mode = stat_module.S_IMODE(os.lstat(guard).st_mode)
        check('and one left open by an earlier build is repaired on the next use',
              mode == 0o600, oct(mode))

        # a filesystem that will not tighten it must stop the bridge, not be worked around
        original_fchmod = os.fchmod

        def refuse_fchmod(fd, mode_):
            raise OSError(1, 'operation not permitted')

        os.fchmod = refuse_fchmod
        try:
            with registry.busy_lock(config.AGENT_CODEX, 'unit-guardfail-' + os.urandom(3).hex(),
                                    'conv_guard'):
                pass
            check('a guard that cannot be made owner-only refuses to be used', False,
                  'the lock was taken anyway')
        except OSError as e:
            check('a guard that cannot be made owner-only refuses to be used',
                  'not permitted' in str(e) or 'owner-only' in str(e), str(e))
        finally:
            os.fchmod = original_fchmod

        # and one that silently ignores the chmod is caught by reading the mode back
        def lying_fchmod(fd, mode_):
            return None

        os.chmod(guard, 0o644)
        os.fchmod = lying_fchmod
        try:
            with registry.busy_lock(config.AGENT_CODEX, 'unit-guardlie-' + os.urandom(3).hex(),
                                    'conv_guard'):
                pass
            check('a filesystem that ignores the chmod is caught by reading it back', False,
                  'the lock was taken anyway')
        except OSError as e:
            check('a filesystem that ignores the chmod is caught by reading it back',
                  'after being set to 0600' in str(e), str(e))
        finally:
            os.fchmod = original_fchmod
            with contextlib.suppress(OSError):
                os.chmod(guard, 0o600)
    finally:
        os.umask(previous_umask)
# ------------------------------------------- state on disk is readable only by its owner

STATE_PATHS = ('HOME_DIR', 'REGISTRY_PATH', 'LOCK_DIR', 'LOG_DIR', 'LOG_PATH', 'DELIVERY_DIR')


@contextlib.contextmanager
def _throwaway_state_home(umask: int = 0o022):
    """Point every state path at a temporary tree, under a deliberately permissive umask.

    0022 is the default on every distribution this runs on, so it is the umask these modes
    have to hold under: a test that inherits a strict one would pass without proving anything.
    """
    saved = {name: getattr(config, name) for name in STATE_PATHS}
    saved_repaired = config._is_repaired
    previous_umask = os.umask(umask)
    try:
        with tempfile.TemporaryDirectory(prefix='cross-agent-test-modes-') as home:
            config.HOME_DIR = home + '/'
            config.REGISTRY_PATH = config.HOME_DIR + 'registry.json'
            config.LOCK_DIR = config.HOME_DIR + 'locks/'
            config.LOG_DIR = config.HOME_DIR + 'logs/'
            config.LOG_PATH = config.LOG_DIR + 'bridge.log'
            config.DELIVERY_DIR = config.HOME_DIR + 'deliveries/'
            config._is_repaired = False
            yield config.HOME_DIR
    finally:
        os.umask(previous_umask)
        for name, value in saved.items():
            setattr(config, name, value)
        config._is_repaired = saved_repaired


def _mode(path: str) -> int:
    return stat.S_IMODE(os.lstat(path).st_mode)


def _too_open(root: str):
    """Every path under `root` that grants anything to group or other."""
    loose = []
    for current, _, files in os.walk(root):
        for path in [current] + [os.path.join(current, name) for name in files]:
            if _mode(path) & 0o077:
                loose.append(f'{path} {oct(_mode(path))}')
    return loose


def test_the_state_tree_is_owner_only() -> None:
    with _throwaway_state_home() as home:
        config.ensure_dirs()
        registry.set_pin(config.AGENT_CODEX, home, 'sid-modes', home)
        with registry.busy_lock(config.AGENT_CODEX, 'sid-modes', 'conv_modes'):
            lock_mode = _mode(registry._lock_path(config.AGENT_CODEX, 'sid-modes'))
        outbox._write_record({'delivery_id': 'req_modes_000000', 'state': 'queued'},
                             is_finished=False)
        log = panel.SecureRotatingFileHandler(config.LOG_PATH, encoding='utf-8')
        log.emit(__import__('logging').LogRecord('t', 20, __file__, 1, 'hello', None, None))
        log.close()

        check('every state directory is 0700',
              _mode(home) == 0o700 and _mode(config.LOCK_DIR) == 0o700
              and _mode(config.LOG_DIR) == 0o700 and _mode(config.DELIVERY_DIR) == 0o700,
              f'{oct(_mode(home))} {oct(_mode(config.LOCK_DIR))} '
              f'{oct(_mode(config.LOG_DIR))} {oct(_mode(config.DELIVERY_DIR))}')
        check('the registry, its lock, a delivery record and the log are 0600',
              _mode(config.REGISTRY_PATH) == 0o600 and lock_mode == 0o600
              and _mode(config.LOG_PATH) == 0o600, str(_too_open(home)))
        check('nothing under the state tree is readable by anyone else',
              not _too_open(home), str(_too_open(home)))


def test_a_panel_registration_is_owner_only() -> None:
    with _throwaway_state_home() as home:
        config.ensure_dirs()
        class RegisteringShim(panel.PanelShim):
            agent = config.AGENT_CLAUDE

        shim = RegisteringShim([], ['--resume=sid-modes'])
        shim.registry_path = home + 'panels/claude-test.json'
        shim.socket_path = home + 'panels/claude-test.sock'
        panel.REGISTRY_DIR = home + 'panels/'
        try:
            shim.register()
        finally:
            panel.REGISTRY_DIR = config.HOME_DIR + 'panels/'

        check('the panel registry directory is 0700', _mode(home + 'panels') == 0o700,
              oct(_mode(home + 'panels')))
        check('a panel registration file is 0600', _mode(shim.registry_path) == 0o600,
              oct(_mode(shim.registry_path)))


def test_a_delivery_record_is_owner_only_before_it_is_renamed_into_place() -> None:
    """The temporary must never be the world-readable copy the rename then publishes."""
    seen = {}
    original_replace = outbox.os.replace

    def watched_replace(src, dst):
        seen['mode'] = _mode(src)
        return original_replace(src, dst)

    with _throwaway_state_home():
        config.ensure_dirs()
        outbox.os.replace = watched_replace
        try:
            outbox._write_record({'delivery_id': 'req_modes_111111', 'state': 'delivered'},
                                 is_finished=True)
        finally:
            outbox.os.replace = original_replace
        final = _mode(config.DELIVERY_DIR + 'req_modes_111111.json')

    check('the temporary a delivery record is written to is already 0600',
          seen.get('mode') == 0o600, oct(seen.get('mode', 0)))
    check('and the record it is renamed into place as stays 0600', final == 0o600, oct(final))


def test_a_rotated_log_generation_is_owner_only() -> None:
    """Rotation opens the next file itself, so the mode has to survive a rollover."""
    with _throwaway_state_home():
        config.ensure_dirs()
        handler = panel.SecureRotatingFileHandler(config.LOG_PATH, maxBytes=200, backupCount=1,
                                                  encoding='utf-8')
        logging = __import__('logging')
        for index in range(20):
            handler.emit(logging.LogRecord('t', 20, __file__, index, 'x' * 60, None, None))
        handler.close()

        rotated = config.LOG_PATH + '.1'
        check('the log rotated during the test', os.path.exists(rotated))
        check('both the current and the rotated log are 0600',
              _mode(config.LOG_PATH) == 0o600 and os.path.exists(rotated)
              and _mode(rotated) == 0o600,
              f'{oct(_mode(config.LOG_PATH))} '
              f'{oct(_mode(rotated)) if os.path.exists(rotated) else "missing"}')


def test_an_installation_from_before_this_is_repaired_on_startup() -> None:
    """New files are created owner-only; an existing tree has to be tightened, not left."""
    with _throwaway_state_home() as home:
        for directory in (home, home + 'locks/', home + 'logs/', home + 'deliveries/'):
            os.makedirs(directory, exist_ok=True)
            os.chmod(directory, 0o755)
        legacy = home + 'deliveries/req_legacy_000000.json'
        with open(legacy, 'w', encoding='utf-8') as f:
            f.write('{}')
        os.chmod(legacy, 0o644)

        check('the tree starts out readable by everyone', bool(_too_open(home)))
        config.ensure_dirs()
        check('startup tightened every path that was left open', not _too_open(home),
              str(_too_open(home)))
        check('and the repaired file is still readable by its owner',
              _mode(legacy) == 0o600 and open(legacy, encoding='utf-8').read() == '{}')


def test_the_repair_never_touches_the_agents_own_transcript_stores() -> None:
    """CROSS_AGENT_HOME is user-supplied; it must not become a licence to re-mode a store."""
    with tempfile.TemporaryDirectory(prefix='cross-agent-test-protected-') as store:
        victim = store + '/notes.txt'
        with open(victim, 'w', encoding='utf-8') as f:
            f.write('mine')
        os.chmod(victim, 0o644)

        saved = config._PROTECTED_TREES
        config._PROTECTED_TREES = saved | {os.path.realpath(store)}
        try:
            repaired = config.repair_state_permissions(store)
        finally:
            config._PROTECTED_TREES = saved

        check('a protected root is refused outright', repaired == 0, str(repaired))
        check('and nothing under it was re-moded', _mode(victim) == 0o644, oct(_mode(victim)))
        check('the real protected set covers home, both agent directories and both stores',
              os.path.realpath(os.path.expanduser('~')) in config._PROTECTED_EXACTLY
              and os.path.realpath(config.CLAUDE_HOME_DIR) in config._PROTECTED_TREES
              and os.path.realpath(config.CODEX_HOME_DIR) in config._PROTECTED_TREES
              and os.path.realpath(config.CLAUDE_PROJECTS_DIR) in config._PROTECTED_TREES
              and os.path.realpath(config.CODEX_SESSIONS_DIR) in config._PROTECTED_TREES)
        check('so a path inside an agent directory is refused even where no transcript lives',
              config.is_protected_path(config.CLAUDE_HOME_DIR + 'bridge')
              and config.is_protected_path(config.CODEX_HOME_DIR + 'bridge'))
        check('while the ordinary state root is not protected, or nothing would be repaired',
              not config.is_protected_path(os.path.expanduser('~/.cross-agent')))


def test_a_store_nested_under_the_state_root_is_walked_past_not_into() -> None:
    """Refusing only at the starting point is not enough: CLAUDE_CONFIG_DIR set inside
    CROSS_AGENT_HOME is all it takes for the walk to march straight into a transcript store."""
    with _throwaway_state_home() as home:
        # Inside a managed subdirectory, not merely beside one: the walk only ever enters
        # MANAGED_SUBDIRS, so a store placed elsewhere under the root is never reached and
        # would be left alone whether the walk prunes or not.
        nested = home + 'deliveries/claude-store/'
        os.makedirs(nested + 'projects/-w', exist_ok=True)
        transcript = nested + 'projects/-w/session.jsonl'
        with open(transcript, 'w', encoding='utf-8') as f:
            f.write('{}')
        for path in (nested, nested + 'projects', nested + 'projects/-w'):
            os.chmod(path, 0o755)
        os.chmod(transcript, 0o644)

        ours = home + 'deliveries/req_ours_000000.json'
        with open(ours, 'w', encoding='utf-8') as f:
            f.write('{}')
        os.chmod(ours, 0o644)

        saved = config._PROTECTED_TREES
        config._PROTECTED_TREES = saved | {os.path.realpath(nested)}
        try:
            config.repair_state_permissions(home)
        finally:
            config._PROTECTED_TREES = saved

        check('a store nested under the state root keeps its own permissions',
              _mode(transcript) == 0o644 and _mode(nested + 'projects/-w') == 0o755,
              f'{oct(_mode(transcript))} {oct(_mode(nested + "projects/-w"))}')
        check('while the bridge\'s own files beside it are still repaired',
              _mode(ours) == 0o600, oct(_mode(ours)))


def test_a_state_root_that_points_into_a_store_is_refused_before_it_is_followed() -> None:
    """chmod follows symlinks, so a state root linked into a store would re-mode the store."""
    with tempfile.TemporaryDirectory(prefix='cross-agent-test-symlink-') as outer:
        real_store = outer + '/claude-store'
        os.makedirs(real_store + '/projects', exist_ok=True)
        os.chmod(real_store, 0o755)
        os.chmod(real_store + '/projects', 0o755)
        link = outer + '/state-root'
        os.symlink(real_store, link)

        saved = config._PROTECTED_TREES
        config._PROTECTED_TREES = saved | {os.path.realpath(real_store)}
        try:
            check('a symlinked state root is seen for what it resolves to',
                  config.is_protected_path(link))
            try:
                config.secure_makedirs(link + '/locks')
                check('creating state under it is refused', False, 'no error raised')
            except ValueError as e:
                check('creating state under it is refused',
                      'own directories' in str(e) or 'home directory' in str(e), str(e))
            check('and repairing through it does nothing',
                  config.repair_state_permissions(link) == 0)
        finally:
            config._PROTECTED_TREES = saved

        check('the store it pointed at is untouched',
              _mode(real_store) == 0o755 and _mode(real_store + '/projects') == 0o755,
              f'{oct(_mode(real_store))} {oct(_mode(real_store + "/projects"))}')


def test_the_repair_only_touches_what_the_bridge_owns() -> None:
    """CROSS_AGENT_HOME can be pointed at a directory that already has things in it. Tightening
    everything found there would re-mode the user's own files for being in the wrong place."""
    with _throwaway_state_home() as home:
        config.ensure_dirs()

        theirs_dir = home + 'my-important-stuff'
        os.makedirs(theirs_dir, exist_ok=True)
        theirs_file = theirs_dir + '/notes.txt'
        with open(theirs_file, 'w', encoding='utf-8') as f:
            f.write('mine')
        loose_file = home + 'README.md'
        with open(loose_file, 'w', encoding='utf-8') as f:
            f.write('mine too')
        os.chmod(theirs_dir, 0o755)
        os.chmod(theirs_file, 0o644)
        os.chmod(loose_file, 0o644)

        ours = home + 'deliveries/req_ours_000000.json'
        with open(ours, 'w', encoding='utf-8') as f:
            f.write('{}')
        os.chmod(ours, 0o644)
        os.chmod(home + 'locks', 0o755)

        config.repair_state_permissions(home)

        check('an unrelated directory in the state root keeps its permissions',
              _mode(theirs_dir) == 0o755 and _mode(theirs_file) == 0o644,
              f'{oct(_mode(theirs_dir))} {oct(_mode(theirs_file))}')
        check('and so does an unrelated file beside the registry',
              _mode(loose_file) == 0o644, oct(_mode(loose_file)))
        check('while the directories and files the bridge owns are repaired',
              _mode(ours) == 0o600 and _mode(home + 'locks') == 0o700,
              f'{oct(_mode(ours))} {oct(_mode(home + "locks"))}')


def test_a_shim_log_written_before_this_is_tightened_when_it_is_next_opened() -> None:
    """open(2)'s mode applies only when it creates the file, so an existing log kept whatever
    it had while being appended to through a handler that looks secure."""
    with _throwaway_state_home():
        config.ensure_dirs()
        path = config.LOG_DIR + 'shim-claude.log'
        with open(path, 'w', encoding='utf-8') as f:
            f.write('written by an older build\n')
        os.chmod(path, 0o644)
        check('the log starts out readable by everyone', _mode(path) == 0o644)

        handler = panel.SecureRotatingFileHandler(path, encoding='utf-8')
        logging = __import__('logging')
        handler.emit(logging.LogRecord('t', 20, __file__, 1, 'new line', None, None))
        handler.close()

        check('opening it through the handler tightens it', _mode(path) == 0o600,
              oct(_mode(path)))
        with open(path, encoding='utf-8') as f:
            kept = f.read()
        check('and nothing that was already in it is lost',
              'written by an older build' in kept and 'new line' in kept, kept[:80])


def test_state_that_cannot_be_made_private_is_refused_rather_than_used() -> None:
    """Carrying on would mean writing sessions and messages into a directory the bridge has
    just failed to make private, while everything else assumes it succeeded."""
    with _throwaway_state_home() as home:
        target = home + 'unchmodable'
        original_chmod = os.chmod

        def refuse_chmod(path, mode, *args, **kwargs):
            if os.path.realpath(str(path)) == os.path.realpath(target):
                raise OSError(errno.EPERM, 'operation not permitted')
            return original_chmod(path, mode, *args, **kwargs)

        os.chmod = refuse_chmod
        try:
            config.secure_makedirs(target)
            check('a directory that cannot be made owner-only is refused', False,
                  'no error raised')
        except OSError as e:
            check('a directory that cannot be made owner-only is refused',
                  'owner-only' in str(e), str(e))
            check('and the error says what to do about it',
                  'CROSS_AGENT_HOME' in str(e), str(e))
        finally:
            os.chmod = original_chmod

        check('while the migration walk stays best-effort and never raises',
              config.repair_state_permissions(home) >= 0)
# --------------------------------- a spawned agent inherits a baseline, not our environment

SENTINEL = 'FAKE_VENDOR_API_TOKEN'
SENTINEL_VALUE = 'sk-live-this-must-not-reach-the-peer'


@contextlib.contextmanager
def _parent_environment(**variables):
    saved = {name: os.environ.get(name) for name in variables}
    try:
        for name, value in variables.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value
        yield
    finally:
        for name, value in saved.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value


def test_a_secret_in_this_process_does_not_reach_the_peer() -> None:
    """The whole point: an editor hands its MCP servers everything the desktop session has."""
    with _parent_environment(**{SENTINEL: SENTINEL_VALUE, 'AWS_SECRET_ACCESS_KEY': 'wCe/xyz',
                                'GITHUB_TOKEN': 'ghp_xyz'}):
        env = bridge._child_env('conv_env', 1, 'claude', [])

        leaked = [name for name in (SENTINEL, 'AWS_SECRET_ACCESS_KEY', 'GITHUB_TOKEN')
                  if name in env]
        check('no unnamed variable of this process reaches the child', not leaked, str(leaked))
        check('and its value appears nowhere in the child environment',
              SENTINEL_VALUE not in ' '.join(env.values()))
        named = (set(config.CHILD_ENV_BASELINE) | set(config.CHILD_ENV_BRIDGE)
                 | {config.ENV_CONVERSATION_ID, config.ENV_HOP, config.ENV_SENDER,
                    config.ENV_BUSY})
        check('every variable the child has was named somewhere, not swept up',
              set(env) <= named, str(sorted(set(env) - named)))


def test_the_baseline_a_cli_needs_is_still_passed() -> None:
    with _parent_environment(PATH='/usr/bin:/bin', HOME='/home/someone', LANG='en_GB.UTF-8',
                             TERM='xterm-256color', HTTPS_PROXY='http://proxy:3128',
                             NODE_EXTRA_CA_CERTS='/etc/ssl/corp.pem',
                             CLAUDE_CONFIG_DIR='/home/someone/.claude',
                             CODEX_HOME='/home/someone/.codex'):
        env = bridge._child_env('conv_env', 1, 'claude', [])
        wanted = {'PATH': '/usr/bin:/bin', 'HOME': '/home/someone', 'LANG': 'en_GB.UTF-8',
                  'TERM': 'xterm-256color', 'HTTPS_PROXY': 'http://proxy:3128',
                  'NODE_EXTRA_CA_CERTS': '/etc/ssl/corp.pem',
                  'CLAUDE_CONFIG_DIR': '/home/someone/.claude',
                  'CODEX_HOME': '/home/someone/.codex'}
        missing = {k: v for k, v in wanted.items() if env.get(k) != v}
        check('the CLI still gets its path, home, locale, terminal, proxy and CA bundle',
              not missing, str(missing))
        check('and the session stores the bridge itself resolves against',
              env.get('CLAUDE_CONFIG_DIR') and env.get('CODEX_HOME'))


def test_the_bridges_own_settings_are_passed_on_whole() -> None:
    """A child of this bridge runs a bridge configured like it - same state, same budgets."""
    with _parent_environment(CROSS_AGENT_HOME='/tmp/state', CROSS_AGENT_MAX_HOPS='9'):
        env = bridge._child_env('conv_env', 3, 'codex', ['claude:sid-a'])
        check('the bridge settings it names are inherited',
              env.get('CROSS_AGENT_HOME') == '/tmp/state'
              and env.get('CROSS_AGENT_MAX_HOPS') == '9', str(env.get('CROSS_AGENT_HOME')))
        check('and the chain state is set on top',
              env[config.ENV_CONVERSATION_ID] == 'conv_env' and env[config.ENV_HOP] == '3'
              and env[config.ENV_SENDER] == 'codex'
              and json.loads(env[config.ENV_BUSY]) == ['claude:sid-a'])


def test_an_extra_variable_can_be_opted_into_by_name() -> None:
    with _parent_environment(**{SENTINEL: SENTINEL_VALUE,
                                config.ENV_CHILD_PASSTHROUGH: f' {SENTINEL} , '}):
        env = bridge._child_env('conv_env', 1, 'claude', [])
        check('a variable named in the opt-in is passed through',
              env.get(SENTINEL) == SENTINEL_VALUE, str(env.get(SENTINEL)))
        check('and a blank entry in the list is ignored', '' not in env)

    with _parent_environment(**{SENTINEL: SENTINEL_VALUE,
                                config.ENV_CHILD_PASSTHROUGH: 'SOMETHING_ELSE'}):
        check('opting one variable in does not let another through',
              SENTINEL not in bridge._child_env('conv_env', 1, 'claude', []))

    with _parent_environment(**{'CROSS_AGENT_NOT_A_SETTING': 'x'}):
        check('and the bridge namespace is not a way in either',
              'CROSS_AGENT_NOT_A_SETTING' not in bridge._child_env('conv_env', 1, 'claude', []))


def test_a_cli_that_cannot_authenticate_is_told_where_the_opt_in_is() -> None:
    """A silently unauthenticated peer would look like a broken bridge."""
    with _parent_environment(ANTHROPIC_API_KEY='sk-ant-xyz'):
        hint = bridge._auth_hint(bridge._child_env('conv_env', 1, 'claude', []))
        check('the failure names the variable that was withheld',
              'ANTHROPIC_API_KEY' in hint, hint)
        check('and how to pass it', config.ENV_CHILD_PASSTHROUGH in hint, hint)
    with _parent_environment(ANTHROPIC_API_KEY=None, OPENAI_API_KEY=None,
                             ANTHROPIC_AUTH_TOKEN=None, ANTHROPIC_BASE_URL=None,
                             CLAUDE_CODE_OAUTH_TOKEN=None, OPENAI_BASE_URL=None,
                             CODEX_API_KEY=None):
        check('and nothing is said when there was nothing to withhold',
              bridge._auth_hint({}) == '')


def test_the_child_environment_is_never_written_down() -> None:
    with _parent_environment(**{SENTINEL: SENTINEL_VALUE,
                                config.ENV_CHILD_PASSTHROUGH: SENTINEL}):
        job = outbox.Job(
            target_agent='codex', target_session_id='sid-env', payload='hello',
            run_cwd='/w', pin_cwd='/w', env=bridge._child_env('conv_env', 1, 'claude', []),
            timeout=600, ui_shim=None, title=None, conversation_id='conv_env', hop=1,
            sender_agent='claude', sender_session_id='sid-me', wants_reply=True,
            summary='hello')
        check('the delivery record carries no environment at all',
              not any('env' in key for key in job.describe()), str(sorted(job.describe())))

        with tempfile.TemporaryDirectory(prefix='cross-agent-test-env-') as store:
            original = outbox.config.DELIVERY_DIR
            outbox.config.DELIVERY_DIR = store + '/'
            try:
                outbox.persist(job)
                written = ''
                for current, _, files in os.walk(store):
                    for name in files:
                        with open(os.path.join(current, name), encoding='utf-8') as f:
                            written += f.read()
            finally:
                outbox.config.DELIVERY_DIR = original
        check('and the record on disk does not contain the opted-in secret either',
              SENTINEL_VALUE not in written and SENTINEL not in written)


PROXY_WITH_CREDENTIALS = (
    'https://alice:super-secret@proxy.corp:3128',
    'http://token:abc123@proxy.corp:3128',
    'user:pass@proxy.corp:8080',                       # no scheme at all
    '//alice:secret@proxy.corp:3128',                  # scheme-relative
    'http://user%40corp:p%40ssw0rd@proxy.corp:3128',   # percent-encoded userinfo
    'HTTP://ALICE:SECRET@PROXY.CORP:3128',
    'http://token@proxy.corp:3128',                    # username, no password
    'http://proxy.corp:3128,https://bob:hunter2@other.corp:3128',
)

PROXY_WITHOUT_CREDENTIALS = (
    'http://proxy.corp:3128',
    'https://proxy.corp:3128',
    'proxy.corp:3128',
    '//proxy.corp:3128',
    'http://[::1]:3128',
    'localhost,127.0.0.1,.corp.example',
    'http://proxy.corp:3128?notify=a@b',               # an @ in the query is not userinfo
    'http://proxy.corp:3128/pac@file',                 # nor is one in the path
)


def test_a_proxy_url_carrying_a_password_is_withheld() -> None:
    """A proxy variable is on the baseline because a CLI behind one needs it - and a proxy URL
    is also a perfectly ordinary place to keep a username and password."""
    caught = [v for v in PROXY_WITH_CREDENTIALS if not config.has_embedded_credentials(v)]
    check('every shape of embedded credential is recognised', not caught, str(caught))
    missed = [v for v in PROXY_WITHOUT_CREDENTIALS if config.has_embedded_credentials(v)]
    check('and an ordinary proxy setting is not mistaken for one', not missed, str(missed))
    check('a value too malformed to parse is treated as one rather than waved through',
          config.has_embedded_credentials('http://[::1'))

    with _parent_environment(HTTPS_PROXY='https://alice:super-secret@proxy.corp:3128',
                             HTTP_PROXY='http://proxy.corp:3128',
                             all_proxy='user:pass@proxy.corp:8080',
                             no_proxy='localhost,.corp.example'):
        env = bridge._child_env('conv_proxy', 1, 'claude', [])
        check('the proxy that carries a password is not passed to the child',
              'HTTPS_PROXY' not in env and 'all_proxy' not in env, str(sorted(env)))
        check('and its password appears nowhere in the child environment',
              'super-secret' not in ' '.join(env.values()))
        check('while a credential-free proxy is still passed automatically',
              env.get('HTTP_PROXY') == 'http://proxy.corp:3128'
              and env.get('no_proxy') == 'localhost,.corp.example')

        hint = bridge._auth_hint(env)
        check('the failure hint names the withheld proxy variables',
              'HTTPS_PROXY' in hint and 'all_proxy' in hint, hint)
        check('says why, and does not print the credential',
              'username and password' in hint and 'super-secret' not in hint, hint)
        check('and names the opt-in that would pass them',
              f'{config.ENV_CHILD_PASSTHROUGH}=HTTPS_PROXY,all_proxy' in hint, hint)


def test_a_proxy_password_is_never_stripped_out_and_forwarded() -> None:
    """Half a proxy URL is worse than none: it fails at the proxy, not at the bridge."""
    with _parent_environment(HTTPS_PROXY='https://alice:super-secret@proxy.corp:3128'):
        env = bridge._child_env('conv_proxy', 1, 'claude', [])
        check('no rewritten, credential-free copy is passed instead',
              not any('proxy.corp' in value for value in env.values()), str(env))


def test_a_credential_bearing_proxy_can_still_be_opted_into() -> None:
    with _parent_environment(HTTPS_PROXY='https://alice:super-secret@proxy.corp:3128',
                             **{config.ENV_CHILD_PASSTHROUGH: 'HTTPS_PROXY'}):
        env = bridge._child_env('conv_proxy', 1, 'claude', [])
        check('naming it passes it whole',
              env.get('HTTPS_PROXY') == 'https://alice:super-secret@proxy.corp:3128')
        check('and it is no longer reported as withheld',
              'HTTPS_PROXY' not in bridge._auth_hint(env))

    with _parent_environment(HTTPS_PROXY='https://alice:super-secret@proxy.corp:3128',
                             **{config.ENV_CHILD_PASSTHROUGH: 'http_proxy'}):
        check('naming a different proxy variable does not pass this one',
              'HTTPS_PROXY' not in bridge._child_env('conv_proxy', 1, 'claude', []))


def test_a_claude_error_result_carries_the_hint_too() -> None:
    """An authentication failure usually arrives as is_error, not as a missing result."""
    original = bridge._run_cli
    result = json.dumps({'type': 'result', 'is_error': True,
                         'result': 'Invalid API key - please run /login'})
    bridge._run_cli = lambda command, cwd, env, timeout: __import__('subprocess').CompletedProcess(
        command, 1, result + '\n', '')
    try:
        with _parent_environment(ANTHROPIC_API_KEY='sk-ant-xyz'):
            env = bridge._child_env('conv_err', 1, 'codex', [])
            try:
                bridge._call_claude('hello', 'sid-err', '/w', env, 600)
                check('a claude error result is raised', False, 'no error raised')
            except bridge.BridgeError as e:
                message = str(e)
                check('a claude error result is raised', 'Invalid API key' in message, message)
                check('and it says which auth variable was withheld',
                      'ANTHROPIC_API_KEY' in message
                      and config.ENV_CHILD_PASSTHROUGH in message, message)
                check('without printing its value', 'sk-ant-xyz' not in message, message)
    finally:
        bridge._run_cli = original
# ------------------------------------ new_session=true means a new conversation, or nothing

def _claude_panel_shim(session_id):
    """A Claude stream shim driving `session_id`, or none at all when it is None."""
    from cross_agent_mcp.claude_shim import ClaudeStreamShim
    shim = ClaudeStreamShim.__new__(ClaudeStreamShim)
    shim.agent = config.AGENT_CLAUDE
    shim.session_id = session_id
    shim.has_conversation = session_id is not None
    shim.cwd = '/w'
    shim.is_turn_active = False
    shim.injection = None
    shim.turns = {}
    shim.awaiting_approval = None
    shim.state_lock = threading.Lock()
    shim.stdin_lock = threading.Lock()
    shim.last_seen = time.time()
    shim.last_user_activity = 0.0
    shim.argv = ['--resume=' + (session_id or 'none')]
    shim.real_binary = '/usr/bin/claude'
    shim.log = _quiet_log()
    shim.writes = []
    shim.write_to_child = lambda payload: shim.writes.append(json.loads(payload))
    return shim


def test_a_busy_claude_panel_refuses_to_host_a_new_conversation() -> None:
    """The reported bug: a null session id skipped the guard and the message went to whatever
    conversation that panel was already driving."""
    shim = _claude_panel_shim('9a2c4cd1-0000-4000-8000-00000000cafe')

    refusal = shim.inject('fresh reviewer please', None, timeout=600, accept_timeout=2,
                          create_new=True)
    check('a fresh conversation is refused by a panel that already has one',
          refusal.get('ok') is False and refusal.get('accepted') is False, str(refusal)[:200])
    check('the refusal names the session it would otherwise have interrupted',
          '9a2c4cd1-0000-4000-8000-00000000cafe' in str(refusal.get('error')),
          str(refusal.get('error')))
    check('and nothing at all was written into that conversation', shim.writes == [],
          str(shim.writes))
    check('while the session stays free for its own user',
          shim.is_turn_active is False and shim.injection is None)

    check('a panel driving a session does not offer to host a new one',
          shim.status().get('can_create_session') is False)


def test_an_idle_claude_panel_still_opens_one() -> None:
    shim = _claude_panel_shim(None)
    check('a panel with no conversation offers to host one',
          shim.status().get('can_create_session') is True)

    receipt = shim.inject('fresh reviewer please', None, timeout=600, accept_timeout=2,
                          create_new=True)
    check('and accepts a fresh conversation',
          receipt.get('accepted') is True and receipt.get('wasCreated') is True,
          str(receipt)[:200])
    check('writing the message that opens it', len(shim.writes) == 1, str(shim.writes))


def test_a_panel_that_cannot_create_is_not_chosen_to_create() -> None:
    from cross_agent_mcp import uihook
    busy_shim = {'agent': 'claude', 'pid': 101, 'socket': '/tmp/busy.sock', 'started_at': 200.0}
    free_shim = {'agent': 'claude', 'pid': 102, 'socket': '/tmp/free.sock', 'started_at': 100.0}
    statuses = {
        '/tmp/busy.sock': {'ok': True, 'can_create_session': False,
                           'sessions': [{'session_id': 'sid-busy'}]},
        '/tmp/free.sock': {'ok': True, 'can_create_session': True, 'sessions': []},
        # a shim from before this field existed cannot answer the question
        '/tmp/old.sock': {'ok': True, 'sessions': [{'session_id': 'sid-old'}]},
    }
    old_shim = {'agent': 'claude', 'pid': 103, 'socket': '/tmp/old.sock', 'started_at': 300.0}

    originals = (uihook.find_local_shims, uihook.read_status)
    uihook.read_status = lambda shim: statuses[shim['socket']]
    try:
        uihook.find_local_shims = lambda agent: [busy_shim, free_shim]
        host = uihook.find_panel_host('claude')
        check('the newest panel is skipped when it cannot open a conversation',
              (host or {}).get('shim', {}).get('pid') == 102, str(host))

        uihook.find_local_shims = lambda agent: [busy_shim]
        check('and when none can, no panel host is offered at all',
              uihook.find_panel_host('claude') is None)

        uihook.find_local_shims = lambda agent: [old_shim]
        check('a shim too old to answer is not chosen either',
              uihook.find_panel_host('claude') is None)
    finally:
        (uihook.find_local_shims, uihook.read_status) = originals


def test_a_forced_new_session_never_resolves_to_an_existing_one() -> None:
    from cross_agent_mcp import uihook
    existing = {'agent': 'claude', 'session_id': 'sid-in-use', 'cwd': '/w',
                'shim': {'pid': 1, 'socket': '/tmp/x.sock'}, 'is_active': True, 'mtime': 1.0}
    originals = (uihook.is_enabled, uihook.find_live_session, uihook.find_panel_host,
                 discovery.find_active_session)
    uihook.is_enabled = lambda: True
    uihook.find_live_session = lambda agent, session_id=None: dict(existing)
    discovery.find_active_session = lambda *a, **kw: dict(existing)
    try:
        uihook.find_panel_host = lambda agent: None
        target = bridge._resolve_target('claude', None, 'cwd', '/w', True, [])
        check('with no panel able to create one, no session is resolved at all',
              target is None, str(target))

        uihook.find_panel_host = lambda agent: {'session_id': None, 'cwd': None,
                                                'shim': {'pid': 9}, 'opens_new_session': True}
        target = bridge._resolve_target('claude', None, 'cwd', '/w', True, [])
        check('and a panel that can create one is targeted with no session id',
              (target or {}).get('session_id') is None
              and (target or {}).get('source') == 'ide-panel-new', str(target))
    finally:
        (uihook.is_enabled, uihook.find_live_session, uihook.find_panel_host,
         discovery.find_active_session) = originals


def test_a_reused_session_is_caught_even_if_a_shim_claims_otherwise() -> None:
    """Belt and braces: the shim refuses what it cannot do, this catches it saying it did."""
    before = {'sid-already-running', 'sid-other'}

    def outcome(response):
        try:
            return 'accepted' if bridge._raise_unless_really_new(response, before) else 'not yet'
        except bridge.BridgeError as e:
            return str(e)

    check('a session that existed before the request is not a new one',
          'was already running' in outcome({'wasCreated': True,
                                            'sessionId': 'sid-already-running'}))
    check('not even while the turn is still running',
          'was already running' in outcome({'wasCreated': True, 'pending': True,
                                            'sessionId': 'sid-already-running'}))
    check('nor is one the shim did not report as created',
          'did not report as new' in outcome({'wasCreated': False, 'sessionId': 'sid-fresh'}))
    check('a genuinely new session passes',
          outcome({'wasCreated': True, 'sessionId': 'sid-fresh'}) == 'accepted')
    check('and the refusal says nothing further was sent',
          'Nothing further was sent' in outcome({'wasCreated': False, 'sessionId': 'x'}))

    # A Claude CLI that has not announced its id names a new conversation only in its output
    # after the write. That hand-over names no session, and is not yet an answer either way.
    check('a hand-over that cannot name the new session yet is waited on, not refused',
          outcome({'wasCreated': True, 'pending': True, 'sessionId': None}) == 'not yet')
    unnamed = outcome({'wasCreated': True, 'sessionId': None})
    check('but a turn that ended without ever naming one is refused',
          'an unnamed session' in unnamed and 'never identified' in unnamed, unnamed)


def test_the_codex_shim_opens_a_thread_rather_than_reusing_one() -> None:
    from cross_agent_mcp.appserver_shim import CodexAppServerShim
    shim = CodexAppServerShim.__new__(CodexAppServerShim)
    shim.agent = config.AGENT_CODEX
    shim.threads = {'thread-existing': {'thread_id': 'thread-existing', 'last_seen': 10.0}}
    shim.state_lock = threading.Lock()
    check('an existing thread is what it would normally pick',
          shim._pick_thread(None) == 'thread-existing')

    asked = []
    shim._open_thread = lambda cwd, timeout: asked.append(('open', cwd)) or _ThreadOpened('new-1')
    shim._note_thread = lambda *a, **kw: None
    shim._name_thread = lambda *a, **kw: None
    shim._is_loaded = lambda thread_id: True
    shim._start_turn = lambda thread_id, text, is_created, timeout, accept: asked.append(
        ('turn', thread_id, is_created)) or _AcceptedTurn(thread_id, is_created)
    shim.settle = lambda turn: {'ok': True, 'accepted': True, 'sessionId': turn.session_id,
                                'wasCreated': turn.is_created}

    result = shim.inject('hello', None, timeout=60, create_new=True)
    check('asked for a fresh thread, it opens one instead of picking that thread',
          ('open', None) in asked and ('turn', 'new-1', True) in asked, str(asked))
    check('and reports the new thread as created',
          result.get('sessionId') == 'new-1' and result.get('wasCreated') is True, str(result))

    check('asking for a new thread and naming one at once is refused',
          shim.inject('hello', 'thread-existing', timeout=60,
                      create_new=True).get('accepted') is False)


class _ThreadOpened:
    def __init__(self, thread_id):
        self.thread_id = thread_id
        self.error = None


class _AcceptedTurn:
    def __init__(self, session_id, is_created):
        self.session_id = session_id
        self.is_created = is_created
        self.error = None


def test_a_recovered_answer_must_echo_the_request_it_answers() -> None:
    """Recovery reads a transcript the human is also using. Freshness is not evidence."""
    sent_at = 1_788_500_000.0
    mine = 'req_1788500000000_abcdef'

    def job_for(target_session_id='sid-peer'):
        return outbox.Job(
            target_agent='claude', target_session_id=target_session_id, payload='q',
            run_cwd='/w', pin_cwd='/w', env={}, timeout=600, ui_shim=None, title=None,
            conversation_id='conv_recover', hop=1, sender_agent='codex',
            sender_session_id='sid-me', wants_reply=True, summary='q', delivery_id=mine)

    with tempfile.TemporaryDirectory(prefix='claude-recover-') as store:
        path = store + '/session.jsonl'
        original = discovery.find_session
        discovery.find_session = lambda agent, sid: {'path': path}
        try:
            # the human asked the same session something else while we waited
            open(path, 'w', encoding='utf-8').write(
                _claude_line('네, 소라 세트로 하겠습니다.', 'end_turn', 'r1', sent_at + 300) + '\n')
            job = job_for()
            job.started_at = sent_at
            check('an unrelated later turn is not recovered as our answer',
                  bridge._recover_reply(job) is None)

            progress = discovery.peer_progress('claude', 'sid-peer', after=sent_at, token=mine)
            check('and it is reported as context, under its own name',
                  progress.get('unmatched_turn') == '네, 소라 세트로 하겠습니다.'
                  and progress.get('answer') is None, str(progress)[:200])

            # the peer's real answer arrives, ending with the id it was asked to echo
            open(path, 'a', encoding='utf-8').write(
                _claude_line(f'검토 끝났습니다.\n{mine}', 'end_turn', 'r2', sent_at + 600) + '\n')
            recovered = bridge._recover_reply(job)
            check('the turn that echoes the request is recovered',
                  (recovered or '').startswith('검토 끝났습니다.'), str(recovered)[:120])
            check('and nothing is left dangling as context once it is found',
                  discovery.peer_progress('claude', 'sid-peer', after=sent_at,
                                          token=mine).get('unmatched_turn') is None)
        finally:
            discovery.find_session = original


def test_require_refuses_a_fresh_conversation_the_panel_cannot_open() -> None:
    """`require` exists so a delivery never silently becomes invisible; a new conversation is
    no exception."""
    from cross_agent_mcp import uihook
    original = (uihook.find_panel_host, config.UI_HOOK_MODE)
    uihook.find_panel_host = lambda agent: None
    try:
        config.UI_HOOK_MODE = uihook.UI_HOOK_REQUIRE
        try:
            bridge._resolve_target('claude', None, 'cwd', '/w', True, [])
            check('require refuses when no panel can open a conversation', False,
                  'no error raised')
        except bridge.BridgeError as e:
            check('require refuses when no panel can open a conversation',
                  'Nothing was sent' in str(e), str(e))
            check('and says the headless CLI is what it is ruling out',
                  'headless' in str(e) and 'CROSS_AGENT_UI_HOOK=require' in str(e), str(e))

        config.UI_HOOK_MODE = uihook.UI_HOOK_AUTO
        check('auto falls through to the CLI instead of failing',
              bridge._resolve_target('claude', None, 'cwd', '/w', True, []) is None)
    finally:
        (uihook.find_panel_host, config.UI_HOOK_MODE) = original


def test_a_fresh_cli_session_is_created_under_the_id_the_caller_was_given() -> None:
    """The receipt names the session, so the caller can address it from its next message."""
    seen = {}

    def fake_run(command, cwd, env, timeout):
        seen['command'] = command
        payload = json.dumps({'type': 'result', 'session_id': command[command.index(
            '--session-id') + 1] if '--session-id' in command else None, 'result': 'hi'})
        return __import__('subprocess').CompletedProcess(command, 0, payload + '\n', '')

    original = bridge._run_cli
    bridge._run_cli = fake_run
    try:
        result = bridge._call_claude('hello', 'a4f1c2d0-1111-4000-8000-000000000001', '/w', {},
                                     600, None, None, is_new_session=True)
        check('an allocated id creates a session rather than resuming one',
              '--session-id' in seen['command'] and '--resume' not in seen['command'],
              str(seen['command']))
        check('the session it created is the one the caller was told about',
              result['session_id'] == 'a4f1c2d0-1111-4000-8000-000000000001'
              and result['is_new_session'] is True, str(result))

        bridge._call_claude('hello', 'a4f1c2d0-1111-4000-8000-000000000001', '/w', {}, 600)
        check('without that flag the same id still resumes, as before',
              '--resume' in seen['command'], str(seen['command']))
    finally:
        bridge._run_cli = original


def test_a_forced_new_codex_session_is_not_resumed() -> None:
    seen = {}

    def fake_run(command, cwd, env, timeout):
        seen['command'] = command
        event = json.dumps({'type': 'item.completed',
                            'item': {'type': 'agent_message', 'text': 'hi'}})
        started = json.dumps({'type': 'thread.started', 'thread_id': 'thread-brand-new'})
        return __import__('subprocess').CompletedProcess(command, 0, started + '\n' + event, '')

    original = bridge._run_cli
    bridge._run_cli = fake_run
    try:
        result = bridge._call_codex('hello', None, '/w', {}, 600, None, None,
                                    is_new_session=True)
        check('a forced new codex session is started, never resumed',
              'resume' not in seen['command'], str(seen['command']))
        check('and the thread the CLI issued is reported back',
              result['session_id'] == 'thread-brand-new'
              and result['is_new_session'] is True, str(result))
    finally:
        bridge._run_cli = original


def test_an_answer_that_mentions_two_requests_is_matched_by_the_right_one() -> None:
    """Agents quote ids. An answer that refers back to an earlier request and then ends with
    this one - exactly the shape the envelope asks for - was read as answering the other."""
    sent_at = 1_788_600_000.0
    mine = 'req_1788600000000_aaaaaa'
    older = 'req_1788500000000_bbbbbb'
    answer = (f'Picking up where {older} left off - the registry change is done and the '
              f'tests pass.\n{mine}')

    with tempfile.TemporaryDirectory(prefix='claude-two-tokens-') as store:
        path = store + '/session.jsonl'
        original = discovery.find_session
        discovery.find_session = lambda agent, sid: {'path': path}
        try:
            open(path, 'w', encoding='utf-8').write(
                _claude_line(answer, 'end_turn', 'r1', sent_at + 100) + '\n')

            check('every id a message mentions is found, not just the first',
                  discovery.request_tokens_in(answer) == [older, mine],
                  str(discovery.request_tokens_in(answer)))
            check('an answer quoting an older request still answers this one',
                  discovery.last_agent_message('claude', 'sid', after=sent_at, token=mine)
                  == answer)
            check('and it is not filed as an unrelated turn',
                  discovery.peer_progress('claude', 'sid', after=sent_at,
                                          token=mine).get('unmatched_turn') is None)
            check('while a request it only quotes is still not answered by it',
                  discovery.last_agent_message('claude', 'sid', after=sent_at - 1000,
                                               token='req_1788400000000_cccccc') is None)
            check('the transcript check agrees',
                  bridge._transcript_answer('claude', 'sid', sent_at, mine) == answer)
        finally:
            discovery.find_session = original


def test_a_busy_panel_and_an_old_shim_are_handled_the_same_under_both_modes() -> None:
    """The two ways a panel can fail to host a fresh conversation, against both hook modes."""
    from cross_agent_mcp import uihook
    busy = {'agent': 'claude', 'pid': 201, 'socket': '/tmp/busy2.sock', 'started_at': 200.0}
    old = {'agent': 'claude', 'pid': 202, 'socket': '/tmp/old2.sock', 'started_at': 100.0}
    statuses = {
        # a panel already driving a conversation says so
        '/tmp/busy2.sock': {'ok': True, 'can_create_session': False,
                            'sessions': [{'session_id': 'sid-busy'}]},
        # a shim from before the field existed cannot answer at all
        '/tmp/old2.sock': {'ok': True, 'sessions': [{'session_id': 'sid-old'}]},
    }
    originals = (uihook.find_local_shims, uihook.read_status, config.UI_HOOK_MODE,
                 uihook.is_enabled, discovery.find_active_session)
    uihook.read_status = lambda shim: statuses[shim['socket']]
    uihook.is_enabled = lambda: True
    # an active session exists on disk, so falling back would land in a real conversation
    discovery.find_active_session = lambda *a, **kw: {
        'agent': 'claude', 'session_id': 'sid-active', 'cwd': '/w', 'is_active': True,
        'mtime': 1.0}
    try:
        for label, shims in (('a busy panel', [busy]), ('an old shim', [old]),
                             ('both together', [busy, old])):
            uihook.find_local_shims = lambda agent, _s=shims: list(_s)

            config.UI_HOOK_MODE = uihook.UI_HOOK_AUTO
            target = bridge._resolve_target('claude', None, 'cwd', '/w', True, [])
            check(f'auto: {label} yields no panel target, so the CLI creates a fresh one',
                  target is None, str(target))

            config.UI_HOOK_MODE = uihook.UI_HOOK_REQUIRE
            try:
                bridge._resolve_target('claude', None, 'cwd', '/w', True, [])
                check(f'require: {label} is refused', False, 'no error raised')
            except bridge.BridgeError as e:
                check(f'require: {label} is refused', 'Nothing was sent' in str(e), str(e))
    finally:
        (uihook.find_local_shims, uihook.read_status, config.UI_HOOK_MODE,
         uihook.is_enabled, discovery.find_active_session) = originals


def _deliver_through(shim):
    """`uihook.send` as the socket would carry it: every argument, into this very shim."""
    def send(text, ui_shim, session_id, timeout, cwd=None, title=None, accept_timeout=None,
             create_new=False):
        return shim.inject(text, session_id, timeout, cwd, title, accept_timeout, create_new)
    return send


def test_a_fresh_claude_panel_conversation_passes_the_bridge_check() -> None:
    """Without startup hooks the Claude CLI names a new conversation only in its own output,
    after the message is written, so the panel's hand-over names no session. The check that a
    new one was opened read that as the panel having failed, and refused every such delivery."""
    from cross_agent_mcp import uihook
    shim = _claude_panel_shim(None)

    def await_turn(ui_shim, injection_id, timeout):
        # the CLI takes the message, names the conversation it opened, and answers
        shim._observe_from_agent({'type': 'system', 'subtype': 'init', 'session_id': 'sid-new'})
        shim._observe_from_agent({'type': 'result', 'result': 'fresh answer',
                                  'session_id': 'sid-new'})
        return shim.await_turn(injection_id, timeout)

    originals = (uihook.send, uihook.await_turn, bridge._live_session_ids)
    uihook.send = _deliver_through(shim)
    uihook.await_turn = await_turn
    bridge._live_session_ids = lambda agent: {'sid-other'}
    try:
        result = bridge._call_via_panel('fresh reviewer please', None, {'socket': '/s'}, 600,
                                        '/w', target_agent='claude', is_new_session=True)
        check('a new conversation opened by an idle Claude panel is delivered, not refused',
              result.get('reply') == 'fresh answer', str(result))
        check('and reported under the id the CLI gave it',
              result.get('session_id') == 'sid-new' and result.get('is_new_session') is True,
              str(result))
    except bridge.BridgeError as e:
        check('a new conversation opened by an idle Claude panel is delivered, not refused',
              False, str(e))
    finally:
        (uihook.send, uihook.await_turn, bridge._live_session_ids) = originals


def test_a_panel_whose_cli_announced_its_id_early_can_still_host_one() -> None:
    """With startup hooks configured the CLI names its session before anyone types, so a panel
    with no conversation already has an id. Reading an id as "busy" ruled out every such panel
    as a host, and counted the id it would open as a conversation that already existed."""
    from cross_agent_mcp import uihook
    shim = _claude_panel_shim(None)
    shim._observe_from_agent({'type': 'system', 'subtype': 'hook_started',
                              'session_id': 'sid-announced'})
    check('a panel that announced an id but has no conversation offers to host one',
          shim.status().get('can_create_session') is True, str(shim.status()))

    originals = (uihook.find_live_sessions, uihook.find_foreign_sessions)
    uihook.find_live_sessions = lambda agent: [dict(s) for s in shim.status()['sessions']]
    uihook.find_foreign_sessions = lambda agent: [{'session_id': 'sid-elsewhere'}]
    try:
        existing = bridge._live_session_ids('claude')
        check('its announced id is not a conversation that already existed',
              existing == {'sid-elsewhere'}, str(existing))
    finally:
        (uihook.find_live_sessions, uihook.find_foreign_sessions) = originals

    receipt = shim.inject('fresh reviewer please', None, timeout=600, accept_timeout=2,
                          create_new=True)
    check('the conversation opens there, under the id it announced',
          receipt.get('accepted') is True and receipt.get('wasCreated') is True
          and receipt.get('sessionId') == 'sid-announced', str(receipt)[:200])
    check('which the bridge accepts as new from the hand-over on',
          bridge._raise_unless_really_new(receipt, existing) is True)
    check('and from then on the panel no longer offers to host another',
          shim.status().get('can_create_session') is False)
    check('so a second fresh conversation is refused there',
          shim.inject('another', None, timeout=600, accept_timeout=2,
                      create_new=True).get('accepted') is False)


def test_a_conversation_started_while_the_message_waited_is_not_joined() -> None:
    """The panel was free when asked, and the message waits for it to be idle before writing.
    A human who starts a conversation in that window leaves it idle again - and driving one."""
    shim = _claude_panel_shim(None)

    def human_types_meanwhile(deadline):
        shim._observe_from_client({'type': 'user'})
        shim._observe_from_agent({'type': 'system', 'session_id': 'sid-human'})
        shim._observe_from_agent({'type': 'result', 'result': 'hi', 'session_id': 'sid-human'})
        return True

    shim._wait_for_idle = human_types_meanwhile
    refusal = shim.inject('fresh reviewer please', None, timeout=600, accept_timeout=2,
                          create_new=True)
    check('a conversation the human started during the wait is not joined',
          refusal.get('accepted') is False and 'sid-human' in str(refusal.get('error')),
          str(refusal)[:200])
    check('and nothing was written into it', shim.writes == [], str(shim.writes))
    check('which is left free for its own user', shim.injection is None)


def test_a_panel_chosen_because_nothing_existed_is_told_to_open_one() -> None:
    """A Codex panel given no thread hands the message to its newest one unless told to open
    a thread - and resolution may have passed that thread over on purpose. A Claude panel is
    told only when a new conversation was asked for: as the last resort, one the human has
    started there since is where the message belongs."""
    sent = []
    originals = (bridge.uihook.send, bridge._live_session_ids)
    bridge.uihook.send = lambda *a, **kw: sent.append(kw.get('create_new')) or {
        'ok': True, 'sessionId': 'thr-new', 'wasCreated': True, 'reply': 'x'}
    bridge._live_session_ids = lambda agent: set()
    try:
        bridge._call_via_panel('hi', None, {'socket': '/s'}, 600, '/w', target_agent='codex')
        check('a Codex panel given no thread is told to open one, asked for or not',
              sent == [True], str(sent))
        sent.clear()
        bridge._call_via_panel('hi', 'thr-1', {'socket': '/s'}, 600, '/w', target_agent='codex')
        check('while a named session is addressed as it always was', sent == [False], str(sent))
        sent.clear()
        bridge._call_via_panel('hi', None, {'socket': '/s'}, 600, '/w', target_agent='claude')
        check('a Claude panel chosen as the last resort is not told to open one',
              sent == [False], str(sent))
        sent.clear()
        bridge._call_via_panel('hi', None, {'socket': '/s'}, 600, '/w', target_agent='claude',
                               is_new_session=True)
        check('while one asked for a new conversation is', sent == [True], str(sent))
    finally:
        (bridge.uihook.send, bridge._live_session_ids) = originals


def test_a_last_resort_claude_panel_the_human_took_up_waits_and_joins() -> None:
    """Nothing existed to resume, so an idle panel was chosen - and the human started a
    conversation in it before the message arrived. Had that conversation existed a moment
    earlier, resolution would have picked it as the one the user is working in, so the message
    waits for the human's turn to end and goes in, instead of failing."""
    from cross_agent_mcp import uihook
    shim = _claude_panel_shim(None)
    shim._observe_from_client({'type': 'user'})
    shim._observe_from_agent({'type': 'system', 'session_id': 'sid-human'})

    originals = (uihook.send, uihook.await_turn)
    uihook.send = _deliver_through(shim)
    try:
        # the human's turn is still running when the message arrives
        shim.is_turn_active = True
        shim._wait_for_idle = lambda deadline: False
        try:
            bridge._call_via_panel('hi', None, {'socket': '/s'}, 600, '/w',
                                   target_agent='claude')
            check('a panel busy with the human\'s turn is waited for', False, 'nothing raised')
        except outbox.PeerBusyError:
            check('a panel busy with the human\'s turn is waited for, not refused', True)
        except Exception as e:
            check('a panel busy with the human\'s turn is waited for, not refused', False,
                  repr(e))
        check('and nothing was written while it was busy', shim.writes == [], str(shim.writes))

        # the human's turn ends; the retry finds the panel free
        shim._observe_from_agent({'type': 'result', 'result': 'human answer',
                                  'session_id': 'sid-human'})
        shim._wait_for_idle = lambda deadline: True

        def await_turn(ui_shim, injection_id, timeout):
            shim._observe_from_agent({'type': 'result', 'result': 'bridged answer',
                                      'session_id': 'sid-human'})
            return shim.await_turn(injection_id, timeout)

        uihook.await_turn = await_turn
        result = bridge._call_via_panel('hi', None, {'socket': '/s'}, 600, '/w',
                                        target_agent='claude')
        check('once it is free the message goes into the conversation the human started',
              result.get('session_id') == 'sid-human' and result.get('reply') == 'bridged answer',
              str(result))
        check('reported as joining it, not as opening one',
              result.get('is_new_session') is False, str(result))
        check('written exactly once', len(shim.writes) == 1, str(shim.writes))
    finally:
        (uihook.send, uihook.await_turn) = originals


# ------------------------------------------------------------------ Grok Build

def test_a_grok_process_is_recognised_as_the_caller() -> None:
    from cross_agent_mcp import caller
    check('the grok binary is Grok',
          caller.classify_process_name('/Users/dexter/.grok/bin/grok') == config.AGENT_GROK)
    check('so is the file the install links it to',
          caller.classify_process_name('/x/.grok/downloads/grok-macos-aarch64') == config.AGENT_GROK)
    check('the other agents are still themselves',
          caller.classify_process_name('/usr/local/bin/codex') == config.AGENT_CODEX
          and caller.classify_process_name('/x/native-binary/claude') == config.AGENT_CLAUDE)
    check('and an unrelated process is nobody',
          caller.classify_process_name('/Applications/Visual Studio Code.app/Code') is None)


def test_every_agent_is_named_by_the_tool_that_reaches_it() -> None:
    check('the bridge lists five agents',
          set(config.AGENTS) == {'claude', 'codex', 'grok', 'copilot', 'opencode'},
          str(config.AGENTS))
    check('each is reached by send_to_<agent>',
          [bridge.reach_tool(a) for a in config.AGENTS]
          == ['send_to_claude', 'send_to_codex', 'send_to_grok', 'send_to_copilot',
              'send_to_opencode'])
    check('and something that is not an agent is not given a tool name',
          bridge.reach_tool('unknown') == 'the cross-agent tool')

    to_claude = bridge._build_envelope('grok', 'claude', 'conv_x', 1, 3, 'please review',
                                       'sender-sid', request_id='req_1_aaaaaa')
    check('a request from Grok tells Claude to answer Grok through send_to_grok',
          'send_to_grok' in to_claude and 'from: Grok (peer AI agent' in to_claude,
          to_claude[:400])
    to_grok = bridge._build_envelope('claude', 'grok', 'conv_x', 1, 3, 'please review',
                                     'sender-sid', request_id='req_1_aaaaaa')
    check('and one from Claude to Grok points the other way',
          'send_to_claude' in to_grok and 'send_to_grok' not in to_grok, to_grok[:400])

    reply = bridge._build_reply_envelope('grok', 'codex', 'conv_x', 1, 3, 'done', 'grok-sid')
    check('an answer from Grok invites a follow-up through send_to_grok',
          'send_to_grok' in reply, reply[:500])

    job = outbox.Job(target_agent='grok', target_session_id='g1', payload='p', run_cwd='/w',
                     pin_cwd='/w', env={}, timeout=5, ui_shim=None, title='t',
                     conversation_id='conv_x', hop=1, sender_agent='claude',
                     sender_session_id='c1', wants_reply=True, summary='s',
                     delivery_id='req_1_aaaaaa', kind=outbox.KIND_REQUEST)
    job.error = 'no answer'
    notice = bridge._build_notice_envelope(job, 2)
    check('a failure notice tells the sender how to reach Grok again',
          'send_to_grok' in notice and 'Grok' in notice, notice[:600])

    check('a refused self-send names the tools that lead elsewhere, all of them',
          bridge._tools_reaching_others('grok')
          == '`send_to_claude` or `send_to_codex` or `send_to_copilot` or `send_to_opencode`'
          and bridge._tools_reaching_others('claude')
          == '`send_to_codex` or `send_to_grok` or `send_to_copilot` or `send_to_opencode`',
          bridge._tools_reaching_others('grok'))


def test_grok_state_is_protected_and_reaches_a_child() -> None:
    check('a bridge state root inside Grok\'s home is refused',
          config.is_protected_path(config.GROK_HOME_DIR)
          and config.is_protected_path(config.GROK_SESSIONS_DIR + 'x/y'))
    check('and Grok\'s home reaches the CLI the bridge starts, so both read one store',
          'GROK_HOME' in config.CHILD_ENV_BASELINE)
    for name in ('CROSS_AGENT_GROK_BIN', 'CROSS_AGENT_GROK_PERMISSION_MODE',
                 'CROSS_AGENT_GROK_MODEL', 'CROSS_AGENT_REAL_GROK'):
        check(f'{name} reaches a child, so a hop runs the bridge it was configured with',
              name in config.CHILD_ENV_BRIDGE)

    saved = os.environ.get('XAI_API_KEY')
    os.environ['XAI_API_KEY'] = 'xai-secret'
    try:
        check('an xAI key is not handed to a peer, and the error says how to pass it',
              'XAI_API_KEY' not in config.child_env()
              and 'XAI_API_KEY' in bridge._auth_hint(config.child_env()))
    finally:
        if saved is None:
            del os.environ['XAI_API_KEY']
        else:
            os.environ['XAI_API_KEY'] = saved


def test_grok_is_found_where_its_installer_puts_it() -> None:
    import shutil as shutil_module
    originals = (shutil_module.which, config.GROK_HOME_DIR)
    with tempfile.TemporaryDirectory(prefix='grok-bin-') as home:
        os.makedirs(home + '/bin')
        installed = home + '/bin/grok'
        open(installed, 'w').write('#!/bin/sh\n')
        os.chmod(installed, 0o755)
        config.GROK_HOME_DIR = home + '/'
        try:
            shutil_module.which = lambda name: None
            check('a PATH without grok falls back to the installer\'s directory',
                  config._default_grok_bin() == installed, config._default_grok_bin())
            shutil_module.which = lambda name: '/usr/local/bin/grok'
            check('a PATH that has it is used as it always was',
                  config._default_grok_bin() == 'grok')
        finally:
            shutil_module.which, config.GROK_HOME_DIR = originals


def _grok_line(kind: str, at_ms: int, **update) -> str:
    """One line of a session's updates.jsonl, shaped as Grok writes it."""
    method = ('_x.ai/session/update' if kind in ('turn_completed', 'hook_execution', 'retry_state')
              else 'session/update')
    return json.dumps({
        'timestamp': at_ms // 1000, 'method': method,
        'params': {'sessionId': 's', 'update': {'sessionUpdate': kind, **update},
                   '_meta': {'agentTimestampMs': at_ms}}})


def _grok_say(text: str, at_ms: int) -> str:
    return _grok_line('agent_message_chunk', at_ms, content={'type': 'text', 'text': text})


def _grok_ask(text: str, at_ms: int) -> str:
    return _grok_line('user_message_chunk', at_ms, content={'type': 'text', 'text': text})


def test_a_grok_transcript_is_read_turn_by_turn() -> None:
    base = 1_790_000_000_000
    lines = [
        _grok_ask('first question', base),
        _grok_say('Let me look. ', base + 10),
        _grok_line('tool_call', base + 20, toolCallId='t1', title='run_terminal_command'),
        _grok_line('tool_call_update', base + 30, toolCallId='t1'),
        _grok_say('The answer ', base + 40),
        _grok_say('is 42.', base + 50),
        _grok_line('turn_completed', base + 60, stop_reason='end_turn'),
        _grok_line('hook_execution', base + 70, event_name='stop', runs=[]),
        _grok_ask('second question', base + 1000),
        _grok_say('Only narration, then a tool call. ', base + 1010),
        _grok_line('tool_call', base + 1020, toolCallId='t2', title='run_terminal_command'),
        _grok_line('turn_completed', base + 1030, stop_reason='end_turn'),
        _grok_ask('third question, still being answered', base + 2000),
        _grok_say('Working on', base + 2010),
    ]
    turns, is_working = discovery._grok_turns(lines)
    check('a turn is what Grok said after its last tool call, not the narration before it',
          turns[1]['text'] == 'The answer is 42.', str(turns))
    check('a turn that never spoke after its tools falls back to all it said',
          turns[0]['text'] == 'Only narration, then a tool call.', str(turns))
    check('turns come newest first', len(turns) == 2 and turns[0]['written_at'] > turns[1]['written_at'])
    check('the instant is the millisecond stamp, in seconds',
          turns[1]['written_at'] == (base + 60) / 1000.0, str(turns[1]['written_at']))
    check('a turn with no end yet is reported as still open, and is not an answer',
          is_working is True and all('Working' not in t['text'] for t in turns))

    # a tail that begins in the middle of a turn keeps that turn once its end is in view
    mid_turn = [_grok_say('tail of an answer', base), _grok_line('turn_completed', base + 5)]
    turns, is_working = discovery._grok_turns(mid_turn)
    check('a tail starting inside a turn still yields the turn that ends in it',
          [t['text'] for t in turns] == ['tail of an answer'] and is_working is False, str(turns))

    # a prompt that arrives while one is open means the earlier turn never finished
    abandoned = [_grok_ask('a', base), _grok_say('fragment', base + 1),
                 _grok_ask('b', base + 2), _grok_say('real answer', base + 3),
                 _grok_line('turn_completed', base + 4)]
    turns, _ = discovery._grok_turns(abandoned)
    check('a fragment of a turn that was superseded is not mistaken for an answer',
          [t['text'] for t in turns] == ['real answer'], str(turns))

    # whole seconds only: the end of that second, so an answer is never dated before its request
    second_only = [json.dumps({'timestamp': 1_790_000_000, 'method': 'session/update',
                               'params': {'sessionId': 's', 'update': {
                                   'sessionUpdate': 'agent_message_chunk',
                                   'content': {'type': 'text', 'text': 'x'}}}}),
                   json.dumps({'timestamp': 1_790_000_000, 'method': '_x.ai/session/update',
                               'params': {'sessionId': 's', 'update': {
                                   'sessionUpdate': 'turn_completed'}}})]
    turns, _ = discovery._grok_turns(second_only)
    check('a stamp without milliseconds is read as the end of its second',
          turns[0]['written_at'] == 1_790_000_000.999, str(turns))
    check('garbage in the tail is skipped', discovery._grok_turns(['not json', '{}', '[]'])
          == ([], False))


def _write_grok_session(store: str, cwd: str, session_id: str, mtime: float, title: str = '',
                        kind: str = 'headless', updates: list = None,
                        is_manual: bool = False, folder: str = None) -> str:
    """A session directory shaped as Grok keeps it: a folder per working directory."""
    import urllib.parse
    directory = f'{store}/{urllib.parse.quote(cwd, safe="")}/{folder or session_id}'
    os.makedirs(directory, exist_ok=True)
    summary = {'info': {'id': session_id, 'cwd': cwd}, 'session_kind': kind,
               'generated_title': title, 'title_is_manual': is_manual}
    with open(directory + '/summary.json', 'w', encoding='utf-8') as f:
        json.dump(summary, f)
    with open(directory + '/updates.jsonl', 'w', encoding='utf-8') as f:
        f.write('\n'.join(updates or []) + ('\n' if updates else ''))
    for name in ('summary.json', 'updates.jsonl'):
        os.utime(f'{directory}/{name}', (mtime, mtime))
    return directory


class _GrokStore:
    """A throwaway ~/.grok/sessions the discovery code is pointed at for one test."""

    def __init__(self) -> None:
        self.directory = tempfile.TemporaryDirectory(prefix='grok-store-')
        self.path = self.directory.name

    def __enter__(self) -> str:
        self.original = (config.GROK_SESSIONS_DIR, config.GROK_NAMES_DBS)
        config.GROK_SESSIONS_DIR = self.path + '/'
        config.GROK_NAMES_DBS = ()
        return self.path

    def __exit__(self, *exc) -> None:
        config.GROK_SESSIONS_DIR, config.GROK_NAMES_DBS = self.original
        self.directory.cleanup()


def test_grok_sessions_are_listed_by_directory_and_never_include_a_subagent() -> None:
    now = time.time()
    mine = '01a0f1b0-1d1f-7201-a5a1-45874bdb3ef4'
    child = '01a0f1b0-1d1f-7201-a5a1-45874bdb3ef5'
    other = '01a0f1b0-1d1f-7201-a5a1-45874bdb3ef6'
    above = '01a0f1b0-1d1f-7201-a5a1-45874bdb3ef7'
    with _GrokStore() as store:
        _write_grok_session(store, '/w/project', mine, now - 60, 'the work')
        _write_grok_session(store, '/w/project', child, now - 10, 'a subagent', kind='subagent')
        _write_grok_session(store, '/w/other', other, now - 5, 'elsewhere')
        _write_grok_session(store, '/w', above, now - 30, 'the parent directory')

        found = discovery.list_sessions('grok', discovery.SCOPE_CWD, '/w/project')
        check('a directory scope lists the sessions filed for that directory',
              [s['session_id'] for s in found] == [mine], str([s['session_id'] for s in found]))
        check('a subagent\'s conversation is not one to deliver into, however fresh',
              discovery.find_session('grok', child) is None)
        check('an unrelated directory is left out, and any-scope includes it',
              other not in [s['session_id'] for s in found]
              and other in [s['session_id'] for s in
                            discovery.list_sessions('grok', discovery.SCOPE_ANY, '/w/project')])
        check('a tree scope also finds the directory above',
              {s['session_id'] for s in discovery.list_sessions(
                  'grok', discovery.SCOPE_TREE, '/w/project')} == {mine, above})

        info = discovery.find_session('grok', mine.upper())
        check('an id is found whatever its case, and reported in the store\'s own',
              info is not None and info['session_id'] == mine and info['agent'] == 'grok'
              and info['cwd'] == '/w/project' and info['path'].endswith('/updates.jsonl'),
              str(info))
        check('a name that is not shaped like an id finds nothing as an id',
              discovery.find_session('grok', '../*') is None
              and discovery.find_session('grok', '*') is None)

        active = discovery.find_active_session('grok', discovery.SCOPE_CWD, '/w/project')
        check('the newest session in the directory is the active one',
              active is not None and active['session_id'] == mine, str(active))

    with _GrokStore() as store:
        # a folder whose name and record disagree answers for a conversation nobody asked about
        _write_grok_session(store, '/w/project', mine, now, 'liar', folder=other)
        check('a folder that is not named for the session it holds is not believed',
              discovery.find_session('grok', mine) is None
              and discovery.find_session('grok', other) is None
              and discovery.list_sessions('grok', discovery.SCOPE_ANY, '/w') == [])

    with _GrokStore() as store:
        # a path too long to encode as a folder name is recorded in `.cwd` inside it
        import urllib.parse
        _write_grok_session(store, '/w/project', mine, now, 'long path')
        source = f'{store}/{urllib.parse.quote("/w/project", safe="")}'
        hashed = store + '/deep-slug-1a2b3c'
        os.rename(source, hashed)
        open(hashed + '/.cwd', 'w').write('/w/project')
        check('a folder named by slug and hash is placed by the `.cwd` file inside it',
              [s['session_id'] for s in discovery.list_sessions(
                  'grok', discovery.SCOPE_CWD, '/w/project')] == [mine])


def _write_grok_names_db(path: str, names: dict, raw_value: str = None) -> None:
    import sqlite3
    connection = sqlite3.connect(path)
    try:
        connection.execute('CREATE TABLE IF NOT EXISTS ItemTable (key TEXT PRIMARY KEY, value BLOB)')
        value = raw_value if raw_value is not None else json.dumps({
            'grok.cliUpdateExtVersion': '1.0.4',
            'grok.sessionMeta': {sid: {'customName': name} for sid, name in names.items()}})
        connection.execute('INSERT OR REPLACE INTO ItemTable VALUES (?, ?)',
                           (discovery.GROK_EXTENSION_STATE_KEY, value))
        connection.commit()
    finally:
        connection.close()


def test_a_grok_conversation_answers_to_the_name_the_editor_gave_it() -> None:
    now = time.time()
    tested = '01a0f1b0-1d1f-7201-a5a1-45874bdb3ef4'
    plain = '01a0f1ab-a793-7101-b08e-b4ebf2662863'
    with _GrokStore() as store, tempfile.TemporaryDirectory(prefix='grok-names-') as names_dir:
        _write_grok_session(store, '/w/project', tested, now - 5, 'Generated title one')
        _write_grok_session(store, '/w/project', plain, now - 50, 'Generated title two')
        database = names_dir + '/state.vscdb'
        _write_grok_names_db(database, {tested: 'grok-mcp-test'})
        config.GROK_NAMES_DBS = (database,)

        info = discovery.find_session('grok', tested)
        check('a name the human gave the tab is the title, over the generated one',
              info is not None and info['title'] == 'grok-mcp-test' and info['is_named'] is True,
              str(info and (info['title'], info['is_named'])))
        check('a conversation without one keeps the generated title, and is not "named"',
              discovery.find_session('grok', plain)['title'] == 'Generated title two'
              and discovery.find_session('grok', plain)['is_named'] is False)

        found = discovery.find_session_by_name('grok', 'GROK-MCP-test')
        check('the name finds the conversation, whatever its case',
              found is not None and found['session_id'] == tested, str(found))
        resolved = bridge._requested_session_id('grok', 'grok-mcp-test', '/w/project')
        check('and the bridge resolves it to the session id, the panel\'s way in',
              resolved == (tested, 'grok-mcp-test'), str(resolved))

        # two tabs under one name is the ambiguity every agent refuses
        _write_grok_names_db(database, {tested: 'twin', plain: 'twin'})
        try:
            discovery.find_session_by_name('grok', 'twin')
            check('a name two conversations answer to is refused', False, 'nothing raised')
        except discovery.AmbiguousSessionName:
            check('a name two conversations answer to is refused', True)

        # the database is somebody else's: whatever is wrong with it costs the names only
        for label, value in (('unparseable', 'not json'), ('the wrong shape', '[1, 2]'),
                             ('no names in it', '{"grok.sessionMeta": 5}')):
            _write_grok_names_db(database, {}, raw_value=value)
            check(f'a store that is {label} does not break discovery',
                  discovery.find_session('grok', tested)['title'] == 'Generated title one')
        config.GROK_NAMES_DBS = (names_dir + '/missing.vscdb', names_dir)
        check('a missing file, or a directory where a file should be, does not either',
              discovery.find_session('grok', tested)['title'] == 'Generated title one')

        # grok's own /rename marks the title as manual
        _write_grok_session(store, '/w/project', plain, now - 50, 'Renamed by hand',
                            is_manual=True)
        config.GROK_NAMES_DBS = ()
        check('a title set with /rename counts as named',
              discovery.find_session('grok', plain)['is_named'] is True)


def test_a_grok_answer_is_read_from_its_transcript_by_the_token_it_echoed() -> None:
    now = time.time()
    session = '01a0f1b0-1d1f-7201-a5a1-45874bdb3ef4'
    token = 'req_1790000000000_a1b2c3'
    base = int((now - 30) * 1000)
    with _GrokStore() as store:
        _write_grok_session(store, '/w/project', session, now, 'talk', updates=[
            _grok_ask('older question', base - 100_000),
            _grok_say('older answer', base - 99_000),
            _grok_line('turn_completed', base - 98_000),
            _grok_ask('=== CROSS-AGENT BRIDGE MESSAGE === ' + token, base),
            _grok_say('Looking into it. ', base + 1_000),
            _grok_line('tool_call', base + 2_000, toolCallId='t'),
            _grok_say(f'It is done.\n{token}', base + 3_000),
            _grok_line('turn_completed', base + 4_000)])

        progress = discovery.peer_progress('grok', session, after=now - 60, token=token)
        check('the turn that echoes the request id is its answer',
              progress['answer'] == f'It is done.\n{token}', str(progress))
        check('and the peer is not reported as still working', progress['is_working'] is False)
        check('the answer is dated from the transcript',
              abs(progress['answered_at'] - (base + 4_000) / 1000.0) < 0.01)

        other = discovery.peer_progress('grok', session, after=now - 60,
                                        token='req_1790000000001_ffffff')
        check('a turn that echoes a different id is shown as context and never as the answer',
              other['answer'] is None and other['unmatched_turn'] is not None, str(other))
        check('and the reader used by delivery recovery agrees',
              bridge._transcript_answer('grok', session, now - 60, token)
              == f'It is done.\n{token}')


def _grok_cli(events: list, code: int = 0, stderr: str = ''):
    """A stand-in for `bridge._run_cli` that answers as `grok --output-format streaming-json`."""
    seen = {}

    def fake_run(command, cwd, env, timeout):
        seen['command'], seen['cwd'], seen['env'] = command, cwd, env
        out = '\n'.join(json.dumps(e) if isinstance(e, dict) else e for e in events)
        return __import__('subprocess').CompletedProcess(command, code, out, stderr)
    return fake_run, seen


def _grok_end(session_id: str, stop: str = 'end_turn', **extra) -> dict:
    return {'type': 'end', 'stopReason': stop, 'sessionId': session_id,
            'usage': {'input_tokens': 5}, 'total_cost_usd': 0.02, **extra}


def test_grok_is_started_and_resumed_over_the_cli() -> None:
    sid = 'a4f1c2d0-1111-4000-8000-000000000001'
    originals = (bridge._run_cli, config.GROK_PERMISSION_MODE, config.GROK_MODEL,
                 config.GROK_BIN)
    config.GROK_BIN = 'grok'
    config.GROK_PERMISSION_MODE = None
    config.GROK_MODEL = None
    try:
        fake, seen = _grok_cli([{'type': 'text', 'data': 'PO'}, {'type': 'text', 'data': 'NG'},
                                _grok_end(sid)])
        bridge._run_cli = fake
        result = bridge._call_grok('hello', sid, '/w', {}, 600, None, None, is_new_session=True)
        command = seen['command']
        check('an allocated id creates a session rather than resuming one',
              command[command.index('--session-id') + 1] == sid and '--resume' not in command,
              str(command))
        check('the message is one argument, so a leading dash is not an option',
              command[1] == '--single=hello' and '--verbatim' in command, str(command))
        check('the output is the stream, in the directory the session lives in',
              command[command.index('--output-format') + 1] == 'streaming-json'
              and command[command.index('--cwd') + 1] == '/w' and seen['cwd'] == '/w')
        check('the answer is the text put together, from the session it names',
              result['reply'] == 'PONG' and result['session_id'] == sid
              and result['is_new_session'] is True and result['cost_usd'] == 0.02
              and result['usage'] == {'input_tokens': 5}, str(result))
        check('no permission mode or model is passed unless one is configured',
              '--permission-mode' not in command and '--model' not in command, str(command))
        check('the child knows which session it is running as',
              seen['env'].get(config.ENV_SELF_SESSION) == f'grok:{sid}', str(seen['env']))

        bridge._call_grok('-rf is not an option', sid, '/w', {}, 600)
        command = seen['command']
        check('without the flag the same id resumes it',
              command[command.index('--resume') + 1] == sid and '--session-id' not in command)
        check('and a message that starts with a dash stays a message',
              command[1] == '--single=-rf is not an option', str(command))

        config.GROK_PERMISSION_MODE, config.GROK_MODEL = 'acceptEdits', 'grok-4.7'
        bridge._call_grok('hello', sid, '/w', {}, 600)
        command = seen['command']
        check('a configured permission mode and model are passed through',
              command[command.index('--permission-mode') + 1] == 'acceptEdits'
              and command[command.index('--model') + 1] == 'grok-4.7', str(command))

        # no id at all: the bridge gives it one
        result = bridge._call_grok('hello', None, '/w', {}, 600)
        check('a session started with no id is given one, and says so',
              result['is_new_session'] is True
              and '--session-id' in seen['command'], str(seen['command']))
    finally:
        (bridge._run_cli, config.GROK_PERMISSION_MODE, config.GROK_MODEL,
         config.GROK_BIN) = originals


def test_a_grok_answer_is_what_it_said_after_its_last_tool() -> None:
    sid = 'a4f1c2d0-1111-4000-8000-000000000002'
    original = bridge._run_cli
    try:
        bridge._run_cli, _ = _grok_cli([
            {'type': 'thought', 'data': 'hmm'},
            {'type': 'text', 'data': "I'll run the tests. "},
            {'type': 'tool_call', 'toolCallId': 't'},
            {'type': 'tool_call_update', 'toolCallId': 't'},
            {'type': 'text', 'data': 'All '}, {'type': 'text', 'data': 'green.'},
            _grok_end(sid)])
        result = bridge._call_grok('run them', sid, '/w', {}, 600)
        check('the narration before a tool call is not part of the answer',
              result['reply'] == 'All green.', str(result))

        bridge._run_cli, _ = _grok_cli([
            {'type': 'text', 'data': 'Doing it.'}, {'type': 'tool_call', 'toolCallId': 't'},
            _grok_end(sid)])
        check('a turn that spoke only before its tools still returns what it said',
              bridge._call_grok('do it', sid, '/w', {}, 600)['reply'] == 'Doing it.')

        bridge._run_cli, _ = _grok_cli(['warning: something', '', '[1, 2]',
                                        {'type': 'text', 'data': 'ok'}, _grok_end(sid)])
        check('lines that are not events are skipped',
              bridge._call_grok('x', sid, '/w', {}, 600)['reply'] == 'ok')
    finally:
        bridge._run_cli = original


def test_a_grok_turn_that_did_not_finish_is_not_reported_as_an_answer() -> None:
    sid = 'a4f1c2d0-1111-4000-8000-000000000003'
    original = bridge._run_cli
    try:
        bridge._run_cli, _ = _grok_cli([
            {'type': 'text', 'data': 'Let me write that file.'},
            {'type': 'tool_call', 'toolCallId': 't'}, _grok_end(sid, 'cancelled')])
        try:
            bridge._call_grok('write it', sid, '/w', {}, 600)
            check('a cancelled turn is a failure, not an answer', False, 'nothing raised')
        except bridge.BridgeError as e:
            check('a cancelled turn is a failure, not an answer', True)
            check('and says why it happens and what to set',
                  'needs approval' in str(e) and 'CROSS_AGENT_GROK_PERMISSION_MODE' in str(e),
                  str(e))
            check('and what it had said, so the caller can see how far it got',
                  'Let me write that file.' in str(e), str(e))

        bridge._run_cli, _ = _grok_cli([], code=1, stderr='session abc not found')
        try:
            bridge._call_grok('hello', sid, '/w', {}, 600)
            check('a CLI that produced nothing is a failure', False, 'nothing raised')
        except bridge.BridgeError as e:
            check('a CLI that produced nothing is a failure, with what it printed',
                  'no answer' in str(e) and 'session abc not found' in str(e), str(e))

        bridge._run_cli, _ = _grok_cli([{'type': 'error', 'message': 'not logged in'}])
        try:
            bridge._call_grok('hello', sid, '/w', {}, 600)
            check('an error event with no end is a failure', False, 'nothing raised')
        except bridge.BridgeError as e:
            check('an error event with no end is a failure, quoted',
                  'not logged in' in str(e), str(e))

        bridge._run_cli, _ = _grok_cli([_grok_end(sid, 'end_turn')])
        try:
            bridge._call_grok('hello', sid, '/w', {}, 600)
            check('a finished turn that said nothing is not an answer', False, 'nothing raised')
        except bridge.BridgeError:
            check('a finished turn that said nothing is not an answer', True)
    finally:
        bridge._run_cli = original


def test_a_grok_caller_is_the_session_its_host_says_it_is() -> None:
    sid = '01A0F1B0-1D1F-7201-A5A1-45874BDB3EF4'
    saved = os.environ.get(config.ENV_GROK_SESSION)
    originals = (uihook_module().is_enabled, discovery.find_active_session)
    uihook_module().is_enabled = lambda: False
    discovery.find_active_session = lambda *a, **k: None
    try:
        os.environ[config.ENV_GROK_SESSION] = sid
        check('the id Grok exports to its MCP servers is the Grok caller\'s own session',
              bridge._own_session_id('grok') == sid.lower(), str(bridge._own_session_id('grok')))
        check('it is nobody else\'s: a Claude started from a Grok shell inherits it',
              bridge._own_session_id('claude') is None and bridge._own_session_id('codex') is None)

        os.environ[config.ENV_GROK_SESSION] = '../../etc/passwd'
        check('something that is not an id is not believed',
              bridge._own_session_id('grok') is None)
        os.environ.pop(config.ENV_GROK_SESSION)
        check('and without it nothing is claimed', bridge._own_session_id('grok') is None)
    finally:
        uihook_module().is_enabled, discovery.find_active_session = originals
        if saved is None:
            os.environ.pop(config.ENV_GROK_SESSION, None)
        else:
            os.environ[config.ENV_GROK_SESSION] = saved


def uihook_module():
    from cross_agent_mcp import uihook
    return uihook


def _grok_panel_shim(with_session: str = None, has_conversation: bool = True):
    """A Grok ACP shim with no process behind it, whose writes to the agent are recorded."""
    from cross_agent_mcp.grok_shim import GrokAcpShim, GrokSession
    shim = GrokAcpShim.__new__(GrokAcpShim)
    shim.agent = config.AGENT_GROK
    shim.cwd = '/w'
    shim.sessions = {}
    shim.pending_new = {}
    shim.pending_prompts = {}
    shim.pending_approvals = {}
    shim.turns = {}
    shim.state_lock = threading.Lock()
    shim.stdin_lock = threading.Lock()
    shim.stdout_lock = threading.Lock()
    shim.argv = ['agent', 'stdio']
    shim.real_binary = '/usr/bin/grok'
    shim.log = _quiet_log()
    shim.writes = []
    shim.panel_lines = []
    shim.write_to_child = lambda payload: shim.writes.append(json.loads(payload))
    shim._write_to_client = lambda data: shim.panel_lines.append(json.loads(data))
    if with_session:
        shim.sessions[with_session] = GrokSession(with_session, '/w', has_conversation)
    return shim


GROK_SID = '01a0f1b0-1d1f-7201-a5a1-45874bdb3ef4'


def _agent_says(shim, text: str, session_id: str = GROK_SID) -> None:
    shim._observe_from_agent({'method': 'session/update', 'params': {
        'sessionId': session_id, 'update': {'sessionUpdate': 'agent_message_chunk',
                                            'content': {'type': 'text', 'text': text}}}})


def _agent_uses_a_tool(shim, session_id: str = GROK_SID) -> None:
    shim._observe_from_agent({'method': 'session/update', 'params': {
        'sessionId': session_id, 'update': {'sessionUpdate': 'tool_call'}}})


def test_the_grok_shim_only_sits_in_front_of_a_panel_session() -> None:
    from cross_agent_mcp import grok_shim
    check('the ACP session the extension drives is the one intercepted',
          grok_shim.is_panel_invocation(['agent', 'stdio'])
          and grok_shim.is_panel_invocation(['agent', '--reasoning-effort', 'low', 'stdio']))
    check('everything else is passed through untouched',
          not grok_shim.is_panel_invocation(['--version'])
          and not grok_shim.is_panel_invocation(['update'])
          and not grok_shim.is_panel_invocation(['agent', 'serve', '--bind', '127.0.0.1:1'])
          and not grok_shim.is_panel_invocation(['agent', 'leader'])
          and not grok_shim.is_panel_invocation(['agent', 'headless', 'stdio'])
          and not grok_shim.is_panel_invocation([]))


def test_the_grok_shim_learns_its_sessions_from_the_traffic() -> None:
    shim = _grok_panel_shim()
    shim._observe_from_client({'jsonrpc': '2.0', 'id': 2, 'method': 'session/new',
                               'params': {'cwd': '/w/a', 'mcpServers': []}})
    check('a session is not known until the agent has named it', shim.status()['sessions'] == [])
    shim._observe_from_agent({'jsonrpc': '2.0', 'id': 2, 'result': {'sessionId': 'sid-a'}})
    status = shim.status()
    check('a new session is reported, in its directory, with no conversation yet',
          [(s['session_id'], s['cwd'], s['has_conversation']) for s in status['sessions']]
          == [('sid-a', '/w/a', False)], str(status['sessions']))
    check('and one that is still empty is one the bridge may put a conversation in',
          status['can_create_session'] is True)

    shim._observe_from_client({'jsonrpc': '2.0', 'id': 3, 'method': 'session/load',
                               'params': {'sessionId': 'sid-b', 'cwd': '/w/b'}})
    check('a session the extension loaded already has a conversation',
          [s['has_conversation'] for s in shim.status()['sessions'] if s['session_id'] == 'sid-b']
          == [True])

    shim._observe_from_client({'jsonrpc': '2.0', 'id': 4, 'method': 'session/prompt',
                               'params': {'sessionId': 'sid-a', 'prompt': []}})
    entry = next(s for s in shim.status()['sessions'] if s['session_id'] == 'sid-a')
    check('the human\'s prompt makes the session busy, and dates their last activity',
          entry['is_turn_active'] is True and entry['has_conversation'] is True
          and entry['last_user_activity'] > 0, str(entry))
    check('a session with a conversation in every tab is not offered for a new one',
          shim.status()['can_create_session'] is False)

    shim._observe_from_agent({'jsonrpc': '2.0', 'id': 4, 'result': {'stopReason': 'end_turn'}})
    check('the answer to that prompt frees it again',
          next(s for s in shim.status()['sessions']
               if s['session_id'] == 'sid-a')['is_turn_active'] is False)

    # typed ahead: the session is busy until the last prompt is answered
    for request_id in (5, 6):
        shim._observe_from_client({'jsonrpc': '2.0', 'id': request_id, 'method': 'session/prompt',
                                   'params': {'sessionId': 'sid-a', 'prompt': []}})
    shim._observe_from_agent({'jsonrpc': '2.0', 'id': 5, 'result': {'stopReason': 'end_turn'}})
    check('a prompt typed ahead keeps the session busy after the first is answered',
          shim.sessions['sid-a'].is_turn_active is True)
    shim._observe_from_agent({'jsonrpc': '2.0', 'id': 6, 'result': {'stopReason': 'end_turn'}})
    check('and it is free when the last is', shim.sessions['sid-a'].is_turn_active is False)

    check('a message the shim cannot parse changes nothing',
          shim._observe_from_agent({'method': 'session/update', 'params': 'not a dict'}) is True)


def test_a_grok_panel_takes_a_bridged_message_and_gives_back_its_answer() -> None:
    from cross_agent_mcp import uihook
    shim = _grok_panel_shim(GROK_SID)
    originals = (uihook.send, uihook.await_turn)
    uihook.send = _deliver_through(shim)
    try:
        def await_turn(ui_shim, injection_id, timeout):
            _agent_says(shim, 'Checking the diff. ')
            _agent_uses_a_tool(shim)
            _agent_says(shim, 'Looks ')
            _agent_says(shim, 'correct.')
            shim._observe_from_agent({'jsonrpc': '2.0', 'id': shim.writes[0]['id'],
                                      'result': {'stopReason': 'end_turn'}})
            return shim.await_turn(injection_id, timeout)

        uihook.await_turn = await_turn
        result = bridge._call_via_panel('review this', GROK_SID, {'socket': '/s'}, 600, '/w',
                                        target_agent='grok')
        request = shim.writes[0]
        check('the message goes in as a prompt for that session, in a namespace of its own',
              request['method'] == 'session/prompt'
              and request['params']['sessionId'] == GROK_SID
              and request['params']['prompt'] == [{'type': 'text', 'text': 'review this'}]
              and str(request['id']).startswith('xagent-'), str(request))
        shown = shim.panel_lines[0]['params']['update'] if shim.panel_lines else {}
        check('the panel is shown what was asked, as the agent speaking: it discards the echo '
              'of a user message, so a user bubble cannot be made from here',
              shown.get('sessionUpdate') == 'agent_message_chunk'
              and 'review this' in shown['content']['text']
              and 'relayed by the cross-agent bridge' in shown['content']['text'],
              str(shim.panel_lines))
        check('the reply is what Grok said after its last tool call',
              result['reply'] == 'Looks correct.' and result['session_id'] == GROK_SID,
              str(result))
        check('and the session is free afterwards',
              shim.sessions[GROK_SID].is_turn_active is False
              and shim.sessions[GROK_SID].injection is None)
    finally:
        (uihook.send, uihook.await_turn) = originals


def test_a_bridged_turn_shows_in_the_panel_without_leaving_a_thinking_block_open() -> None:
    shim = _grok_panel_shim(GROK_SID)
    thought = {'method': 'session/update', 'params': {'sessionId': GROK_SID, 'update': {
        'sessionUpdate': 'agent_thought_chunk', 'content': {'type': 'text', 'text': 'hmm'}}}}
    check('while nothing is bridged, Grok\'s thoughts reach the panel as ever',
          shim._observe_from_agent(thought) is True)

    shim.inject('hi', GROK_SID, 5, accept_timeout=1)
    check('a bridged turn\'s thoughts are held back: the panel would never close the block',
          shim._observe_from_agent(thought) is False)
    check('what Grok says, and the tools it uses, are not',
          shim._observe_from_agent({'method': 'session/update', 'params': {
              'sessionId': GROK_SID, 'update': {'sessionUpdate': 'agent_message_chunk',
                                                'content': {'type': 'text', 'text': 'x'}}}}) is True
          and shim._observe_from_agent({'method': 'session/update', 'params': {
              'sessionId': GROK_SID, 'update': {'sessionUpdate': 'tool_call'}}}) is True)

    shim._observe_from_client({'jsonrpc': '2.0', 'id': 12, 'method': 'session/prompt',
                               'params': {'sessionId': GROK_SID, 'prompt': []}})
    check('once the human has a turn of their own running, nothing is held back',
          shim._observe_from_agent(thought) is True)

    quoted = _grok_panel_shim(GROK_SID)
    quoted.inject('see ```code``` and ````more````', GROK_SID, 5, accept_timeout=1)
    text = quoted.panel_lines[0]['params']['update']['content']['text']
    check('a message that contains a fence is quoted in a longer one',
          '\n`````\nsee ```code``` and ````more````\n`````\n' in text, text)


def test_the_answer_to_a_bridged_prompt_never_reaches_the_extension() -> None:
    shim = _grok_panel_shim(GROK_SID)
    result = shim.inject('hi', GROK_SID, 5, accept_timeout=2)
    injected_id = shim.writes[0]['id']
    check('the message is accepted and its turn is left running',
          result.get('pending') is True and result.get('accepted') is True, str(result))
    check('the shim asks for nothing the extension knows about',
          isinstance(injected_id, str) and injected_id.startswith('xagent-'))

    forwarded = shim._observe_from_agent({'jsonrpc': '2.0', 'id': injected_id,
                                          'result': {'stopReason': 'end_turn'}})
    check('the response to it is the shim\'s, and is not forwarded', forwarded is False)
    check('while another request\'s response is', shim._observe_from_agent(
        {'jsonrpc': '2.0', 'id': 7, 'result': {}}) is True)


def test_a_grok_turn_that_was_stopped_is_reported_as_stopped() -> None:
    shim = _grok_panel_shim(GROK_SID)
    shim.inject('hi', GROK_SID, 5, accept_timeout=2)
    _agent_says(shim, 'Starting to')
    shim._observe_from_agent({'jsonrpc': '2.0', 'id': shim.writes[0]['id'],
                              'result': {'stopReason': 'cancelled'}})
    result = shim.await_turn(next(iter(shim.turns)), 1)
    check('a turn the human stopped is an error, not the words it got as far as',
          result.get('ok') is False and 'cancelled' in str(result.get('error')), str(result))

    shim = _grok_panel_shim(GROK_SID)
    shim.inject('hi', GROK_SID, 5, accept_timeout=2)
    shim._observe_from_agent({'jsonrpc': '2.0', 'id': shim.writes[0]['id'],
                              'error': {'code': -32000, 'message': 'model unavailable'}})
    result = shim.await_turn(next(iter(shim.turns)), 1)
    check('an error from the agent is carried back as one',
          result.get('ok') is False and 'model unavailable' in str(result.get('error')),
          str(result))


def test_a_grok_panel_refuses_what_it_cannot_do_without_writing_anything() -> None:
    shim = _grok_panel_shim(GROK_SID)
    refusal = shim.inject('hi', 'some-other-session', 5, accept_timeout=2)
    check('a session this panel does not drive is refused, naming the ones it does',
          refusal.get('accepted') is False and GROK_SID in str(refusal.get('error')),
          str(refusal))

    refusal = shim.inject('fresh reviewer', None, 5, accept_timeout=2, create_new=True)
    check('a conversation that already has history cannot be used for a new one, and the '
          'refusal names it',
          refusal.get('accepted') is False and GROK_SID in str(refusal.get('error'))
          and 'cannot open a new conversation' in str(refusal.get('error')), str(refusal))
    check('nothing was written to either', shim.writes == [] and shim.panel_lines == [])

    empty = _grok_panel_shim(GROK_SID, has_conversation=False)
    result = empty.inject('fresh reviewer', None, 5, accept_timeout=2, create_new=True)
    check('an empty session is the one a new conversation goes into',
          result.get('accepted') is True and result.get('wasCreated') is True, str(result))

    nothing = _grok_panel_shim()
    refusal = nothing.inject('hi', None, 5, accept_timeout=2)
    check('a panel that has opened no session has nowhere to put a message',
          refusal.get('accepted') is False, str(refusal))

    busy = _grok_panel_shim(GROK_SID)
    busy._observe_from_client({'jsonrpc': '2.0', 'id': 9, 'method': 'session/prompt',
                               'params': {'sessionId': GROK_SID, 'prompt': []}})
    busy._wait_for_idle = lambda session_id, deadline: False
    refusal = busy.inject('hi', GROK_SID, 5, accept_timeout=1)
    check('a session in the middle of the human\'s turn is busy, and nothing is written',
          'busy with another turn' in str(refusal.get('error')) and busy.writes == [],
          str(refusal))
    check('which the bridge retries rather than reports as a failure',
          any(signal in refusal['error'] for signal in bridge.PEER_BUSY_SIGNALS))

    twice = _grok_panel_shim(GROK_SID)
    twice.inject('one', GROK_SID, 5, accept_timeout=1)
    second = twice.inject('two', GROK_SID, 5, accept_timeout=1)
    check('a second bridged message waits its turn instead of sharing one',
          second.get('accepted') is False and len(twice.writes) == 1, str(second))


def test_a_grok_human_typing_during_a_bridged_turn_keeps_the_session_busy() -> None:
    shim = _grok_panel_shim(GROK_SID)
    shim.inject('bridged', GROK_SID, 5, accept_timeout=1)
    injected_id = shim.writes[0]['id']
    shim._observe_from_client({'jsonrpc': '2.0', 'id': 11, 'method': 'session/prompt',
                               'params': {'sessionId': GROK_SID, 'prompt': []}})
    shim._observe_from_agent({'jsonrpc': '2.0', 'id': injected_id, 'result': {}})
    check('the bridged turn ending does not free a session the human has queued a prompt in',
          shim.sessions[GROK_SID].is_turn_active is True)
    shim._observe_from_agent({'jsonrpc': '2.0', 'id': 11, 'result': {}})
    check('it is free once theirs is answered too', shim.sessions[GROK_SID].is_turn_active is False)


def test_a_grok_panel_says_when_a_turn_is_waiting_for_a_click() -> None:
    shim = _grok_panel_shim(GROK_SID)
    shim.inject('run the tests', GROK_SID, 5, accept_timeout=1)
    shim._observe_from_agent({'jsonrpc': '2.0', 'id': 40, 'method': 'session/request_permission',
                              'params': {'sessionId': GROK_SID,
                                         'toolCall': {'title': 'run_terminal_command'}}})
    approval = shim.status()['sessions'][0]['awaiting_approval']
    check('a permission prompt the agent has put to the human is reported, with what it is for',
          approval is not None and approval['tool'] == 'run_terminal_command', str(approval))
    shim._observe_from_client({'jsonrpc': '2.0', 'id': 40, 'result': {
        'outcome': {'outcome': 'selected', 'optionId': 'allow'}}})
    check('and cleared when the human answers it',
          shim.status()['sessions'][0]['awaiting_approval'] is None)


def test_grok_is_treated_as_a_panel_of_one_conversation() -> None:
    """A Grok panel drives the session it was started for, as a Claude one does: with nothing
    named it must not be sent to open a new conversation and left to hand the message to
    whichever one happens to be newest."""
    from cross_agent_mcp import uihook
    seen = {}

    def send(text, ui_shim, session_id, timeout, cwd=None, title=None, accept_timeout=None,
             create_new=False):
        seen['create_new'] = create_new
        return {'ok': True, 'reply': 'r', 'sessionId': 'sid-1', 'accepted': True,
                'wasCreated': create_new}

    originals = (uihook.send, bridge._live_session_ids)
    uihook.send = send
    bridge._live_session_ids = lambda agent: set()
    try:
        bridge._call_via_panel('hi', None, {'socket': '/s'}, 600, '/w', target_agent='grok')
        check('no session named: a Grok panel is not asked to open a new conversation',
              seen['create_new'] is False, str(seen))
        bridge._call_via_panel('hi', None, {'socket': '/s'}, 600, '/w', target_agent='codex')
        check('while a Codex panel still is, as before', seen['create_new'] is True, str(seen))
    finally:
        (uihook.send, bridge._live_session_ids) = originals
    check('a session the bridge chooses the id of is one Claude, Grok and OpenCode have',
          set(bridge.PREASSIGNS_SESSION_ID) == {'claude', 'grok', 'opencode'})


def test_a_cli_turn_that_ran_quickly_is_not_reported_as_undelivered() -> None:
    """A CLI delivery is never `accepted` - only a panel says so - so a turn that finished inside
    the early-failure window looked exactly like one that failed inside it. Grok answers in
    seconds, and the receipt told the caller its message had not been delivered, and to send it
    again, while the answer was already on its way."""
    now = time.time()

    def job(state):
        made = outbox.Job(target_agent='grok', target_session_id='g1', payload='p', run_cwd='/w',
                          pin_cwd='/w', env={}, timeout=5, ui_shim=None, title='t',
                          conversation_id='conv_x', hop=1, sender_agent='claude',
                          sender_session_id='c1', wants_reply=True, summary='s',
                          delivery_id='req_1_aaaaaa', kind=outbox.KIND_REQUEST)
        made.state = state
        made.started_at = now
        made.finished_at = now + 2
        made.report_failures_until = now + 8
        return made

    check('a turn that was answered within the window is not a failure to report',
          job(outbox.STATE_DELIVERED).is_failure_reportable_synchronously() is False)
    check('one that failed within it still is, so the caller hears of it directly',
          job(outbox.STATE_FAILED).is_failure_reportable_synchronously() is True)
    late = job(outbox.STATE_FAILED)
    late.finished_at = now + 20
    check('and one that failed after the caller stopped listening is left to the notice',
          late.is_failure_reportable_synchronously() is False)
    accepted = job(outbox.STATE_FAILED)
    accepted.accepted_at = now + 1
    check('nor is one the peer had already taken',
          accepted.is_failure_reportable_synchronously() is False)


# ------------------------- a shim whose socket is unreachable is repaired, not routed around
#
# A listener that stays alive while every connect to its pathname is refused used to be
# invisible: the shim, its agent and its registration all looked fine, the bridge quietly lost
# the route, and the message was resumed over the CLI - a second writer beside the panel that
# still held the conversation. These checks use a real shim with a real listener and watchdog,
# and no agent behind it.

class _LiveShim(panel.PanelShim):
    """A shim with a listener, a watchdog and a registration, hosting sessions it is told of."""

    agent = config.AGENT_CODEX

    def __init__(self, sessions=('sid-held',)) -> None:
        super().__init__([], [])
        self.sessions = list(sessions)
        self.seen = []
        self.turn = None

    def status(self):
        with self.state_lock:
            sessions = [{'session_id': s, 'thread_id': s} for s in self.sessions]
        return {'ok': True, 'agent': self.agent, 'pid': os.getpid(), 'sessions': sessions,
                'threads': sessions, 'last_user_activity': 0.0, 'can_create_session': True}

    def inject(self, text, session_id, timeout, cwd=None, title=None, accept_timeout=None,
               create_new=False):
        self.seen.append(text)
        self.turn = panel.Turn(session_id, False)
        self.turn.accept()
        return self.settle(self.turn)

    def reply_of(self, turn):
        return 'the answer'


_PANEL_TIMING = ('LISTENER_CHECK_SECONDS', 'LISTENER_RECHECK_SECONDS', 'LISTENER_PROBE_SECONDS',
                 'ACCEPT_POLL_SECONDS')


@contextlib.contextmanager
def _live_panel(sessions=('sid-held',), directories=None, start=True):
    """A running `_LiveShim` with everything it writes inside a temporary directory.

    The loops are sped up so that a repair takes a fraction of a second, and the bridge-side
    waits with them. Short directory names: a unix socket path may not exceed 104 bytes.
    `directories` replaces the list of places a listener may be bound, as a callable taking the
    temporary root; by default only the two configured ones, never the user's real temp dir.
    `start=False` hands back a shim that has nothing running yet, for a test that drives it
    one step at a time.
    """
    from cross_agent_mcp import uihook
    saved = {name: getattr(panel, name) for name in _PANEL_TIMING}
    saved_paths = (panel.REGISTRY_DIR, uihook.REGISTRY_DIR, panel.SOCKET_DIR,
                   config.FALLBACK_RUNTIME_DIR, uihook.REPAIR_GRACE_SECONDS,
                   uihook.REPAIR_POLL_SECONDS, panel.socket_directories)
    shim = None
    with tempfile.TemporaryDirectory(prefix='xa-') as root:
        panel.REGISTRY_DIR = uihook.REGISTRY_DIR = root + '/panels/'
        panel.SOCKET_DIR = root + '/run'
        config.FALLBACK_RUNTIME_DIR = root + '/fallback/'
        panel.socket_directories = (
            (lambda: directories(root)) if directories else
            (lambda: [panel.SOCKET_DIR.rstrip('/'), config.FALLBACK_RUNTIME_DIR.rstrip('/')]))
        panel.LISTENER_CHECK_SECONDS = 0.1
        panel.LISTENER_RECHECK_SECONDS = 0.05
        panel.LISTENER_PROBE_SECONDS = 1.0
        panel.ACCEPT_POLL_SECONDS = 0.1
        uihook.REPAIR_GRACE_SECONDS = 10
        uihook.REPAIR_POLL_SECONDS = 0.05
        try:
            shim = _LiveShim(sessions)
            if start:
                shim.start_side_channel()
            yield shim
        finally:
            if shim is not None:
                shim.unregister()
            for name, value in saved.items():
                setattr(panel, name, value)
            (panel.REGISTRY_DIR, uihook.REGISTRY_DIR, panel.SOCKET_DIR,
             config.FALLBACK_RUNTIME_DIR, uihook.REPAIR_GRACE_SECONDS,
             uihook.REPAIR_POLL_SECONDS, panel.socket_directories) = saved_paths


def _wait_for(condition, seconds: float = 10.0) -> bool:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.02)
    return condition()


def _registration_of(shim) -> dict:
    with open(shim.registry_path, 'r', encoding='utf-8') as f:
        record = json.load(f)
    record['registry_path'] = shim.registry_path
    return record


def _status_ok(shim) -> bool:
    from cross_agent_mcp import uihook
    try:
        return bool(uihook.read_status(_registration_of(shim)).get('ok'))
    except Exception:
        return False


def _connect_error(path: str):
    """What a connect to this pathname says, as an errno name - or None if it connected."""
    import socket
    probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    probe.settimeout(2)
    try:
        probe.connect(path)
        return None
    except OSError as e:
        return errno.errorcode.get(e.errno, str(e))
    finally:
        probe.close()


def _dead_pid() -> int:
    """A pid that belonged to a process which has exited."""
    import subprocess
    child = subprocess.Popen([sys.executable, '-c', 'pass'])
    child.wait()
    return child.pid


def _write_registration(directory: str, name: str, **fields) -> str:
    os.makedirs(directory, exist_ok=True)
    record = {'agent': 'codex', 'pid': os.getpid(), 'ancestors': [], 'sessions': [],
              'started_at': time.time(), 'host': panel.NODE_NAME, 'boot': panel.boot_session(),
              **fields}
    path = directory + name + '.json'
    with open(path, 'w', encoding='utf-8') as f:
        json.dump(record, f)
    return path


def _break_listener_like_the_report(path: str) -> None:
    """Unlink the bound pathname, then bind and close a second socket at the same name.

    The original listener stays alive and the path still exists, and a connect is refused:
    the state the report found on an NFS home directory, with no NFS needed to make it.
    """
    import socket
    os.unlink(path)
    stale = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    stale.bind(path)
    stale.close()


def test_a_shim_socket_is_node_local_owner_only_and_registered_with_its_host() -> None:
    from cross_agent_mcp import uihook
    with _live_panel() as shim:
        record = _registration_of(shim)
        check('the socket is bound outside the state tree that the registration lives in',
              record['socket'].startswith(panel.SOCKET_DIR + '/')
              and not record['socket'].startswith(panel.REGISTRY_DIR), record['socket'])
        check('in a directory only its owner can enter, and the socket itself is 0600',
              _mode(panel.SOCKET_DIR) == 0o700 and _mode(record['socket']) == 0o600,
              f'{oct(_mode(panel.SOCKET_DIR))} {oct(_mode(record["socket"]))}')
        check('the registration names its host, its boot, its instance and the sessions it holds',
              record.get('host') == panel.NODE_NAME and record.get('boot') == panel.boot_session()
              and record.get('instance') == shim.instance_id
              and record.get('sessions') == ['sid-held'], str(record))
        check('and the kernel\'s boot id can be read here at all, or the hostname is all there is',
              panel.boot_session() is None or len(panel.boot_session()) >= 16,
              str(panel.boot_session()))
        check('and the registration stays owner-only too', _mode(shim.registry_path) == 0o600)
        check('the socket answers', _status_ok(shim))
        check('and a shim that says so is one the bridge will wait for',
              uihook.is_self_repairing(record))

        shim.unregister()
        check('a shim that exits takes its registration and its socket with it',
              not os.path.exists(shim.registry_path) and not os.path.exists(record['socket']))
        time.sleep(0.5)
        check('and is not brought back by its own watchdog afterwards',
              not os.path.exists(shim.registry_path) and not os.path.exists(record['socket'])
              and shim._listener is None)


def test_the_socket_directory_is_chosen_local_and_refused_when_it_is_not_ours() -> None:
    with _environ(CROSS_AGENT_RUNTIME_DIR='/x/explicit', XDG_RUNTIME_DIR='/run/user/1'):
        check('an explicit setting wins', config._default_runtime_dir() == '/x/explicit')
    with _environ(CROSS_AGENT_RUNTIME_DIR=None, XDG_RUNTIME_DIR='/run/user/1'):
        check('then the login session\'s runtime directory',
              config._default_runtime_dir() == '/run/user/1/cross-agent',
              config._default_runtime_dir())
    with _environ(CROSS_AGENT_RUNTIME_DIR=None, XDG_RUNTIME_DIR=None):
        check('else a short directory in /tmp named for the user, never a shared name',
              config._default_runtime_dir() == f'/tmp/cross-agent-{os.getuid()}',
              config._default_runtime_dir())
    with _environ(CROSS_AGENT_RUNTIME_DIR=None, XDG_RUNTIME_DIR='relative/path'):
        check('a relative runtime directory is not trusted',
              config._default_runtime_dir().startswith('/tmp/'))

    with tempfile.TemporaryDirectory(prefix='xa-') as root:
        loose = root + '/loose'
        os.makedirs(loose, mode=0o755)
        os.chmod(loose, 0o755)
        config.secure_runtime_dir(loose)
        check('a directory of ours that is too open is tightened', _mode(loose) == 0o700,
              oct(_mode(loose)))

        target = root + '/target'
        os.makedirs(target)
        os.chmod(target, 0o755)
        link = root + '/link'
        os.symlink(target, link)
        for label, path in (('a symlink', link), ('a file', root + '/file')):
            if label == 'a file':
                open(path, 'w').close()
            try:
                config.secure_runtime_dir(path)
                refused = False
            except OSError:
                refused = True
            check(f'{label} is refused rather than followed', refused)
        check('and the directory a symlink pointed at was not re-moded through it',
              _mode(target) == 0o755, oct(_mode(target)))

        try:
            config.secure_runtime_dir(config.CLAUDE_HOME_DIR)
            protected = False
        except ValueError:
            protected = True
        check('an agent\'s own directory is never turned into one', protected)


def test_a_listener_replaced_by_a_dead_socket_is_rebuilt_and_loses_nothing() -> None:
    """The reported case: the pathname exists, the listener is alive, a connect is refused."""
    from cross_agent_mcp import uihook
    with _live_panel() as shim:
        record = _registration_of(shim)
        pid, instance, first_listener = os.getpid(), shim.instance_id, shim._listener

        # a turn the bridge has been handed, and not yet collected
        accepted = uihook.send('hello', record, 'sid-held', 5, accept_timeout=2)
        check('a message is accepted before the break',
              accepted.get('pending') is True and accepted.get('accepted') is True
              and shim.seen == ['hello'], str(accepted))

        _break_listener_like_the_report(record['socket'])
        check('the state is the reported one: the path exists and a connect is refused',
              os.path.exists(record['socket'])
              and _connect_error(record['socket']) in ('ECONNREFUSED',),
              str(_connect_error(record['socket'])))

        check('the shim repairs it by itself', _wait_for(lambda: _status_ok(shim)))
        check('with a new listener, in the same process, as the same shim',
              shim._listener is not first_listener and os.getpid() == pid
              and shim.instance_id == instance)
        check('still hosting the conversation it had', shim.status()['sessions'][0]['session_id']
              == 'sid-held')

        shim.turn.finish()
        collected = uihook.await_turn(_registration_of(shim), accepted['injectionId'], 5)
        check('and the turn accepted before the break is collected after it',
              collected.get('ok') is True and collected.get('reply') == 'the answer',
              str(collected))
        check('with the message having reached the agent once, not again', shim.seen == ['hello'])


def test_a_missing_socket_pathname_is_rebuilt() -> None:
    with _live_panel() as shim:
        record = _registration_of(shim)
        os.unlink(record['socket'])
        check('with its pathname gone, the shim is unreachable but registered and alive',
              _connect_error(record['socket']) == 'ENOENT' and os.path.exists(shim.registry_path))
        check('it comes back by itself', _wait_for(lambda: _status_ok(shim)))
        check('under the same pathname, owner-only', _registration_of(shim)['socket']
              == record['socket'] and _mode(record['socket']) == 0o600)


def test_a_missing_runtime_directory_is_rebuilt() -> None:
    with _live_panel() as shim:
        record = _registration_of(shim)
        shutil.rmtree(panel.SOCKET_DIR)
        check('with the whole runtime directory gone, nothing answers',
              _connect_error(record['socket']) == 'ENOENT')
        check('the shim makes the directory again and listens in it',
              _wait_for(lambda: _status_ok(shim)))
        check('as a private directory', _mode(panel.SOCKET_DIR) == 0o700,
              oct(_mode(panel.SOCKET_DIR)))


def test_a_listener_that_failed_inside_the_shim_is_replaced() -> None:
    """A failed accept used to end the loop, leaving a registered shim with nothing listening."""
    with _live_panel() as shim:
        shim._listener.close()
        check('the accept loop dying with its listener is noticed and repaired',
              _wait_for(lambda: _status_ok(shim)))


def test_a_runtime_directory_that_cannot_be_used_moves_the_socket_and_says_so() -> None:
    with _live_panel() as shim:
        original = _registration_of(shim)['socket']
        shutil.rmtree(panel.SOCKET_DIR)
        open(panel.SOCKET_DIR, 'w').close()   # a file where the directory has to be
        check('the shim carries on from the fallback directory',
              _wait_for(lambda: _status_ok(shim)))
        moved = _registration_of(shim)['socket']
        check('and its registration names the new socket, which is what the bridge reads',
              moved != original and moved.startswith(config.FALLBACK_RUNTIME_DIR.rstrip('/') + '/'),
              f'{original} -> {moved}')
        check('in a private directory', _mode(os.path.dirname(moved)) == 0o700)


def test_the_registration_follows_the_sessions_and_is_restored_if_it_is_lost() -> None:
    with _live_panel(('sid-one',)) as shim:
        check('it starts out listing what the shim hosts',
              _registration_of(shim)['sessions'] == ['sid-one'])
        with shim.state_lock:
            shim.sessions.append('sid-two')
        check('a conversation opened later is published within a moment',
              _wait_for(lambda: _registration_of(shim)['sessions'] == ['sid-one', 'sid-two']))

        os.unlink(shim.registry_path)
        check('a registration removed from under the shim - by an older bridge that took a '
              'missing socket for a dead panel, say - is written again',
              _wait_for(lambda: os.path.exists(shim.registry_path)))


def test_a_live_shim_without_a_socket_stays_registered_and_a_dead_one_is_cleaned_up() -> None:
    import socket
    from cross_agent_mcp import uihook
    with _live_panel() as shim:
        shim.unregister()
        directory = panel.REGISTRY_DIR
        alive = _write_registration(directory, 'codex-alive', socket=directory + 'gone.sock',
                                    host=panel.NODE_NAME)
        stale_socket = directory + 'left-behind.sock'
        leftover = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        leftover.bind(stale_socket)
        leftover.close()
        dead = _write_registration(directory, 'codex-dead', pid=_dead_pid(),
                                   socket=stale_socket, host=panel.NODE_NAME)
        not_a_socket = directory + 'precious.txt'
        open(not_a_socket, 'w').write('keep')
        dead_pointing_at_file = _write_registration(
            directory, 'codex-dead-file', pid=_dead_pid(), socket=not_a_socket)

        listed = {s['registry_path'] for s in uihook.list_shims('codex')}
        check('a live process whose socket is missing is still listed - it is not a closed panel',
              alive in listed and os.path.exists(alive))
        check('a registration of a dead process is removed',
              dead not in listed and not os.path.exists(dead))
        check('with the socket it left behind', not os.path.exists(stale_socket))
        check('but a registration cannot make the bridge delete what is not a socket',
              dead_pointing_at_file not in listed and os.path.exists(not_a_socket))


def test_registrations_of_other_machines_are_ignored_and_left_alone() -> None:
    """A home directory shared between nodes holds every node's registrations."""
    from cross_agent_mcp import uihook
    with _live_panel() as shim:
        shim.unregister()
        directory = panel.REGISTRY_DIR
        elsewhere = dict(host='another-node.example', boot='boot-of-another-node',
                         socket='/nowhere/a.sock', sessions=['sid-held'])
        foreign_alive_looking = _write_registration(directory, 'codex-foreign-a', **elsewhere)
        foreign_dead_looking = _write_registration(
            directory, 'codex-foreign-b', **{**elsewhere, 'pid': _dead_pid()})
        listed = {s['registry_path'] for s in uihook.list_shims('codex')}
        check('another node\'s registration is not read as a panel of this one, whichever way '
              'its pid happens to look here',
              foreign_alive_looking not in listed and foreign_dead_looking not in listed)
        check('and is not deleted - the pid that looks dead here may be alive over there',
              os.path.exists(foreign_alive_looking) and os.path.exists(foreign_dead_looking))
        check('and another node\'s shim is never named as the holder of a session',
              uihook.find_unreachable_owner('codex', 'sid-held') is None)

        earlier_boot = _write_registration(
            directory, 'codex-earlier-boot', boot='boot-before-the-last-reboot',
            socket='/nowhere/b.sock', sessions=['sid-held'])
        check('a record left by an earlier boot of this machine is not a live panel either, '
              'even though its pid may well be in use again',
              earlier_boot not in {s['registry_path'] for s in uihook.list_shims('codex')}
              and uihook.find_unreachable_owner('codex', 'sid-held') is None)

        renamed = _write_registration(directory, 'codex-renamed', host='name-from-another-network',
                                      socket='/nowhere/c.sock')
        check('but a hostname that changed since the shim started - a laptop on another network - '
              'does not make this machine\'s own shim foreign',
              renamed in {s['registry_path'] for s in uihook.list_shims('codex')})

        no_boot_elsewhere = _write_registration(directory, 'codex-hostonly-a', boot=None,
                                                host='another-node.example',
                                                socket='/nowhere/d.sock')
        no_boot_here = _write_registration(directory, 'codex-hostonly-b', boot=None,
                                           socket='/nowhere/e.sock')
        legacy = _write_registration(directory, 'codex-legacy', boot=None, host=None,
                                     socket='/nowhere/f.sock')
        listed = {s['registry_path'] for s in uihook.list_shims('codex')}
        check('with no boot id recorded, the hostname decides',
              no_boot_elsewhere not in listed and no_boot_here in listed)
        check('and a registration from before either was recorded is read as it always was',
              legacy in listed)


def test_a_reused_pid_is_not_taken_for_an_unreachable_panel() -> None:
    from cross_agent_mcp import uihook
    age = panel.process_age_seconds(os.getpid()) or 0
    with _live_panel() as shim:
        shim.unregister()
        directory = panel.REGISTRY_DIR
        # the registration claims to be an hour older than this process, so the process behind
        # the pid started after the shim that wrote it was gone: the pid was handed on
        reused = _write_registration(directory, 'codex-reused', host=panel.NODE_NAME,
                                     socket=directory + 'x.sock', instance='i', sessions=['sid-h'],
                                     started_at=time.time() - age - 3600)
        check('a process younger than the registration it supposedly wrote is not that shim',
              uihook.find_unreachable_owner('codex', 'sid-h') is None)
        check('and its registration is cleaned up', not os.path.exists(reused))

        same = _write_registration(directory, 'codex-same', host=panel.NODE_NAME,
                                   socket=directory + 'y.sock', instance='i', sessions=['sid-h'],
                                   started_at=time.time() - age + 1)
        owner = uihook.find_unreachable_owner('codex', 'sid-h')
        check('one that started when the registration says it did is', owner is not None
              and owner.get('pid') == os.getpid() and os.path.exists(same), str(owner))

        no_start = _write_registration(directory, 'codex-nostart', host=panel.NODE_NAME,
                                       socket=directory + 'z.sock', instance='i',
                                       sessions=['sid-n'])
        with open(no_start, 'r+') as f:
            record = json.load(f)
            record.pop('started_at')
            f.seek(0)
            f.truncate()
            json.dump(record, f)
        check('a registration that cannot be checked is never called stale',
              uihook.find_unreachable_owner('codex', 'sid-n') is not None)


def test_process_age_is_read_from_ps_in_every_format_it_prints() -> None:
    import subprocess
    original = panel.subprocess.run

    class Completed:
        def __init__(self, out, code=0):
            self.stdout, self.returncode = out, code

    try:
        for printed, expected in (('05:07\n', 307.0), ('  01:02:03', 3723.0),
                                  ('1-02:03:04', 93784.0), ('12-00:00:01', 12 * 86400 + 1.0)):
            panel.subprocess.run = lambda *a, _p=printed, **kw: Completed(_p)
            check(f'ps printing {printed.strip()!r} is {expected}s',
                  panel.process_age_seconds(1) == expected, str(panel.process_age_seconds(1)))
        panel.subprocess.run = lambda *a, **kw: Completed('', 1)
        check('a process ps does not know has no age', panel.process_age_seconds(1) is None)
        panel.subprocess.run = lambda *a, **kw: Completed('garbage')
        check('and neither has output that is not an age', panel.process_age_seconds(1) is None)
    finally:
        panel.subprocess.run = original


def test_a_session_held_by_an_unreachable_panel_is_not_resumed_over_the_cli() -> None:
    from cross_agent_mcp import uihook
    held = {'session_id': 'sid-held', 'cwd': '/w', 'source': 'index'}
    originals = (uihook.is_enabled, discovery.find_session, discovery.find_active_session,
                 uihook.REPAIR_GRACE_SECONDS, uihook.REPAIR_POLL_SECONDS,
                 uihook.process_ancestry)
    uihook.is_enabled = lambda: True
    # every panel lookup walks the real process tree with `ps`; nothing here depends on it
    uihook.process_ancestry = lambda pid, depth=12: [1]
    discovery.find_session = lambda agent, session_id: {**held, 'session_id': session_id}
    discovery.find_active_session = lambda *a, **kw: dict(held)
    age = panel.process_age_seconds(os.getpid()) or 0
    try:
        with _live_panel() as shim:
            shim.unregister()
            directory = panel.REGISTRY_DIR
            # the wait for a repair that is never coming, kept short; set here because the
            # fixture above sets its own
            uihook.REPAIR_GRACE_SECONDS = 0.3

            def resolve(session_id='sid-held'):
                try:
                    return bridge._resolve_target('codex', session_id, 'cwd', '/w', False, [])
                except bridge.BridgeError as e:
                    return e

            def registration(name, **fields):
                return _write_registration(
                    directory, name, host=panel.NODE_NAME, instance='i',
                    socket=directory + name + '.sock', started_at=time.time() - age + 1, **fields)

            outcome = resolve()
            check('with no panel process holding it, the session is resumed over the CLI',
                  isinstance(outcome, dict) and not outcome.get('ui_shim'), str(outcome))

            holder = registration('codex-holder', sessions=['sid-held'])
            outcome = resolve()
            check('a live panel process that holds it but cannot be reached is not bypassed',
                  isinstance(outcome, bridge.BridgeError), str(outcome))
            message = str(outcome)
            check('the sender is told nothing was sent, and why the CLI was not used',
                  'Nothing was sent' in message and 'active writer' in message
                  and 'sid-held' in message, message)

            outcome = resolve(None)
            check('nor is it when nothing named the session and the most recent one was held',
                  isinstance(outcome, bridge.BridgeError), str(outcome))

            outcome = resolve('sid-someone-else')
            check('a session that panel does not hold is unaffected',
                  isinstance(outcome, dict) and not outcome.get('ui_shim'), str(outcome))

            os.unlink(holder)
            registration('codex-old', sessions=[])
            outcome = resolve()
            check('a panel process that does not list its sessions - one from before it did - '
                  'blocks nothing, since nothing is known about what it holds',
                  isinstance(outcome, dict), str(outcome))

            os.unlink(directory + 'codex-old.json')
            _write_registration(directory, 'codex-gone', host=panel.NODE_NAME, instance='i',
                                pid=_dead_pid(), socket=directory + 'gone.sock',
                                sessions=['sid-held'])
            outcome = resolve()
            check('and a panel process that has exited holds nothing at all',
                  isinstance(outcome, dict) and not outcome.get('ui_shim'), str(outcome))

            uihook.is_enabled = lambda: False
            registration('codex-holder2', sessions=['sid-held'])
            outcome = resolve()
            check('with the panel hook switched off the CLI is what was asked for',
                  isinstance(outcome, dict), str(outcome))
    finally:
        (uihook.is_enabled, discovery.find_session, discovery.find_active_session,
         uihook.REPAIR_GRACE_SECONDS, uihook.REPAIR_POLL_SECONDS,
         uihook.process_ancestry) = originals


def test_a_message_sent_while_the_listener_is_down_waits_for_it_and_arrives_once() -> None:
    from cross_agent_mcp import uihook
    originals = (uihook.is_enabled, discovery.find_session)
    uihook.is_enabled = lambda: True
    discovery.find_session = lambda agent, session_id: {'session_id': 'sid-held', 'cwd': '/w'}
    try:
        with _live_panel() as shim:
            record = _registration_of(shim)
            _break_listener_like_the_report(record['socket'])
            target = bridge._resolve_target('codex', 'sid-held', 'cwd', '/w', False, [])
            check('resolving the session waits for the repair and finds the panel again',
                  bool((target or {}).get('ui_shim')) and target.get('source') == 'ide-panel',
                  str(target))

            _break_listener_like_the_report(_registration_of(shim)['socket'])
            sent = uihook.send('second', record, 'sid-held', 5, accept_timeout=2)
            check('and a send that finds it down rides the rebuild out',
                  sent.get('accepted') is True and sent.get('pending') is True, str(sent))
            check('the message reached the agent exactly once', shim.seen == ['second'],
                  str(shim.seen))
    finally:
        uihook.is_enabled, discovery.find_session = originals


def test_a_panel_that_cannot_repair_itself_is_not_waited_for() -> None:
    from cross_agent_mcp import uihook
    saved = (uihook.REPAIR_GRACE_SECONDS, uihook.REPAIR_POLL_SECONDS)
    uihook.REPAIR_GRACE_SECONDS, uihook.REPAIR_POLL_SECONDS = 5, 0.05
    try:
        with tempfile.TemporaryDirectory(prefix='xa-') as root:
            gone = root + '/none.sock'
            legacy = {'agent': 'codex', 'pid': os.getpid(), 'socket': gone}
            began = time.monotonic()
            answer = uihook.send('x', legacy, 'sid', 5)
            check('a shim from before self-repair is refused at once, as it always was',
                  time.monotonic() - began < 1.0 and answer.get('accepted') is False
                  and 'panel shim unreachable' in str(answer.get('error')), str(answer))

            exited = {**legacy, 'pid': _dead_pid(), 'instance': 'i'}
            began = time.monotonic()
            answer = uihook.send('x', exited, 'sid', 5)
            check('one whose process has exited is not waited for either',
                  time.monotonic() - began < 1.0 and answer.get('accepted') is False, str(answer))

            began = time.monotonic()
            answer = uihook.await_turn(exited, 'inj', 5)
            check('and a collection from it fails promptly, marked as a transport failure',
                  time.monotonic() - began < 1.0 and answer.get('is_transport_error') is True,
                  str(answer))
    finally:
        uihook.REPAIR_GRACE_SECONDS, uihook.REPAIR_POLL_SECONDS = saved


def test_an_unreachable_panel_is_reported_rather_than_silently_skipped() -> None:
    from cross_agent_mcp import uihook
    originals = (uihook.is_enabled,)
    uihook.is_enabled = lambda: True
    age = panel.process_age_seconds(os.getpid()) or 0
    try:
        with _live_panel() as shim:
            check('a healthy panel is not listed as unreachable',
                  uihook.unreachable_shims('codex') == [])
            shim.unregister()
            directory = panel.REGISTRY_DIR
            _write_registration(directory, 'codex-silent', host=panel.NODE_NAME, instance='i',
                                socket=directory + 'silent.sock', sessions=['sid-held'],
                                started_at=time.time() - age + 1)
            found = uihook.unreachable_shims('codex')
            check('a panel whose socket is gone is reported, with the reason',
                  len(found) == 1 and found[0].get('pid') == os.getpid()
                  and 'unreachable_error' in found[0] and found[0].get('sessions') == ['sid-held'],
                  str(found))
            state = bridge.panel_state('codex', 'sid-held')
            check('and the bridge says the session is open in it, not that it is closed',
                  state.get('is_panel_unreachable') is True
                  and state.get('is_open_in_a_panel') is True, str(state))
            check('while a session no panel holds is still reported as not open anywhere',
                  bridge.panel_state('codex', 'sid-nobody').get('is_open_in_a_panel') is False)
    finally:
        (uihook.is_enabled,) = originals


# ---------------------------------------------- what the adversarial review of the change found

def test_a_registration_is_named_for_its_node_so_two_nodes_never_share_a_file() -> None:
    """Registrations share a directory and are named by pid; two nodes can both have pid 4242."""
    saved = panel.boot_session
    with _live_panel() as shim:
        check('the file name carries the node, not only the pid',
              f'-{panel.node_tag()}-{os.getpid()}.json' in shim.registry_path, shim.registry_path)
        here = panel.node_tag()
        panel.boot_session = lambda: 'a-boot-id-of-another-node'
        try:
            elsewhere = panel.node_tag()
        finally:
            panel.boot_session = saved
        check('and another kernel gets another name', here != elsewhere and len(here) == 8)
        check('whatever the hostname, which only decides where there is no boot id',
              panel.node_tag() == here)


def test_a_shim_that_cannot_bind_anywhere_is_still_registered_with_its_sessions() -> None:
    """No listener is not no panel: the process is alive and holds its conversations."""
    from cross_agent_mcp import uihook
    usable = []
    # built by hand: the fixture would start the shim before the directories could be spoiled
    with tempfile.TemporaryDirectory(prefix='xa-') as root:
        open(root + '/blocked', 'w').close()                  # a file where a directory must be
        saved = (panel.REGISTRY_DIR, uihook.REGISTRY_DIR, panel.socket_directories,
                 panel.LISTENER_CHECK_SECONDS, panel.LISTENER_RECHECK_SECONDS,
                 panel.ACCEPT_POLL_SECONDS, panel.LISTENER_PROBE_SECONDS)
        panel.REGISTRY_DIR = uihook.REGISTRY_DIR = root + '/panels/'
        panel.socket_directories = lambda: usable or [root + '/blocked/inside']
        panel.LISTENER_CHECK_SECONDS, panel.LISTENER_RECHECK_SECONDS = 0.1, 0.05
        panel.ACCEPT_POLL_SECONDS, panel.LISTENER_PROBE_SECONDS = 0.1, 1.0
        shim = _LiveShim(('sid-held',))
        try:
            shim.start_side_channel()
            check('with nowhere to bind, the shim is registered all the same',
                  os.path.exists(shim.registry_path)
                  and _registration_of(shim)['sessions'] == ['sid-held'])
            check('with no listener, so it cannot be reached', shim._listener is None
                  and not _status_ok(shim))
            check('which is the state in which the bridge must not resume its sessions',
                  [s['pid'] for s in uihook.registered_holders('codex', 'sid-held')]
                  == [os.getpid()])
            with shim.state_lock:
                shim.sessions.append('sid-two')
            check('and it keeps publishing what it holds while it cannot listen',
                  _wait_for(lambda: _registration_of(shim)['sessions'] == ['sid-held', 'sid-two']))

            usable.append(root + '/run')
            check('as soon as a directory can be used, it listens and says where',
                  _wait_for(lambda: _status_ok(shim)))
            check('in the registration the bridge reads',
                  _registration_of(shim)['socket'] == root + '/run/' + os.path.basename(
                      shim.socket_path))
        finally:
            shim.unregister()
            (panel.REGISTRY_DIR, uihook.REGISTRY_DIR, panel.socket_directories,
             panel.LISTENER_CHECK_SECONDS, panel.LISTENER_RECHECK_SECONDS,
             panel.ACCEPT_POLL_SECONDS, panel.LISTENER_PROBE_SECONDS) = saved


def test_the_places_a_listener_may_be_bound_end_with_ones_that_cannot_be_taken_over() -> None:
    saved = (panel.SOCKET_DIR, config.FALLBACK_RUNTIME_DIR, panel.REGISTRY_DIR,
             tempfile.gettempdir)
    panel.SOCKET_DIR, config.FALLBACK_RUNTIME_DIR = '/a/configured/', '/tmp/cross-agent-7/'
    panel.REGISTRY_DIR = '/state/panels/'
    tempfile.gettempdir = lambda: '/private/var/T'
    try:
        check('the configured directory, the predictable one, the user\'s own temp dir, and '
              'finally where the sockets lived before',
              panel.socket_directories() == [
                  '/a/configured', '/tmp/cross-agent-7',
                  f'/private/var/T/cross-agent-{os.getuid()}', '/state/panels'],
              str(panel.socket_directories()))
        panel.SOCKET_DIR = '/tmp/cross-agent-7'
        check('a directory named twice is tried once',
              panel.socket_directories().count('/tmp/cross-agent-7') == 1)
    finally:
        (panel.SOCKET_DIR, config.FALLBACK_RUNTIME_DIR, panel.REGISTRY_DIR,
         tempfile.gettempdir) = saved


def test_one_failed_thread_start_does_not_end_the_accept_loop() -> None:
    """A process limit can refuse a thread; that used to end the loop and nothing accepted again."""
    real_thread = threading.Thread

    class Flaky(real_thread):
        failures_left = 1

        def start(self):
            target = getattr(self, '_target', None)
            if getattr(target, '__name__', '') == '_serve_client' and Flaky.failures_left:
                Flaky.failures_left -= 1
                raise RuntimeError("can't start new thread")
            super().start()

    with _live_panel() as shim:
        threading.Thread = Flaky
        try:
            check('the connection that could not be given a thread gets no answer',
                  not _status_ok(shim))
            check('and the next one is served - the loop did not end with the failure',
                  _wait_for(lambda: _status_ok(shim), 5))
            check('by the same listener, with nothing rebuilt',
                  shim._acceptor is not None and shim._acceptor.is_alive())
        finally:
            threading.Thread = real_thread


def test_a_dead_accept_thread_is_started_again_by_the_watchdog() -> None:
    with _live_panel() as shim:
        shim._is_stopped = True            # the loop ends at its next pass
        shim._acceptor.join(timeout=5)
        shim._is_stopped = False
        check('the accept thread is gone', not shim._acceptor.is_alive())
        check('and the watchdog brings it back, so the shim answers again',
              _wait_for(lambda: _status_ok(shim)))


def test_a_busy_shim_answers_every_bridge_that_connects_at_once() -> None:
    """A backlog of four turned the fifth simultaneous connect into ECONNREFUSED on macOS."""
    from cross_agent_mcp import uihook
    with _live_panel() as shim:
        record = _registration_of(shim)
        answers, lock = [], threading.Lock()

        def ask():
            result = uihook.read_status(record)
            with lock:
                answers.append(result.get('ok'))

        workers = [threading.Thread(target=ask) for _ in range(48)]
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(timeout=20)
        check('forty-eight simultaneous connects are all answered',
              answers.count(True) == 48, f'{answers.count(True)} of {len(answers)}')
        check('and none of that looked like a broken listener to the watchdog',
              shim._last_repair_failure is None)


def test_a_clock_step_does_not_make_a_live_shim_a_stranger() -> None:
    from cross_agent_mcp import uihook
    saved = uihook.process_start_marker
    now = time.time()
    try:
        uihook.process_start_marker = lambda pid: 'boot:777'
        wild = {'pid': os.getpid(), 'process': 'boot:777', 'started_at': now - 86400 * 400}
        check('where the kernel keeps a start time, the same one is the same process, '
              'however far the wall clock has moved since',
              uihook._is_original_process(wild) is True)
        check('and a different one is not, however well the clocks agree',
              uihook._is_original_process({**wild, 'process': 'boot:123',
                                           'started_at': now}) is False)
        uihook.process_start_marker = lambda pid: None
        age = panel.process_age_seconds(os.getpid()) or 0
        check('with no marker on this side, the wall clocks decide, as before: a registration '
              'older than the process behind its pid is not that process\'s',
              uihook._is_original_process({'pid': os.getpid(), 'process': 'boot:777',
                                           'started_at': now - age - 86400}) is False)
        check('and one that agrees with it is',
              uihook._is_original_process({'pid': os.getpid(), 'process': 'boot:777',
                                           'started_at': now - age + 1}) in (True, None))
    finally:
        uihook.process_start_marker = saved
    mine = panel.process_start_marker(os.getpid())
    check('a marker, where /proc has one, names this process and no other',
          mine is None or (mine == panel.process_start_marker(os.getpid())
                           and mine != panel.process_start_marker(os.getppid())), str(mine))


def test_a_linux_process_start_time_is_read_whatever_the_command_is_called() -> None:
    line = ('1234 (node) S 1 1234 1234 0 -1 4194560 100 0 0 0 1 2 0 0 20 0 1 0 987654 12345678 '
            '123 18446744073709551615 1 1 0 0 0 0 0 0 0 0 0 0 17 3 0 0 0 0 0')
    check('field 22 is the start time', panel.start_time_from_stat(line) == '987654')
    tricky = line.replace('(node)', '(my (odd) prog name)')
    check('a command name with spaces and parentheses does not shift the fields',
          panel.start_time_from_stat(tricky) == '987654')
    check('a line too short to hold it yields nothing, not a wrong answer',
          panel.start_time_from_stat('1234 (x) S 1 2') is None
          and panel.start_time_from_stat('') is None)


def test_containers_on_one_kernel_are_not_each_others_processes() -> None:
    from cross_agent_mcp import uihook
    saved = uihook.boot_session
    uihook.boot_session = lambda: 'one-kernel/pid:[4026531836]'
    try:
        check('a record from this kernel and this process table is ours',
              uihook._is_this_node({'boot': 'one-kernel/pid:[4026531836]', 'host': 'pod-a'}))
        check('one from a container sharing the kernel but not the process table is not, so '
              'its pid is never read as a process of ours nor its record deleted',
              not uihook._is_this_node({'boot': 'one-kernel/pid:[4026532000]', 'host': 'pod-b'}))
        check('and one from another kernel entirely is not either',
              not uihook._is_this_node({'boot': 'another-kernel/pid:[4026531836]'}))
    finally:
        uihook.boot_session = saved
    ns = os.path.exists('/proc/self/ns/pid')
    check('on Linux the identity carries the PID namespace', not ns or '/pid:[' in str(
        panel.boot_session()), str(panel.boot_session()))


def test_a_listener_in_a_registration_is_never_a_relative_path() -> None:
    with _environ(CROSS_AGENT_RUNTIME_DIR='some/relative/run'):
        chosen = config._default_runtime_dir()
        check('a relative runtime directory is made absolute, since every bridge reads the path',
              os.path.isabs(chosen) and chosen.endswith('/some/relative/run'), chosen)


def test_a_registration_from_before_the_node_was_recorded_loses_only_its_record() -> None:
    import socket
    from cross_agent_mcp import uihook
    with _live_panel() as shim:
        shim.unregister()
        directory = panel.REGISTRY_DIR
        left = directory + 'old-style.sock'
        leftover = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        leftover.bind(left)
        leftover.close()
        legacy = _write_registration(directory, 'codex-oldstyle', pid=_dead_pid(), boot=None,
                                     host=None, socket=left)
        uihook.list_shims('codex')
        check('its record goes, as it always did, with a process that is gone', not os.path.exists(legacy))
        check('but the socket it names may be in use by a shim of another machine that shares '
              'this home directory, and is left', os.path.exists(left))


def test_a_holder_that_answers_with_an_error_still_holds_the_session() -> None:
    import socket
    from cross_agent_mcp import uihook
    age = panel.process_age_seconds(os.getpid()) or 0
    with _live_panel() as shim:
        shim.unregister()
        directory = panel.REGISTRY_DIR
        path = directory + 'errs.sock'
        os.makedirs(directory, exist_ok=True)
        server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        server.bind(path)
        server.listen(4)

        def serve():
            while True:
                try:
                    connection, _ = server.accept()
                except OSError:
                    return
                connection.recv(4096)
                connection.sendall(b'{"ok": false, "error": "status exploded"}\n')
                connection.close()

        threading.Thread(target=serve, daemon=True).start()
        try:
            _write_registration(directory, 'codex-erring', instance='i', socket=path,
                                sessions=['sid-erring'], started_at=time.time() - age + 1,
                                process=None)
            owner = uihook.find_unreachable_owner('codex', 'sid-erring')
            check('a live panel whose status call fails is no more usable than one that does not '
                  'answer, and its session is not resumed beside it',
                  owner is not None and 'status exploded' in str(owner.get('unreachable_error')),
                  str(owner))
        finally:
            server.close()


def test_a_retry_does_not_follow_a_pid_that_was_handed_to_another_process() -> None:
    from cross_agent_mcp import uihook
    with tempfile.TemporaryDirectory(prefix='xa-') as root:
        path = root + '/rec.json'
        shim = {'pid': 4242, 'instance': 'the-first', 'socket': '/old.sock', 'registry_path': path}
        with open(path, 'w') as f:
            json.dump({'pid': 4242, 'instance': 'the-first', 'socket': '/moved.sock'}, f)
        check('the same process that has moved its socket is followed',
              uihook._reread_socket(shim)['socket'] == '/moved.sock')
        with open(path, 'w') as f:
            json.dump({'pid': 4242, 'instance': 'someone-else', 'socket': '/theirs.sock'}, f)
        check('a different process with the same pid is not',
              uihook._reread_socket(shim)['socket'] == '/old.sock')


def test_the_receipt_never_waits_for_a_panel_to_be_repaired() -> None:
    from cross_agent_mcp import uihook
    originals = (uihook.is_enabled, uihook.process_ancestry)
    uihook.is_enabled = lambda: True
    uihook.process_ancestry = lambda pid, depth=12: [1]
    age = panel.process_age_seconds(os.getpid()) or 0
    try:
        with _live_panel() as shim:
            shim.unregister()
            _write_registration(panel.REGISTRY_DIR, 'codex-sender', instance='i',
                                socket=panel.REGISTRY_DIR + 's.sock', sessions=['sid-sender'],
                                started_at=time.time() - age + 1, process=None)
            uihook.REPAIR_GRACE_SECONDS = 5
            began = time.monotonic()
            none_yet = bridge._return_shim('codex', 'sid-sender', 'req_x', 'the answer', wait=False)
            check('the receipt asks what is true now and is answered at once',
                  none_yet is None and time.monotonic() - began < 1.0,
                  f'{time.monotonic() - began:.1f}s')
            uihook.REPAIR_GRACE_SECONDS = 0.3
            began = time.monotonic()
            later = bridge._return_shim('codex', 'sid-sender', 'req_x', 'the answer')
            check('an answer on its way back does wait, then gives up without resuming anything',
                  later is None and 0.25 < time.monotonic() - began < 3.0,
                  f'{time.monotonic() - began:.1f}s')
    finally:
        uihook.is_enabled, uihook.process_ancestry = originals


def test_a_session_chosen_by_discovery_is_not_delivered_into_another_window() -> None:
    """Nothing the caller said chose it, so it stays in this window - as every unaddressed pick does."""
    from cross_agent_mcp import uihook
    held = {'session_id': 'sid-held', 'cwd': '/w', 'source': 'index'}
    originals = (uihook.is_enabled, discovery.find_session, discovery.find_active_session)
    uihook.is_enabled = lambda: True
    discovery.find_session = lambda agent, session_id: {**held, 'session_id': session_id}
    discovery.find_active_session = lambda *a, **kw: dict(held)
    try:
        with _live_panel() as shim:
            # a window of its own: no ancestor shared with this process
            record = _registration_of(shim)
            record['ancestors'] = []
            with open(shim.registry_path, 'w', encoding='utf-8') as f:
                json.dump(record, f)
            target = bridge._resolve_target('codex', None, 'cwd', '/w', False, [])
            check('a reachable panel in another window is left to the resume, as it always was',
                  not (target or {}).get('ui_shim') and target.get('selected_by') == 'discovery',
                  str(target))
            named = bridge._resolve_target('codex', 'sid-held', 'cwd', '/w', False, [])
            check('while naming the session reaches it there, as the README says',
                  (named or {}).get('source') == 'ide-panel-other-window', str(named))
    finally:
        uihook.is_enabled, discovery.find_session, discovery.find_active_session = originals


# The cases below came out of comparing this fix with the independent one proposed in pull
# request #29: its listener tests are a second opinion on the same failure, and three things
# in them were not covered here.

def _ask_raw(path: str, payload: dict, timeout: float = 5.0) -> dict:
    """One request on a plain connection, with none of the bridge's retrying around it."""
    import socket
    client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    client.settimeout(timeout)
    try:
        client.connect(path)
        client.sendall((json.dumps(payload) + '\n').encode('utf-8'))
        buffer = b''
        while b'\n' not in buffer:
            chunk = client.recv(65536)
            if not chunk:
                raise ConnectionError('closed without an answer')
            buffer += chunk
        return json.loads(buffer.split(b'\n', 1)[0].decode('utf-8'))
    finally:
        client.close()


def test_a_request_already_accepted_survives_the_listener_being_replaced() -> None:
    """The connection belongs to its own thread, not to the listener that accepted it."""
    from cross_agent_mcp import uihook
    with _live_panel() as shim:
        record = _registration_of(shim)
        accepted = uihook.send('hello', record, 'sid-held', 5, accept_timeout=2)
        answers = []

        def wait_for_the_turn():
            try:
                answers.append(_ask_raw(record['socket'], {
                    'op': 'await', 'injectionId': accepted['injectionId'], 'timeout': 15}, 20))
            except Exception as e:
                answers.append(e)

        waiter = threading.Thread(target=wait_for_the_turn)
        waiter.start()
        time.sleep(0.4)   # connected, and the shim is holding it until the turn is over
        first_listener = shim._listener
        _break_listener_like_the_report(record['socket'])
        check('the listener is replaced while that request is still open',
              _wait_for(lambda: shim._listener is not first_listener and _status_ok(shim)))
        shim.turn.finish()
        waiter.join(timeout=20)
        check('and the request opened before the replacement is answered after it',
              len(answers) == 1 and isinstance(answers[0], dict) and answers[0].get('ok') is True
              and answers[0].get('reply') == 'the answer', str(answers))


def test_a_full_accept_queue_is_not_taken_for_a_dead_listener() -> None:
    """A connect to a full queue is refused on macOS and stalls on Linux - like a dead binding.

    Replacing the listener then would reset every request waiting in it.
    """
    import socket
    saved_backlog = panel.SOCKET_BACKLOG
    panel.SOCKET_BACKLOG = 2
    waiting = []
    try:
        with _live_panel(start=False) as shim:
            shim._open_listener()
            shim.register()
            original = shim._listener
            for _ in range(30):
                client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                client.settimeout(0.3)
                try:
                    client.connect(shim.socket_path)
                    client.sendall(b'{"op": "status"}\n')
                except OSError:
                    client.close()
                    break
                waiting.append(client)
            check('with nothing accepting, the queue fills up and the next connect fails',
                  len(waiting) >= 1 and _connect_error(shim.socket_path) is not None,
                  f'{len(waiting)} queued, {_connect_error(shim.socket_path)}')
            check('so a probe of the shim\'s own pathname reports a failure, as it would for a '
                  'dead one', shim._probe_own_socket() is not None)

            shim._mend_listener()
            check('yet the watchdog leaves that listener, and the requests in it, alone',
                  shim._listener is original and shim._last_repair_failure is None)

            shim._acceptor = shim._start_thread(shim.serve_socket)
            replies = []
            for client in waiting:
                client.settimeout(5)
                try:
                    replies.append(json.loads(client.recv(65536).split(b'\n', 1)[0]).get('ok'))
                except Exception as e:
                    replies.append(type(e).__name__)
            check('and once something accepts, every request that was waiting is answered',
                  replies == [True] * len(waiting), str(replies))

            _break_listener_like_the_report(shim.socket_path)
            shim._mend_listener()
            check('while a dead pathname with nothing queued is still replaced, as before',
                  shim._listener is not original and _status_ok(shim))
            shim.unregister()
    finally:
        panel.SOCKET_BACKLOG = saved_backlog
        for client in waiting:
            client.close()


def test_a_connection_is_closed_whatever_the_request_was() -> None:
    """An empty health-check connection and an oversized request used to leave it to the GC."""

    class Connection:
        def __init__(self, chunks):
            self.chunks, self.closed, self.sent = list(chunks), 0, b''

        def recv(self, size):
            return self.chunks.pop(0) if self.chunks else b''

        def sendall(self, data):
            self.sent += data

        def close(self):
            self.closed += 1

    with _live_panel(start=False) as shim:
        cases = (
            ('one that sends nothing', [], False),
            ('one that never ends its line', [b'x' * (panel.MAX_REQUEST_BYTES + 1)], False),
            ('one that sends something that is not JSON', [b'not json\n'], True),
            ('and an ordinary one', [b'{"op": "ping"}\n'], True),
        )
        for label, chunks, answered in cases:
            connection = Connection(chunks)
            shim._serve_client(connection)
            check(f'{label} is closed, once, '
                  + ('after an answer' if answered else 'with nothing sent back'),
                  connection.closed == 1 and bool(connection.sent) == answered,
                  f'closed={connection.closed} sent={connection.sent[:60]!r}')


def test_a_registration_written_by_the_pull_request_shim_is_not_taken_for_a_local_one() -> None:
    """That shim names its machine `hostname`, where this one says `host` and records the boot."""
    from cross_agent_mcp import uihook
    with _live_panel() as shim:
        shim.unregister()
        directory = panel.REGISTRY_DIR
        elsewhere = dict(boot=None, host=None, hostname='another-node.example',
                         socket='/nowhere/g.sock')
        foreign = _write_registration(directory, 'codex-another-node-1', **elsewhere)
        foreign_dead = _write_registration(directory, 'codex-another-node-2',
                                           **{**elsewhere, 'pid': _dead_pid()})
        here = _write_registration(directory, 'codex-this-node-1', boot=None, host=None,
                                   hostname=panel.NODE_NAME, socket='/nowhere/h.sock')
        listed = {s['registry_path'] for s in uihook.list_shims('codex')}
        check('a registration naming another machine that way is not read as a panel here',
              foreign not in listed and foreign_dead not in listed)
        check('and is left where it is, whichever way its pid looks from this machine',
              os.path.exists(foreign) and os.path.exists(foreign_dead))
        check('while one naming this machine is read like any other of its own', here in listed)

        gone = _write_registration(directory, 'codex-this-node-2', boot=None, host=None,
                                   hostname=panel.NODE_NAME, pid=_dead_pid(),
                                   socket='/nowhere/i.sock')
        uihook.list_shims('codex')
        check('and a dead one of this machine is cleaned up as usual', not os.path.exists(gone))


def _opencode_store(sessions, messages=(), parts=()) -> str:
    """A synthetic OpenCode database: `sessions` are (id, parent, directory, title, created-ms,
    updated-ms, archived) rows, `messages` are (id, session, type, seq, created-ms, updated-ms,
    data) and `parts` are (message-id, session, ordinal, type, created-ms, updated-ms, data)."""
    import sqlite3

    root = tempfile.mkdtemp(prefix='cross-agent-opencode-')
    path = root + '/opencode.db'
    connection = sqlite3.connect(path)
    connection.executescript(
        'CREATE TABLE session_v2 (id text PRIMARY KEY, parent_id text, directory text, '
        'title text, time_created integer NOT NULL, time_updated integer NOT NULL, '
        'time_archived integer);'
        'CREATE TABLE session_message (id text PRIMARY KEY, session_id text NOT NULL, '
        'type text NOT NULL, seq integer NOT NULL, time_created integer NOT NULL, '
        'time_updated integer NOT NULL, data text NOT NULL);'
        'CREATE TABLE session_part (message_id text NOT NULL, session_id text NOT NULL, '
        'ordinal integer NOT NULL, type text NOT NULL, time_created integer NOT NULL, '
        'time_updated integer NOT NULL, data text NOT NULL, '
        'PRIMARY KEY(message_id, ordinal));')
    connection.executemany('INSERT INTO session_v2 VALUES (?,?,?,?,?,?,?)', sessions)
    connection.executemany('INSERT INTO session_message VALUES (?,?,?,?,?,?,?)', messages)
    connection.executemany('INSERT INTO session_part VALUES (?,?,?,?,?,?,?)', parts)
    connection.commit()
    connection.close()
    return path


def test_opencode_sessions_come_from_the_service_database() -> None:
    original = config.OPENCODE_DB_PATH
    now_ms = int(time.time() * 1000)
    path = _opencode_store(
        sessions=[
            # id, parent, directory, title, created, updated, archived
            ('ses_MainKsZ046pI3', None, '/work/project', 'the review session',
             now_ms - 60_000, now_ms, None),
            ('ses_SubAgent00001', 'ses_MainKsZ046pI3', '/work/project', 'a subagent',
             now_ms - 60_000, now_ms, None),
            ('ses_OldArchived02', None, '/work/project', 'retired',
             now_ms - 60_000, now_ms, now_ms),
            ('ses_OtherDir00003', None, '/work/other', 'another directory',
             now_ms - 65_000, now_ms - 5_000, None),
        ],
        messages=[
            ('msg_1', 'ses_MainKsZ046pI3', 'user', 1, now_ms, now_ms,
             json.dumps({'time': {'created': now_ms}, 'text': 'please review'})),
            ('msg_2', 'ses_MainKsZ046pI3', 'assistant', 2, now_ms, now_ms,
             json.dumps({'time': {'created': now_ms, 'completed': now_ms + 100}})),
        ],
        parts=[
            ('msg_2', 'ses_MainKsZ046pI3', 0, 'text', now_ms, now_ms + 100,
             json.dumps({'type': 'text', 'text': 'the review looks good'})),
        ])
    config.OPENCODE_DB_PATH = path
    try:
        listed = discovery.list_opencode_sessions('any', '/work/project', limit=10)
        check('an OpenCode listing names the sessions the service holds',
              [s['session_id'] for s in listed]
              == ['ses_MainKsZ046pI3', 'ses_OtherDir00003'], str(listed))
        check('a subagent session is its parent\'s business, not a target',
              all(s['session_id'] != 'ses_SubAgent00001' for s in listed))
        check('and an archived session stays retired',
              all(s['session_id'] != 'ses_OldArchived02' for s in listed))
        check('a directory scope keeps only its own',
              [s['session_id'] for s in discovery.list_opencode_sessions('cwd', '/work/project')]
              == ['ses_MainKsZ046pI3'])

        found = discovery.find_session('opencode', 'ses_MainKsZ046pI3')
        check('an exact id finds its session, case and all',
              found and found['title'] == 'the review session', str(found))
        check('an OpenCode session names no transcript file of its own',
              found is not None and found.get('path') is None, str(found))
        check('and an id in the wrong case finds nothing, not a near match',
              discovery.find_session('opencode', 'ses_mainksz046pi3') is None)
        check('a ses_ id counts as an id where a uuid would',
              discovery.is_session_id('ses_MainKsZ046pI3')
              and not discovery.is_session_id('ses_../etc'))
        check('an OpenCode id is recognised as its own shape',
              discovery.is_opencode_session_id('ses_abc-123')
              and not discovery.is_opencode_session_id('0f8fad5b-d9cb-469f-a165-70867728950e'))

        turns, is_working = discovery._opencode_turns('ses_MainKsZ046pI3')
        check('a completed assistant message is a turn, its text parts joined',
              turns and turns[0]['text'] == 'the review looks good'
              and turns[0]['written_at'] == (now_ms + 100) / 1000.0, str(turns))
        check('a session whose newest message is unanswered is working',
              discovery._opencode_turns('ses_OtherDir00003')[1] is False)

        progress = discovery.peer_progress('opencode', 'ses_MainKsZ046pI3')
        check('peer progress reads the answer from the database',
              progress and progress['answer'] == 'the review looks good', str(progress))

        # the inactivity watch resets on this, so an unrelated session writing must not
        # move it - the shared write-ahead log would say yes for every session at once
        import sqlite3 as sqlite3_module
        activity = discovery.session_activity('opencode', 'ses_MainKsZ046pI3')
        check('a session activity signature is answered for one session',
              activity is not None and len(activity) == 5, str(activity))
        other = discovery.session_activity('opencode', 'ses_OtherDir00003')
        check('and each session has its own', other is not None and other != activity,
              f'{activity} vs {other}')
        writer = sqlite3_module.connect(path)
        try:
            writer.execute(
                'INSERT INTO session_message VALUES (?,?,?,?,?,?,?)',
                ('msg_99', 'ses_OtherDir00003', 'user', 7, now_ms + 9_000, now_ms + 9_000,
                 json.dumps({'time': {'created': now_ms}, 'text': 'unrelated'})))
            writer.commit()
        finally:
            writer.close()
        check('a write in another OpenCode session does not move this one\'s watch',
              discovery.session_activity('opencode', 'ses_MainKsZ046pI3') == activity
              and discovery.session_activity('opencode', 'ses_OtherDir00003') != other)
        # a subagent's work moves its own row, not the parent's - the quiet stretches a
        # parent shows between events are why the children belong to the signature
        writer = sqlite3_module.connect(path)
        try:
            writer.execute(
                'INSERT INTO session_v2 VALUES (?,?,?,?,?,?,?)',
                ('ses_ChildOfMain', 'ses_MainKsZ046pI3', '/work/project', 'subagent',
                 now_ms, now_ms + 12_000, None))
            writer.commit()
        finally:
            writer.close()
        check("a subagent's write moves the parent's watch, though only its own row changed",
              discovery.session_activity('opencode', 'ses_MainKsZ046pI3') != activity,
              str(discovery.session_activity('opencode', 'ses_MainKsZ046pI3')))
        after_child = discovery.session_activity('opencode', 'ses_MainKsZ046pI3')

        # the term is children, not any other session: bump the existing child's row again
        # and the watch moves with it; bump an unrelated top-level session's row and it
        # does not - a query over any non-self session would pass the earlier check
        writer = sqlite3_module.connect(path)
        try:
            writer.execute('UPDATE session_v2 SET time_updated = ? WHERE id = ?',
                           (now_ms + 20_000, 'ses_ChildOfMain'))
            writer.execute('UPDATE session_v2 SET time_updated = ? WHERE id = ?',
                           (now_ms + 21_000, 'ses_OtherDir00003'))
            writer.commit()
        finally:
            writer.close()
        moved_child = discovery.session_activity('opencode', 'ses_MainKsZ046pI3')
        check('the child term follows the child row it reads',
              moved_child != after_child and moved_child[-1] == now_ms + 20_000,
              str(moved_child))
        check('and an unrelated top-level session still does not move it',
              moved_child == discovery.session_activity('opencode', 'ses_MainKsZ046pI3'))
        check('a session that is not in the store has no activity to watch',
              discovery.session_activity('opencode', 'ses_NoneAnywhere') is None)
        check('and the transcript-file agents are no business of the database read',
              discovery.session_activity('claude', 'ses_MainKsZ046pI3') is None)
    finally:
        config.OPENCODE_DB_PATH = original
        shutil.rmtree(os.path.dirname(path), ignore_errors=True)

    # a newest message with no answer yet: the session is mid-turn
    open_now = _opencode_store(
        sessions=[('ses_WaitingOnAns', None, '/w', None, now_ms - 60_000, now_ms, None)],
        messages=[
            ('msg_9', 'ses_WaitingOnAns', 'user', 1, now_ms, now_ms,
             json.dumps({'time': {'created': now_ms}, 'text': 'go'})),
            ('msg_10', 'ses_WaitingOnAns', 'assistant', 2, now_ms, now_ms,
             json.dumps({'time': {'created': now_ms}})),
        ])
    config.OPENCODE_DB_PATH = open_now
    try:
        turns, is_working = discovery._opencode_turns('ses_WaitingOnAns')
        check('an assistant message without a completion time is a turn still open',
              is_working and not turns, str(turns))
    finally:
        config.OPENCODE_DB_PATH = original
        shutil.rmtree(os.path.dirname(open_now), ignore_errors=True)

    check('no database means no sessions, not an error',
          discovery.list_opencode_sessions('any', '/w') == []
          and discovery.find_session('opencode', 'ses_NoneAnywhere') is None)


def test_the_opencode_run_parser_takes_the_last_message_that_spoke() -> None:
    original = (bridge._run_cli, opencode.active_session_ids)
    stdin_seen = []

    def fake_run_cli(command, cwd, env, timeout, stdin_text=None):
        stdin_seen.append(stdin_text)
        return __import__('subprocess').CompletedProcess(
            command, 0,
            stdout='\n'.join([
                json.dumps({'type': 'step_start', 'timestamp': 1, 'sessionID': 'ses_PeerI3uQQB'}),
                json.dumps({'type': 'text', 'timestamp': 2, 'sessionID': 'ses_PeerI3uQQB',
                            'part': {'messageID': 'msg_1', 'type': 'text', 'text': 'let me check '}}),
                json.dumps({'type': 'text', 'timestamp': 3, 'sessionID': 'ses_PeerI3uQQB',
                            'part': {'messageID': 'msg_1', 'type': 'text', 'text': 'the file'}}),
                json.dumps({'type': 'tool_use', 'timestamp': 4, 'sessionID': 'ses_PeerI3uQQB',
                            'part': {'messageID': 'msg_1', 'type': 'tool', 'id': 't1'}}),
                json.dumps({'type': 'text', 'timestamp': 5, 'sessionID': 'ses_PeerI3uQQB',
                            'part': {'messageID': 'msg_2', 'type': 'text', 'text': 'the answer is 42'}}),
            ]),
            stderr='')

    bridge._run_cli = fake_run_cli
    opencode.active_session_ids = lambda: set()
    try:
        result = bridge._call_opencode('what is the answer?', 'ses_PeerI3uQQB', '/w', {}, 30)
        check('the reply is the last assistant message that said anything',
              result['reply'] == 'the answer is 42', str(result))
        check('narration between tool calls is not handed back as the answer',
              'let me check' not in result['reply'])
        check('the session id comes from the events the run announced',
              result['session_id'] == 'ses_PeerI3uQQB')
        check('and the message travelled on stdin, not as an argument',
              stdin_seen == ['what is the answer?'], str(stdin_seen))
        check('a resumed session is not a new one', result['is_new_session'] is False)

        fresh = bridge._call_opencode('a message beginning with --flags', None, '/w', {}, 30)
        check('a fresh session gets an id the bridge chose, shaped like OpenCode\'s own',
              discovery.is_opencode_session_id(fresh['session_id']), str(fresh))
    finally:
        bridge._run_cli, opencode.active_session_ids = original

    opencode.active_session_ids = lambda: {'ses_PeerI3uQQB'}
    try:
        try:
            bridge._call_opencode('hi', 'ses_PeerI3uQQB', '/w', {}, 30)
            check('a session mid-turn is refused rather than steered into', False)
        except outbox.PeerBusyError:
            check('a session mid-turn is refused rather than steered into', True)
    finally:
        opencode.active_session_ids = original[1]

    def failing_run_cli(command, cwd, env, timeout, stdin_text=None):
        return __import__('subprocess').CompletedProcess(
            command, 1,
            stdout=json.dumps({'type': 'error', 'timestamp': 1, 'sessionID': 's',
                               'error': {'type': 'unknown', 'message': 'boom'}}),
            stderr='')

    bridge._run_cli = failing_run_cli
    try:
        try:
            bridge._call_opencode('hi', 'ses_PeerI3uQQB', '/w', {}, 30)
            check('a run that only reported an error is a failed delivery', False)
        except bridge.BridgeError as e:
            check('a run that only reported an error is a failed delivery', 'boom' in str(e))
    finally:
        bridge._run_cli = original[0]


def test_an_opencode_api_reply_is_read_for_what_it_is() -> None:
    check('an error body is the service answering no',
          opencode._parse_cli_reply(
              '{"_tag":"SessionNotFoundError","sessionID":"x","message":"Session not found: x"}\n'
              'HTTP 404 Not Found\n'
          ).get('api_error') == 'Session not found: x')
    check('a healthy body is passed through',
          opencode._parse_cli_reply('{"version":"2.4.6","pid":1}').get('version') == '2.4.6')
    try:
        opencode._parse_cli_reply('HTTP 500 Internal Server Error')
        check('output with no JSON in it is not mistaken for a reply', False)
    except opencode.NotAServiceReply:
        check('output with no JSON in it is not mistaken for a reply', True)

    # a prompt's failure modes answer the three questions the retry machinery asks: did it
    # leave, may it have landed, did the service refuse it
    import subprocess as subprocess_module

    real_run = subprocess_module.run
    try:
        def missing_cli(command, **kwargs):
            raise FileNotFoundError('opencode')

        subprocess_module.run = missing_cli
        answer = opencode.send_prompt('ses_Good', 'hi', timeout=1)
        check('no CLI is a never-landed answer the outbox may retry',
              answer.get('ok') is False and answer.get('accepted') is False, str(answer))

        def slow_cli(command, **kwargs):
            raise subprocess_module.TimeoutExpired(command, 1)

        subprocess_module.run = slow_cli
        answer = opencode.send_prompt('ses_Good', 'hi', timeout=1)
        check('a timeout may already be queued, so nothing is retried',
              answer.get('ok') is False and 'accepted' not in answer, str(answer))

        def refused_cli(command, **kwargs):
            return subprocess_module.CompletedProcess(
                command, 1,
                stdout='{"_tag":"SessionNotFoundError","message":"Session not found: ses_Good"}\n'
                       'HTTP 404 Not Found\n',
                stderr='')

        subprocess_module.run = refused_cli
        answer = opencode.send_prompt('ses_Good', 'hi', timeout=1)
        check('a service refusal is never-landed with its reason',
              answer.get('accepted') is False
              and 'Session not found' in answer.get('error', ''), str(answer))

        seen_bodies = []

        def happy_cli(command, **kwargs):
            seen_bodies.append(command[command.index('--data') + 1])
            return subprocess_module.CompletedProcess(command, 0, stdout='{"data":{}}\n', stderr='')

        subprocess_module.run = happy_cli
        answer = opencode.send_prompt('ses_Good', 'hi', timeout=1,
                                      prompt_id='msg_req_1_reply')
        check('a confirmed prompt reports the session and acceptance',
              answer.get('ok') is True and answer.get('accepted') is True
              and answer.get('sessionId') == 'ses_Good', str(answer))
        check('the idempotency id travels on the body',
              seen_bodies and '"id": "msg_req_1_reply"' in seen_bodies[-1]
              and '"resume"' not in seen_bodies[-1], str(seen_bodies[-1:]))

        opencode.send_prompt('ses_Good', 'a notice', timeout=1, resume=False,
                             prompt_id='msg_req_1_notice')
        check('a notice is admitted without resuming the agent',
              '"resume": false' in seen_bodies[-1], seen_bodies[-1])

        def untagged_failure(command, **kwargs):
            return subprocess_module.CompletedProcess(command, 1, stdout='{"unrelated": 1}\n',
                                                       stderr='')
        subprocess_module.run = untagged_failure
        answer = opencode.send_prompt('ses_Good', 'hi', timeout=1)
        check('a non-zero exit with untagged JSON is not acceptance',
              answer.get('accepted') is False and 'exited 1' in answer.get('error', ''),
              str(answer))

        subprocess_module.run = happy_cli
        calls_before = len(seen_bodies)
        answer = opencode.send_prompt('ses_Good', 'x' * 120_000, timeout=1)
        check('a body past the argument limit is refused before the CLI runs',
              answer.get('accepted') is False and len(seen_bodies) == calls_before
              and 'bytes, past the' in answer.get('error', '')
              and '120' in answer.get('error', ''), str(answer))

        # a reply cut mid-character carries a lone surrogate: it escapes rather than
        # raising where the answer was built, and non-ASCII otherwise travels unescaped
        answer = opencode.send_prompt('ses_Good', 'cut mid \ud83d', timeout=1,
                                      prompt_id='msg_req_9_reply')
        check('a lone surrogate falls back to the escaped form and is still delivered',
              answer.get('ok') is True
              and '\\ud83d' in seen_bodies[-1], str(answer))
        answer = opencode.send_prompt('ses_Good', '프록시에서 온 답장', timeout=1)
        check('non-ASCII travels unescaped, six times smaller than the escapes',
              answer.get('ok') is True and '프록시에서 온 답장' in seen_bodies[-1],
              seen_bodies[-1])

        check('a malformed session id never reaches the CLI',
              opencode.send_prompt('not-an-id', 'hi').get('accepted') is False)

        # `service status` is the one question that starts nothing; its answer decides
        # whether anything else may be asked
        def status_cli_for(word):
            def status_cli(command, **kwargs):
                if word == 'broken':
                    return subprocess_module.CompletedProcess(
                        command, 1, stdout='USAGE\n', stderr='ERROR: flag\n')
                return subprocess_module.CompletedProcess(
                    command, 0, stdout=word + '\n', stderr='')
            return status_cli

        # the literal answers real builds print: the service URL when running (2.5.1),
        # the word `stopped` when not (2.5.1), usage and a non-zero exit when it cannot
        # answer at all (2.4.6)
        for word, expected in (('http://127.0.0.1:49374', True), ('stopped', False),
                               ('broken', None)):
            subprocess_module.run = status_cli_for(word)
            check(f'service status reads `{word}` as '
                  + ('running' if expected else 'stopped' if expected is False else 'unknown'),
                  opencode.service_status() == expected)
    finally:
        subprocess_module.run = real_run


def test_a_thread_a_live_tui_holds_is_queued_into_rather_than_refused() -> None:
    """A Codex thread accepts one writer. A resume into a thread a TUI holds is refused
    with a thread-store conflict - the same second-writer situation the panel shims exist
    to avoid, in a terminal where no shim can be installed. The daemon's queue is the way
    in: the message is handed to the writer that is already there, and the answer is read
    from the rollout when its turn ends."""
    original = (bridge._run_cli, bridge._transcript_answer)
    import subprocess as subprocess_module

    queued_commands = []
    accepted = []

    def fake_run_cli(command, cwd, env, timeout, stdin_text=None):
        return subprocess_module.CompletedProcess(
            command, 1,
            stdout='',
            stderr='Error: thread/resume: thread/resume failed: thread sid-held '
                   'already has an active writer (code -32600)')

    def fake_subprocess_run(command, **kwargs):
        queued_commands.append(command)
        return subprocess_module.CompletedProcess(
            command, 0, stdout=f'Queued message q1 for thread sid-held.\n', stderr='')

    def fake_transcript_answer(agent, session_id, after, token):
        return f'the answer, ending with {token}'

    bridge._run_cli = fake_run_cli
    bridge._transcript_answer = fake_transcript_answer
    real_run = subprocess_module.run
    subprocess_module.run = fake_subprocess_run
    try:
        result = bridge._call_codex(
            'a message that starts with --dash', 'sid-held', '/w', {}, 30,
            on_accepted=lambda response: accepted.append(response),
            wants_result=True, request_token='req_1_aaaaaa', patience=5)

        check('a refused resume is queued through the daemon instead',
              queued_commands and queued_commands[0][:2] == ['codex', 'queue'], str(queued_commands))
        check('and the message rides as --message=, so a leading dash is not a flag',
              any(str(arg).startswith('--message=a message that starts with --dash')
                  for arg in queued_commands[0]), str(queued_commands[0]))
        check('the thread is named by id',
              '--thread=sid-held' in queued_commands[0], str(queued_commands[0]))
        check('the queue taking the message counts as the peer having it',
              accepted == [{'sessionId': 'sid-held'}], str(accepted))
        check('the answer is the turn the TUI wrote, read from the rollout',
              result['reply'] == 'the answer, ending with req_1_aaaaaa'
              and result['is_reply_confirmed_by_transcript'] is True, str(result))
    finally:
        subprocess_module.run = real_run

    # a queue that refuses is a failed delivery, not a silent one
    def failing_subprocess_run(command, **kwargs):
        return subprocess_module.CompletedProcess(
            command, 1, stdout='', stderr='Error: thread not found: sid-held')

    subprocess_module.run = failing_subprocess_run
    try:
        try:
            bridge._call_codex('hi', 'sid-held', '/w', {}, 30)
            check('a queue refusal is never-landed, so a resend is safe', False)
        except outbox.NotDeliveredError as e:
            check('a queue refusal is never-landed, so a resend is safe',
                  'thread not found' in str(e) and 'sid-held' in str(e))
    finally:
        subprocess_module.run = real_run

    # a thread nobody holds the writer for records the queued message and never runs it:
    # the watch ends on that state standing, instead of squatting on the busy lock
    def orphan_rollout():
        with tempfile.TemporaryDirectory(prefix='codex-orphan-') as store:
            orphan_id = '12345678-1234-1234-1234-123456789012'
            rollout = store + '/2026/12/14'
            os.makedirs(rollout)
            path = rollout + f'/rollout-2026-12-14T00-00-00-{orphan_id}.jsonl'
            now = time.time()
            with open(path, 'w', encoding='utf-8') as f:
                f.write(json.dumps({'type': 'session_meta', 'payload': {
                    'session_id': orphan_id, 'cwd': '/w', 'originator': 'codex_cli',
                    'thread_source': 'user'}}) + '\n')
                iso = lambda age: datetime.datetime.fromtimestamp(
                    now - age).isoformat()  # a Codex rollout stamps entries ISO 8601

                def record(age, kind, payload):
                    f.write(json.dumps({'timestamp': iso(age), 'type': kind,
                                        'payload': payload}) + '\n')

                # the review's sequence, read from a 0.177.4 rollout after a codex exec
                # the bridge did not start: the message lands inside a turn that aborts
                # with no answer after it (0.159.2 leaves the same shape)
                record(70, 'event_msg', {'type': 'task_started'})
                record(40, 'response_item', {
                    'role': 'user', 'type': 'message',
                    'content': [{'type': 'input_text', 'text': 'hi, req_3_ccccc inside'}]})
                record(38, 'event_msg', {'type': 'item_completed',
                                         'item': {'type': 'UserMessage'}})
                record(36, 'response_item', {
                    'role': 'user', 'type': 'message',
                    'content': [{'type': 'input_text', 'text': 'no token here'}]})
                record(30, 'event_msg', {'type': 'turn_aborted'})
            original_dir = config.CODEX_SESSIONS_DIR
            config.CODEX_SESSIONS_DIR = store + '/'
            try:
                answerable = discovery.codex_unpicked_up_message(orphan_id, now - 60,
                                                                 'req_3_ccccc')
                check('the probe reads the aborted turn and settles at the abort',
                      answerable is not None and abs(answerable - (now - 30)) < 2,
                      str(answerable))
                with open(path, 'a', encoding='utf-8') as f:
                    # answer content after the message: the turn answered something, and
                    # the unmatched-turn machinery owns deciding what
                    f.write(json.dumps({'timestamp': iso(10), 'type': 'event_msg',
                                        'payload': {'type': 'task_complete',
                                                    'last_agent_message': 'an answer'}}) + '\n')
                check('a completed turn after the message means it was taken',
                      discovery.codex_unpicked_up_message(orphan_id, now - 60,
                                                          'req_3_ccccc') is None)
                with open(path, 'a', encoding='utf-8') as f:
                    f.write(json.dumps({'timestamp': iso(5), 'type': 'response_item',
                                        'payload': {'role': 'assistant', 'type': 'message',
                                                    'content': [{'type': 'output_text',
                                                                 'text': 'partial narration'}]}}) + '\n')
                check('and so does assistant output, without any completion event',
                      discovery.codex_unpicked_up_message(orphan_id, now - 60,
                                                          'req_3_ccccc') is None)
            finally:
                config.CODEX_SESSIONS_DIR = original_dir

            # a turn the daemon just started over the message: the same records as the
            # settled case, minus the abort, with nothing more until the model's first
            # output - which a slow provider can take past the grace to write. Only a
            # closed turn settles the probe; this keeps the watch going to the deadline.
            with tempfile.TemporaryDirectory(prefix='codex-open-') as store3:
                open_id = '24681012-1357-1357-1357-246810121357'
                day = store3 + '/2026/12/14'
                os.makedirs(day)
                open_path = day + f'/rollout-2026-12-14T00-00-00-{open_id}.jsonl'
                with open(open_path, 'w', encoding='utf-8') as f:
                    f.write(json.dumps({'type': 'session_meta', 'payload': {
                        'session_id': open_id, 'cwd': '/w', 'originator': 'codex_cli',
                        'thread_source': 'user'}}) + '\n')
                    f.write(json.dumps({'timestamp': iso(40), 'type': 'event_msg',
                                        'payload': {'type': 'task_started'}}) + '\n')
                    f.write(json.dumps({'timestamp': iso(39), 'type': 'turn_context',
                                        'payload': {'cwd': '/w'}}) + '\n')
                    f.write(json.dumps({'timestamp': iso(38), 'type': 'response_item',
                                        'payload': {'role': 'user', 'type': 'message',
                                                    'content': [{'type': 'input_text',
                                                                 'text': 'req_3_ccccc taken up'}]}}) + '\n')
                    f.write(json.dumps({'timestamp': iso(37), 'type': 'event_msg',
                                        'payload': {'type': 'item_completed',
                                                    'item': {'type': 'UserMessage'}}}) + '\n')
                config.CODEX_SESSIONS_DIR = store3 + '/'
                try:
                    check('a turn still open over the message keeps the watch going',
                          discovery.codex_unpicked_up_message(open_id, now - 60,
                                                              'req_3_ccccc') is None)
                finally:
                    config.CODEX_SESSIONS_DIR = original_dir

            # a rollout old enough to leave the message as the newest record, with no
            # turn around it at all: indistinguishable from an open turn that has not
            # written its first output, so it keeps the watch going to the deadline
            with tempfile.TemporaryDirectory(prefix='codex-orphan2-') as store2:
                bare_id = '87654321-4321-4321-4321-210987654321'
                day = store2 + '/2026/12/14'
                os.makedirs(day)
                bare = day + f'/rollout-2026-12-14T00-00-00-{bare_id}.jsonl'
                with open(bare, 'w', encoding='utf-8') as f:
                    f.write(json.dumps({'type': 'session_meta', 'payload': {
                        'session_id': bare_id, 'cwd': '/w', 'originator': 'codex_cli',
                        'thread_source': 'user'}}) + '\n')
                    f.write(json.dumps({'timestamp': iso(25), 'type': 'response_item',
                                        'payload': {'role': 'user', 'type': 'message',
                                                    'content': [{'type': 'input_text',
                                                                 'text': 'req_3_ccccc alone'}]}}) + '\n')
                config.CODEX_SESSIONS_DIR = store2 + '/'
                try:
                    check('a bare recorded message is not settled either: only a closed turn is',
                          discovery.codex_unpicked_up_message(bare_id, now - 60,
                                                              'req_3_ccccc') is None)
                finally:
                    config.CODEX_SESSIONS_DIR = original_dir

    orphan_rollout()

    subprocess_module.run = fake_subprocess_run
    try:
        real_probe = bridge.discovery.codex_unpicked_up_message
        real_answer = bridge._transcript_answer
        bridge._transcript_answer = lambda *a, **kw: None
        bridge.discovery.codex_unpicked_up_message = (
            lambda sid, after, token: time.time() - 120)
        try:
            bridge._call_codex('hi', 'sid-held', '/w', {}, 30,
                               wants_result=True, request_token='req_3_ccccc', patience=5)
            check('an orphaned message ends the watch with what happened to it', False)
        except bridge.BridgeError as e:
            check('an orphaned message ends the watch with what happened to it',
                  'no writer has taken it' in str(e) and 'history' in str(e))
        bridge.discovery.codex_unpicked_up_message = real_probe
    finally:
        bridge._transcript_answer = real_answer
        subprocess_module.run = real_run

    # a new session never reaches the fallback: no conflict can name a thread it just made
    subprocess_module.run = fake_subprocess_run
    queued_before = len(queued_commands)
    try:
        bridge._run_cli = lambda command, cwd, env, timeout, stdin_text=None: (
            subprocess_module.CompletedProcess(
                command, 1, stdout='', stderr='already has an active writer'))
        try:
            bridge._call_codex('hi', None, '/w', {}, 30, is_new_session=True)
            check('a new session does not queue into a held thread', False)
        except bridge.BridgeError:
            check('a new session does not queue into a held thread',
                  len(queued_commands) == queued_before)
    finally:
        bridge._run_cli, bridge._transcript_answer = original
        subprocess_module.run = real_run

    # a resume that merely *printed* the phrase must not be taken for a refused one: the
    # peer's own output reaches stdout, so the recognition demands a failed CLI, the
    # complaint on stderr, and no event of any kind
    subprocess_module.run = fake_subprocess_run
    queued_before = len(queued_commands)
    try:
        bridge._run_cli = lambda command, cwd, env, timeout, stdin_text=None: (
            subprocess_module.CompletedProcess(
                command, 0,
                stdout=json.dumps({'type': 'item.completed', 'thread_id': 'sid-held',
                                   'item': {'type': 'agent_message',
                                            'text': 'already has an active writer'}}),
                stderr='already has an active writer'))
        result = bridge._call_codex('hi', 'sid-held', '/w', {}, 30)
        check('a successful resume that echoed the phrase is its answer, not a refusal',
              result['reply'] == 'already has an active writer'
              and len(queued_commands) == queued_before, str(result))

        bridge._run_cli = lambda command, cwd, env, timeout, stdin_text=None: (
            subprocess_module.CompletedProcess(
                command, 1, stdout='the phrase already has an active writer, said the peer',
                stderr=''))
        try:
            bridge._call_codex('hi', 'sid-held', '/w', {}, 30)
            check('a failed resume with the phrase only on stdout is not a refusal either',
                  False)
        except bridge.BridgeError as e:
            check('a failed resume with the phrase only on stdout is not a refusal either',
                  len(queued_commands) == queued_before and 'no agent message' in str(e))
    finally:
        bridge._run_cli, bridge._transcript_answer = original
        subprocess_module.run = real_run

    # the watch for the queued turn is bounded: no shim reports the turn ended, so a token
    # nothing ever echoed must not hold the session's busy lock forever
    subprocess_module.run = fake_subprocess_run
    try:
        bridge._run_cli = fake_run_cli
        bridge._transcript_answer = lambda *a, **kw: None
        try:
            bridge._call_codex('hi', 'sid-held', '/w', {}, 30,
                               wants_result=True, request_token='req_2_bbbbbb', patience=0)
            check('a queued turn that never answers ends the watch, not the patience', False)
        except bridge.BridgeError as e:
            check('a queued turn that never answers ends the watch, not the patience',
                  'waited' in str(e) and 'bridge_status' in str(e))
    finally:
        bridge._run_cli, bridge._transcript_answer = original
        subprocess_module.run = real_run


def test_a_message_larger_than_the_pipe_buffer_reaches_the_peer_whole() -> None:
    """`_run_cli` hands a stdin message over from a thread of its own. communicate(input=)
    re-registers stdin for writing only while there is input left, so after a timeout
    retry the rest of a message larger than the pipe buffer was never written and stdin
    never closed - a child that started reading late was killed by the inactivity timeout
    with half the message (found in review, reproduced with a 200 KB message and a child
    reading more than 5 s late; OpenCode today reads at once, so it was latent)."""
    # a short message, written whole at once: this is the case the thread lost most
    # often, because communicate() flushed and closed process.stdin the moment the writer
    # had finished - five real sends out of five failed this way in review
    short_script = 'import sys\nprint(len(sys.stdin.read()))\n'
    result = bridge._run_cli([sys.executable, '-B', '-c', short_script], STATE_ROOT,
                             dict(os.environ), timeout=10, stdin_text='hi')
    check('a short message arrives whole and turns once',
          result.returncode == 0 and result.stdout.strip() == '2', repr(result.stdout[-40:]))

    payload = '-' * 200_000
    # reads stdin late (past one poll round), then reports how much it got; while it is
    # quiet the pipe is full, which is exactly the case the thread has to survive
    script = (
        'import sys, time\n'
        'time.sleep(1.2)\n'
        'data = sys.stdin.read()\n'
        'print(len(data))\n')
    result = bridge._run_cli([sys.executable, '-B', '-c', script], STATE_ROOT,
                             dict(os.environ), timeout=4, stdin_text=payload)
    check('a 200 KB message a slow child reads whole arrives uncut',
          result.returncode == 0 and result.stdout.strip() == str(len(payload)),
          repr(result.stdout[-40:]))

    # a child that never reads stdin is killed at the timeout: with the pipe held only by
    # the writer thread, nothing else can block the kill, and a stuck turn must not squat
    # on the busy lock forever
    started = time.time()
    try:
        bridge._run_cli([sys.executable, '-B', '-c', 'import time\ntime.sleep(30)'], STATE_ROOT,
                        dict(os.environ), timeout=1, stdin_text=payload)
        check('a child that never reads its large message is killed by the timeout', False)
    except bridge.BridgeError as e:
        check('a child that never reads its large message is killed by the timeout',
              'killed by bridge timeout' in str(e) and time.time() - started < 10, str(e))


def test_opencode_metadata_names_the_calling_session() -> None:
    meta = {'ai.opencode/sessionID': 'ses_CallersOwnSession'}
    check('the session the caller declared about itself is the reply address',
          server.caller_session_from_meta(meta) == 'ses_CallersOwnSession')
    check('and it names the agent that declared it',
          server.caller_agent_from_meta(meta) == config.AGENT_OPENCODE)
    check('a Codex thread id still outranks everything else',
          server.caller_session_from_meta(
              {'x-codex-turn-metadata': {'thread_id': 'thr-1'},
               'ai.opencode/sessionID': 'ses_X'}) == 'thr-1')
    check('a caller that said nothing about itself gets nothing',
          server.caller_session_from_meta({'unrelated': 1}) is None
          and server.caller_agent_from_meta({'unrelated': 1}) is None)

    # a ses_ id is OpenCode's shape alone: it is case-sensitive where a uuid is not, and
    # it is nobody else's session id, however permissive the dispatch has to be
    saved_self = os.environ.get(config.ENV_SELF_SESSION)
    try:
        os.environ[config.ENV_SELF_SESSION] = 'opencode:ses_MiXeDCase'
        check('a declared OpenCode id keeps its case exactly',
              bridge._declared_session('opencode') == 'ses_MiXeDCase')
        os.environ[config.ENV_SELF_SESSION] = 'opencode:not-shaped-like-an-id'
        check('and a malformed one is refused rather than guessed at',
              bridge._declared_session('opencode') is None)
        uuid = '0F8FAD5B-D9CB-469F-A165-70867728950E'
        os.environ[config.ENV_SELF_SESSION] = 'codex:' + uuid
        check('while a declared uuid still resolves case-insensitively',
              bridge._declared_session('codex') == uuid.lower())
    finally:
        if saved_self is None:
            os.environ.pop(config.ENV_SELF_SESSION, None)
        else:
            os.environ[config.ENV_SELF_SESSION] = saved_self

    check('a ses_ id does not pass for a Copilot caller UUID',
          discovery.is_uuid_session_id('ses_X') is False)
    try:
        bridge._resolve_copilot_caller_session('ses_X')
        check('and the Copilot caller binding refuses it', False)
    except bridge.BridgeError:
        check('and the Copilot caller binding refuses it', True)


def test_a_name_under_the_opencode_editor_is_not_the_opencode_caller() -> None:
    from cross_agent_mcp import caller
    """`opencode` matches any process the OpenCode editor sits above - a shell in its
    terminal, and any client that shell starts - so the name alone is not the OpenCode
    caller: a real MCP call carries ai.opencode/sessionID, and the host-owned Copilot
    variable of a generically named client underneath names it better. The review built
    the chain node -> zsh -> opencode-pty -> opencode and watched an unrelated OpenCode
    session in the launch directory become such a client's reply address."""
    # the chain of the review's case, ending under the OpenCode editor
    fake = iter([{'pid': next_pid, 'ppid': next_pid + 1} for next_pid in range(11, 15)])
    real_read, real_ppid = caller._read_process, os.getppid

    def read_chain(pid):
        entry = next(fake, None)
        if entry is None:
            return None
        name = {11: 'node', 12: 'zsh', 13: 'opencode-pty', 14: 'opencode'}[entry['pid']]
        return {**entry, 'name': name}

    def chain_root():
        return 11

    saved_copilot = os.environ.get(config.ENV_COPILOT_SESSION)
    try:
        caller._read_process, os.getppid = read_chain, chain_root

        os.environ.pop(config.ENV_COPILOT_SESSION, None)
        detected = caller.detect_caller()
        check('a generic client under the OpenCode editor is named for the editor',
              detected['agent'] == config.AGENT_OPENCODE, str(detected))

        os.environ[config.ENV_COPILOT_SESSION] = 'sdk-uuid-1234'
        detected = caller.detect_caller()
        check('while the inherited Copilot variable outranks an opencode ancestor',
              detected['agent'] == config.AGENT_COPILOT, str(detected))

        # a codex ancestor still outranks the variable: that is a name held by a process
        # the agent runs in its own right, not by whoever the editor sits above
        fake = iter([{'pid': next_pid, 'ppid': next_pid + 1} for next_pid in range(21, 25)])
        def codex_chain(pid):
            entry = next(fake, None)
            if entry is None:
                return None
            name = {21: 'node', 22: 'zsh', 23: 'codex', 24: 'codex'}[entry['pid']]
            return {**entry, 'name': name}
        caller._read_process = codex_chain
        detected = caller.detect_caller()
        check('a codex ancestor retains precedence over both',
              detected['agent'] == config.AGENT_CODEX, str(detected))
    finally:
        caller._read_process, os.getppid = real_read, real_ppid
        if saved_copilot is None:
            os.environ.pop(config.ENV_COPILOT_SESSION, None)
        else:
            os.environ[config.ENV_COPILOT_SESSION] = saved_copilot

    # without metadata or a declared session, an OpenCode caller is nobody: the most
    # recently active OpenCode session in the directory is not that caller's address
    real_find = discovery.find_active_session
    sentinel = {'session_id': 'ses_SomebodyElse', 'cwd': os.getcwd(), 'source': 'discovery'}
    discovery.find_active_session = lambda *a, **kw: sentinel
    saved_self = os.environ.get(config.ENV_SELF_SESSION)
    os.environ.pop(config.ENV_SELF_SESSION, None)
    try:
        check('an OpenCode caller without metadata has no address guessed for it',
              bridge._own_session_id(config.AGENT_OPENCODE) is None)
        check('while a name-matched Claude caller still resolves the active session',
              bridge._own_session_id(config.AGENT_CLAUDE) == 'ses_SomebodyElse')
    finally:
        discovery.find_active_session = real_find
        if saved_self is not None:
            os.environ[config.ENV_SELF_SESSION] = saved_self

    # the wrong-shaped id keeps its hint for the older agents, and gains OpenCode's
    try:
        bridge._requested_session_id(config.AGENT_CLAUDE, 'ses_abc', '/w')
        check('claude keeps the uuid hint for a ses_-shaped id', False)
    except bridge.BridgeError as e:
        check('claude keeps the uuid hint for a ses_-shaped id',
              'not a session id either: an id is a uuid' in str(e), str(e)[:200])
    try:
        bridge._requested_session_id(config.AGENT_OPENCODE,
                                     '0f8fad5b-d9cb-469f-a165-70867728950e', '/w')
        check('and OpenCode says what its own ids look like for a uuid-shaped one', False)
    except bridge.BridgeError as e:
        check('and OpenCode says what its own ids look like for a uuid-shaped one',
              'not a session id either: an OpenCode id starts with `ses_`' in str(e),
              str(e)[:200])


def test_a_notice_to_an_opencode_sender_is_admitted_without_running_a_turn() -> None:
    """A queued prompt to the service runs a model turn by default, which is what a reply
    wants. A notice - DELIVERY FAILED, or the progress note of a long turn - is nobody's
    waiting answer, and the route that carries it must not spend a turn on it, however the
    job reached that route: the builder, or the re-resolve before a retry, both name their
    kind to the same branch."""
    original = opencode.return_route
    try:
        opencode.return_route = lambda sid: {
            'agent': config.AGENT_OPENCODE, 'transport': 'opencode-api', 'pid': 1}

        shim = bridge._return_shim(config.AGENT_OPENCODE, 'ses_Sender', 'req_1_aaaaaa',
                                   'the notice')
        check('a notice route is marked to admit without resuming the agent',
              shim is not None and shim.get('resume') is False, str(shim))
        shim = bridge._return_shim(config.AGENT_OPENCODE, 'ses_Sender', 'req_1_aaaaaa',
                                   outbox.KIND_NOTICE)
        check('and so is the kind a re-resolve passes, for the retry of the same notice',
              shim is not None and shim.get('resume') is False, str(shim))
        shim = bridge._return_shim(config.AGENT_OPENCODE, 'ses_Sender', 'req_1_aaaaaa',
                                   outbox.KIND_PROGRESS)
        check('a progress notice too, though it asks for nothing back',
              shim is not None and shim.get('resume') is False, str(shim))
        shim = bridge._return_shim(config.AGENT_OPENCODE, 'ses_Sender', 'req_1_aaaaaa',
                                   'the answer')
        check('while an answer keeps its turn - it is the reply the sender is waiting for',
              shim is not None and 'resume' not in shim, str(shim))

        # the stale-route re-check: a service that stopped under a reply waiting on the
        # busy lock is never-landed, not restarted by the post that would deliver it
        real_status, real_prompt = opencode.service_status, opencode.send_prompt
        prompted = []
        opencode.service_status = lambda: False
        opencode.send_prompt = lambda *a, **kw: prompted.append(a) or {'ok': True}
        try:
            answer = uihook.send('text', {'transport': 'opencode-api'}, 'ses_Sender', 10)
            check('a service that stopped meanwhile is never-landed, not restarted',
                  answer.get('accepted') is False and not prompted, str(answer))
            opencode.service_status = lambda: True
            answer = uihook.send('text', {'transport': 'opencode-api'}, 'ses_Sender', 10)
            check('and one that is still running gets the prompt',
                  prompted and answer.get('ok') is True, str(answer))
        finally:
            opencode.service_status, opencode.send_prompt = real_status, real_prompt
    finally:
        opencode.return_route = original


def run_all() -> None:
    test_the_codex_launcher_uses_extension_discovery()
    test_the_suite_writes_nowhere_near_the_real_bridge()
    test_busy_lock_is_exclusive()
    test_busy_lock_release_respects_owner()
    test_prune_spares_sticky_pins()
    test_prune_keeps_fresh_auto_pins()
    test_cwd_relations()
    test_codex_scan_filters_before_limit()
    test_timeout_kills_descendants()
    test_active_cli_output_outlives_the_idle_timeout()
    test_transcript_only_activity_keeps_a_cli_alive()
    test_a_fresh_codex_cli_watches_its_announced_transcript()
    test_a_cli_timeout_is_recorded_as_stopped_work()
    test_unrelated_transcript_activity_does_not_extend_a_cli_turn()
    test_a_finished_cli_does_not_leave_pipe_holding_descendants()
    test_a_cli_stops_after_losing_its_exact_busy_lock()
    test_subagent_threads_are_rejected()
    test_new_session_is_the_last_resort()
    test_the_receipt_says_who_chose_the_conversation()
    test_an_unaddressed_relay_says_it_was_aimed_by_the_human()
    test_the_resolver_labels_a_pin_a_disk_find_and_a_fresh_start()
    test_strict_mode_refuses_a_send_that_does_not_name_its_target()
    test_the_strict_flag_is_on_for_anything_but_an_explicit_off()
    test_a_strict_bridge_hands_the_setting_to_the_cli_it_starts()
    test_disabled_headless_refuses_every_send_a_panel_does_not_hold()
    test_disabled_headless_starts_no_process_whatever_reached_it()
    test_a_headless_disabled_bridge_hands_the_setting_to_the_cli_it_starts()
    test_a_session_id_that_matches_nothing_says_how_to_name_one()
    test_a_bridge_started_turn_is_told_its_delivery_ends_with_it()
    test_the_receipt_says_how_long_the_target_has_been_idle()
    test_a_bridge_started_turn_knows_which_session_it_is()
    test_a_delivery_stopped_with_its_carrier_is_closed_on_the_record()
    test_a_worker_does_not_overwrite_why_a_delivery_was_stopped()
    test_panel_session_selection()
    test_another_window_is_reachable_only_when_named()
    test_the_caller_identifies_its_own_session_exactly()
    test_a_pin_never_answers_who_the_caller_is()
    test_the_envelope_carries_a_return_address()
    test_a_short_timeout_is_raised_to_the_configured_budget()
    test_an_echoed_token_identifies_which_request_was_answered()
    test_a_request_id_is_short_and_carries_its_time()
    test_recovery_refuses_a_message_older_than_the_question()
    test_recovery_refuses_a_message_with_no_timestamp_when_asked_for_one()
    test_a_recovered_answer_says_it_may_not_be_finished()
    test_an_answer_that_hands_over_work_says_how_to_report_back()
    test_an_answer_without_its_id_is_marked_and_the_late_one_follows()
    test_a_late_answer_is_only_a_turn_that_closes_with_the_id()
    test_a_message_that_waited_says_how_long()
    test_the_receipt_counts_what_waits_ahead_on_every_server()
    test_many_servers_rotating_one_log_keep_its_history()
    test_the_recovered_flag_reaches_the_envelope()
    test_a_reply_runs_where_the_senders_session_lives()
    test_an_answer_with_no_panel_to_land_in_is_kept_rather_than_resumed()
    test_a_failure_notice_with_no_panel_is_kept_rather_than_resumed()
    test_a_retry_that_finds_no_panel_does_not_fall_back_to_a_resume()
    test_a_send_to_a_dormant_session_still_resumes_it()
    test_submit_does_not_block_the_caller()
    test_same_session_deliveries_are_serialised()
    test_different_sessions_deliver_in_parallel()
    test_a_reply_is_delivered_back_and_stops_there()
    test_a_busy_session_is_waited_out_not_refused()
    test_a_message_queued_in_the_wakeup_gap_is_not_lost()
    test_a_finished_delivery_outlives_the_process_that_carried_it()
    test_an_answer_is_recovered_from_the_peer_transcript()
    test_a_busy_peer_is_retried_rather_than_failed()
    test_a_peer_busy_past_the_window_is_closed_as_not_delivered()
    test_a_shim_busy_answer_is_told_apart_from_a_real_failure()
    test_a_panel_delivery_keeps_watching_after_the_transport_gives_up()
    test_a_cli_delivery_does_not_wait_for_a_turn_that_was_killed()
    test_recovery_is_skipped_when_the_transport_already_answered()
    test_a_conversations_own_name_is_what_it_is_called_by()
    test_a_rename_after_the_head_window_is_still_the_conversations_name()
    test_the_current_name_is_found_however_the_transcript_ends()
    test_a_name_that_straddles_a_chunk_boundary_is_still_whole()
    test_a_record_cut_off_by_the_search_bound_is_not_half_read()
    test_a_name_further_back_than_the_search_bound_is_not_found()
    test_a_store_entry_answers_only_for_the_session_it_actually_holds()
    test_a_session_id_cannot_name_a_lock_outside_the_lock_directory()
    test_a_session_named_in_capitals_still_reaches_its_own_panel()
    test_a_session_name_matches_exactly_or_not_at_all()
    test_a_name_two_conversations_answer_to_is_refused_rather_than_guessed()
    test_the_candidates_say_whether_each_name_was_assigned_or_generated()
    test_a_name_found_only_inside_the_search_window_is_not_called_unique()
    test_a_codex_name_is_read_from_the_store_and_the_scan_bound_is_respected()
    test_an_ambiguous_name_stops_the_send_rather_than_reaching_a_conversation()
    test_a_session_id_is_recognised_by_its_shape_and_never_used_as_a_pattern()
    test_a_named_session_is_never_silently_created()
    test_naming_a_session_and_forcing_a_new_one_is_refused()
    test_a_delivery_does_not_outlive_the_server_that_started_it()
    test_a_stopping_server_stops_every_delivery_under_one_grace()
    test_recovery_waits_for_a_claude_turn_to_finish()
    test_recovery_reads_the_codex_turn_the_app_server_closed()
    test_a_later_human_turn_does_not_hide_the_echoed_answer()
    test_giving_up_watching_closes_the_delivery_as_failed()
    test_a_reply_counts_as_delivered_once_the_peer_takes_it()
    test_a_panel_request_is_listened_to_until_the_turn_ends()
    test_a_refusal_is_told_apart_from_a_broken_transport()
    test_an_undelivered_request_is_refused_while_the_caller_is_still_there()
    test_a_late_failure_is_announced_into_the_senders_session()
    test_a_reply_that_did_not_land_is_rerouted_and_retried()
    test_the_codex_shim_reloads_a_thread_the_app_server_forgot()
    test_the_codex_shim_resumes_first_when_it_saw_the_thread_close()
    test_a_codex_turn_outliving_the_first_wait_can_be_awaited()
    test_the_claude_shim_hands_over_and_reports_later()
    test_a_long_panel_turn_keeps_its_busy_lock()
    test_running_delivery_leases_are_renewed_without_stealing_locks()
    test_a_long_panel_turn_pushes_information_then_its_final_answer_once()
    test_progress_never_waits_ahead_of_the_final_answer()
    test_delivery_report_rereads_the_peer_transcript()
    test_a_finished_turn_that_echoes_the_request_ends_the_wait()
    test_the_caller_named_by_its_metadata_is_the_return_address()
    test_the_receipt_says_up_front_when_no_answer_will_arrive_here()
    test_the_route_back_is_resolved_when_the_answer_exists_not_when_it_was_asked_for()
    test_a_request_records_where_its_answer_went()
    test_a_request_report_carries_the_fate_of_its_answer()
    test_a_recovered_reply_says_why_the_transport_failed()
    test_the_claude_shim_sees_a_turn_waiting_on_a_human()
    test_the_codex_shim_sees_a_turn_waiting_on_a_human()
    test_a_codex_turn_is_settled_by_its_echo_when_the_ids_never_match()
    test_a_delivery_is_on_disk_from_the_moment_it_is_queued()
    test_a_watched_transport_failure_is_recorded_as_awaiting_the_peer()
    test_a_delivery_record_is_replaced_whole_or_not_at_all()
    test_an_orphaned_delivery_is_reported_by_another_server()
    test_a_delivery_orphaned_in_the_queue_is_known_never_to_have_landed()
    test_in_flight_records_expire_and_are_pruned()
    test_servers_sharing_the_delivery_directory_do_not_trip_over_each_other()
    test_servers_from_before_in_flight_records_share_the_directory_safely()
    test_the_busy_lock_survives_a_sustained_race()
    test_a_lock_being_written_is_never_mistaken_for_debris()
    test_a_claimed_lock_is_readable_the_instant_it_exists()
    test_a_claim_is_linked_into_place_already_complete()
    test_a_stale_clear_cannot_delete_the_lock_that_replaced_it()
    test_the_no_hard_link_fallback_is_still_exclusive_under_contention()
    test_the_transition_guard_cannot_be_held_hostage_by_another_account()
    test_the_state_tree_is_owner_only()
    test_a_panel_registration_is_owner_only()
    test_a_delivery_record_is_owner_only_before_it_is_renamed_into_place()
    test_a_rotated_log_generation_is_owner_only()
    test_an_installation_from_before_this_is_repaired_on_startup()
    test_the_repair_never_touches_the_agents_own_transcript_stores()
    test_a_store_nested_under_the_state_root_is_walked_past_not_into()
    test_a_state_root_that_points_into_a_store_is_refused_before_it_is_followed()
    test_the_repair_only_touches_what_the_bridge_owns()
    test_a_shim_log_written_before_this_is_tightened_when_it_is_next_opened()
    test_state_that_cannot_be_made_private_is_refused_rather_than_used()
    test_a_secret_in_this_process_does_not_reach_the_peer()
    test_the_baseline_a_cli_needs_is_still_passed()
    test_the_bridges_own_settings_are_passed_on_whole()
    test_an_extra_variable_can_be_opted_into_by_name()
    test_a_cli_that_cannot_authenticate_is_told_where_the_opt_in_is()
    test_the_child_environment_is_never_written_down()
    test_a_proxy_url_carrying_a_password_is_withheld()
    test_a_proxy_password_is_never_stripped_out_and_forwarded()
    test_a_credential_bearing_proxy_can_still_be_opted_into()
    test_a_claude_error_result_carries_the_hint_too()
    test_a_busy_claude_panel_refuses_to_host_a_new_conversation()
    test_an_idle_claude_panel_still_opens_one()
    test_a_panel_that_cannot_create_is_not_chosen_to_create()
    test_a_forced_new_session_never_resolves_to_an_existing_one()
    test_a_reused_session_is_caught_even_if_a_shim_claims_otherwise()
    test_the_codex_shim_opens_a_thread_rather_than_reusing_one()
    test_a_recovered_answer_must_echo_the_request_it_answers()
    test_require_refuses_a_fresh_conversation_the_panel_cannot_open()
    test_a_busy_panel_and_an_old_shim_are_handled_the_same_under_both_modes()
    test_a_fresh_cli_session_is_created_under_the_id_the_caller_was_given()
    test_a_forced_new_codex_session_is_not_resumed()
    test_an_answer_that_mentions_two_requests_is_matched_by_the_right_one()
    test_a_fresh_claude_panel_conversation_passes_the_bridge_check()
    test_a_panel_whose_cli_announced_its_id_early_can_still_host_one()
    test_a_conversation_started_while_the_message_waited_is_not_joined()
    test_a_panel_chosen_because_nothing_existed_is_told_to_open_one()
    test_a_last_resort_claude_panel_the_human_took_up_waits_and_joins()
    test_a_grok_process_is_recognised_as_the_caller()
    test_every_agent_is_named_by_the_tool_that_reaches_it()
    test_grok_state_is_protected_and_reaches_a_child()
    test_grok_is_found_where_its_installer_puts_it()
    test_a_grok_transcript_is_read_turn_by_turn()
    test_grok_sessions_are_listed_by_directory_and_never_include_a_subagent()
    test_a_grok_conversation_answers_to_the_name_the_editor_gave_it()
    test_a_grok_answer_is_read_from_its_transcript_by_the_token_it_echoed()
    test_grok_is_started_and_resumed_over_the_cli()
    test_a_grok_answer_is_what_it_said_after_its_last_tool()
    test_a_grok_turn_that_did_not_finish_is_not_reported_as_an_answer()
    test_a_grok_caller_is_the_session_its_host_says_it_is()
    test_the_grok_shim_only_sits_in_front_of_a_panel_session()
    test_the_grok_shim_learns_its_sessions_from_the_traffic()
    test_a_grok_panel_takes_a_bridged_message_and_gives_back_its_answer()
    test_a_bridged_turn_shows_in_the_panel_without_leaving_a_thinking_block_open()
    test_the_answer_to_a_bridged_prompt_never_reaches_the_extension()
    test_a_grok_turn_that_was_stopped_is_reported_as_stopped()
    test_a_grok_panel_refuses_what_it_cannot_do_without_writing_anything()
    test_a_grok_human_typing_during_a_bridged_turn_keeps_the_session_busy()
    test_a_grok_panel_says_when_a_turn_is_waiting_for_a_click()
    test_grok_is_treated_as_a_panel_of_one_conversation()
    test_a_cli_turn_that_ran_quickly_is_not_reported_as_undelivered()
    test_a_shim_socket_is_node_local_owner_only_and_registered_with_its_host()
    test_the_socket_directory_is_chosen_local_and_refused_when_it_is_not_ours()
    test_a_listener_replaced_by_a_dead_socket_is_rebuilt_and_loses_nothing()
    test_a_missing_socket_pathname_is_rebuilt()
    test_a_missing_runtime_directory_is_rebuilt()
    test_a_listener_that_failed_inside_the_shim_is_replaced()
    test_a_runtime_directory_that_cannot_be_used_moves_the_socket_and_says_so()
    test_the_registration_follows_the_sessions_and_is_restored_if_it_is_lost()
    test_a_live_shim_without_a_socket_stays_registered_and_a_dead_one_is_cleaned_up()
    test_registrations_of_other_machines_are_ignored_and_left_alone()
    test_a_reused_pid_is_not_taken_for_an_unreachable_panel()
    test_process_age_is_read_from_ps_in_every_format_it_prints()
    test_a_session_held_by_an_unreachable_panel_is_not_resumed_over_the_cli()
    test_a_message_sent_while_the_listener_is_down_waits_for_it_and_arrives_once()
    test_a_panel_that_cannot_repair_itself_is_not_waited_for()
    test_an_unreachable_panel_is_reported_rather_than_silently_skipped()
    test_a_registration_is_named_for_its_node_so_two_nodes_never_share_a_file()
    test_a_shim_that_cannot_bind_anywhere_is_still_registered_with_its_sessions()
    test_the_places_a_listener_may_be_bound_end_with_ones_that_cannot_be_taken_over()
    test_one_failed_thread_start_does_not_end_the_accept_loop()
    test_a_dead_accept_thread_is_started_again_by_the_watchdog()
    test_a_busy_shim_answers_every_bridge_that_connects_at_once()
    test_a_clock_step_does_not_make_a_live_shim_a_stranger()
    test_a_linux_process_start_time_is_read_whatever_the_command_is_called()
    test_containers_on_one_kernel_are_not_each_others_processes()
    test_a_listener_in_a_registration_is_never_a_relative_path()
    test_a_registration_from_before_the_node_was_recorded_loses_only_its_record()
    test_a_holder_that_answers_with_an_error_still_holds_the_session()
    test_a_retry_does_not_follow_a_pid_that_was_handed_to_another_process()
    test_the_receipt_never_waits_for_a_panel_to_be_repaired()
    test_a_session_chosen_by_discovery_is_not_delivered_into_another_window()
    test_a_request_already_accepted_survives_the_listener_being_replaced()
    test_a_full_accept_queue_is_not_taken_for_a_dead_listener()
    test_a_connection_is_closed_whatever_the_request_was()
    test_a_registration_written_by_the_pull_request_shim_is_not_taken_for_a_local_one()
    test_opencode_sessions_come_from_the_service_database()
    test_the_opencode_run_parser_takes_the_last_message_that_spoke()
    test_an_opencode_api_reply_is_read_for_what_it_is()
    test_a_thread_a_live_tui_holds_is_queued_into_rather_than_refused()
    test_a_message_larger_than_the_pipe_buffer_reaches_the_peer_whole()
    test_opencode_metadata_names_the_calling_session()
    test_a_notice_to_an_opencode_sender_is_admitted_without_running_a_turn()
    test_a_name_under_the_opencode_editor_is_not_the_opencode_caller()

if __name__ == '__main__':
    # The delivery directory used to be redirected here on its own, because finished jobs left
    # rows like "sid-normal" among the genuine ones in the real store. The whole state root is
    # temporary now, so that redirection is gone: deliveries, the registry, the locks and the
    # logs are all already inside STATE_ROOT, and a test that starts writing something new is
    # covered without anyone remembering to add it.
    try:
        run_all()
    finally:
        shutil.rmtree(STATE_ROOT, ignore_errors=True)

    print(f'\n{"ALL UNIT CHECKS PASSED" if not FAILURES else str(len(FAILURES)) + " CHECK(S) FAILED"}')
    sys.exit(1 if FAILURES else 0)
