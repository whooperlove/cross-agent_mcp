"""Reach the peer session that is open in an editor panel.

Each panel shim registers a socket together with the pid chain it was launched from. The
Codex extension and the Claude Code extension are both children of the same VS Code extension
host, so the shim whose ancestry shares the nearest pid with this process belongs to the
window the user is looking at.

That ancestry test decides *which window*, not *what is reachable*. A shim's socket is an
ordinary AF_UNIX path, so any window's panel can be delivered to once its socket is known.
The distinction matters in exactly one place: picking a target on the caller's behalf must
stay inside this window - landing in another window's conversation would be a surprise - but
a session the caller named explicitly should be found wherever it actually lives, instead of
falling through to a headless CLI resume that the owning panel then rejects as a second
writer on the same transcript.
"""

import contextlib
import glob
import json
import logging
import os
import socket
import stat
import time
from typing import Any, Dict, List, Optional

from . import config
from .panel import (NODE_NAME, REGISTRY_DIR, boot_session, process_age_seconds,
                    process_ancestry, process_start_marker)


logger = logging.getLogger('cross_agent_mcp.uihook')

CONNECT_TIMEOUT_SECONDS = 3

# A shim whose listener stopped answering notices within a few seconds and rebuilds it. A caller
# that needs that shim waits this long for it, polling at the second interval, before concluding
# the shim is unreachable. Only a shim that repairs itself is waited for.
REPAIR_GRACE_SECONDS = 20
REPAIR_POLL_SECONDS = 1

# A registration names the process that wrote it, and a process cannot be older than its own
# registration. A process found to have started later than this after the record says it did is
# something else that was given the pid.
PROCESS_START_TOLERANCE_SECONDS = 30

UI_HOOK_AUTO = 'auto'
UI_HOOK_OFF = 'off'
UI_HOOK_REQUIRE = 'require'


def _is_pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except OSError as e:
        return getattr(e, 'errno', None) == 1  # EPERM means it exists but is not ours
    return True


def _is_this_node(record: Dict[str, Any]) -> bool:
    """Whether a registration was written by a process of this kernel since it booted.

    A home directory shared between nodes holds every node's registrations, and a pid or a
    socket path means something only to the kernel that issued it: read here, another node's
    pid names an unrelated process or none, and its socket does not exist. The same goes for a
    record left by an earlier boot of this very machine.

    Decided by the boot id, not the hostname: a laptop's hostname follows the network it is on,
    and a shim that was started on one network would be called foreign - and its panel lost -
    after moving to another. The hostname is only the fallback where no boot id can be read
    on one side. A record from before either was recorded can only have been written by the
    one machine that used to read it.
    """
    boot, mine = record.get('boot'), boot_session()
    if boot and mine:
        return boot == mine
    host = _record_host(record)
    return not host or host == NODE_NAME


def _record_host(record: Dict[str, Any]) -> Optional[str]:
    """The machine a registration names. `hostname` is what the pull request #29 shim writes.

    A panel started from that branch's code may still be running on a shared home, and its
    record has to be told from this node's like any other, not taken for one of ours.
    """
    return record.get('host') or record.get('hostname') or None


def _forget_shim(path: str, record: Dict[str, Any]) -> None:
    """Remove the registration of a shim that is gone, and the socket it left behind."""
    with contextlib.suppress(OSError):
        os.remove(path)
    socket_path = record.get('socket')
    # A record from before the node was recorded may sit in a shared home next to a socket that
    # another machine's shim is still using; only the record was ever this code's to remove.
    if (isinstance(socket_path, str) and socket_path
            and (record.get('boot') or _record_host(record))):
        # only a socket: a registration is a file a person can edit, and what it names is not
        # something to delete on its say-so
        with contextlib.suppress(OSError):
            if stat.S_ISSOCK(os.lstat(socket_path).st_mode):
                os.remove(socket_path)


def list_shims(agent: Optional[str] = None) -> List[Dict[str, Any]]:
    """Every panel shim registered by a live process of this machine.

    A shim is listed whether or not its socket answers: a live process whose listener is
    unreachable is a different thing from a panel that closed, and only the first still holds
    its conversations. Telling them apart takes a connect, which belongs to the caller; what is
    settled here is only that the process exists. Registrations of other machines are skipped
    and left alone, and those of dead processes are cleaned up.
    """
    shims: List[Dict[str, Any]] = []
    for path in glob.glob(REGISTRY_DIR + '*.json'):
        try:
            with open(path, 'r', encoding='utf-8') as f:
                record = json.load(f)
            pid = int(record.get('pid', -1))
        except Exception:
            continue

        if not _is_this_node(record):
            continue

        if not _is_pid_alive(pid):
            _forget_shim(path, record)
            continue

        if agent and record.get('agent') != agent:
            continue

        record['registry_path'] = path
        shims.append(record)
    if agent is None or agent == config.AGENT_COPILOT:
        from . import copilot_transport
        shims.extend(copilot_transport.list_shims())
    return shims


def is_self_repairing(shim: Dict[str, Any]) -> bool:
    """Whether the shim rebuilds its own listener. Only a shim that does is worth waiting for."""
    return bool(shim.get('instance'))


def _is_original_process(shim: Dict[str, Any]) -> Optional[bool]:
    """Whether the process behind a pid is the one that wrote the registration.

    None when that cannot be told - `ps` failed, or the record carries no start time - and the
    answer is then never "no".

    Where the kernel keeps a start time that no clock adjustment moves (Linux), that decides. The
    comparison of wall-clock times below is only the fallback: a clock stepped by more than its
    tolerance after the shim registered would otherwise make a live shim look like a stranger.
    """
    pid = int(shim.get('pid') or -1)
    recorded, current = shim.get('process'), process_start_marker(pid)
    if recorded and current:
        return recorded == current
    started_at = shim.get('started_at')
    age = process_age_seconds(pid)
    if started_at is None or age is None:
        return None
    return time.time() - age <= float(started_at) + PROCESS_START_TOLERANCE_SECONDS


def find_local_shims(agent: str) -> List[Dict[str, Any]]:
    """Every shim for this agent belonging to this editor window.

    An extension keeps one process per open conversation, so a single window normally has
    several. They all share the same extension host, so the nearest shared ancestor selects
    the window and the list keeps every tab inside it.
    """
    own_chain = process_ancestry(os.getpid())
    scored: List[tuple] = []

    for shim in list_shims(agent):
        theirs = {int(p) for p in shim.get('ancestors') or []}
        for distance, pid in enumerate(own_chain):
            if pid > 1 and pid in theirs:
                scored.append((distance, shim))
                break

    if not scored:
        return []

    nearest = min(distance for distance, _ in scored)
    local = []
    for distance, shim in scored:
        if distance == nearest:
            shim['shared_ancestor_distance'] = distance
            local.append(shim)
    return local


def find_local_shim(agent: str) -> Optional[Dict[str, Any]]:
    """The single shim for this window, when there is only one worth talking about."""
    session = find_live_session(agent)
    if session:
        return session['shim']
    shims = find_local_shims(agent)
    return shims[0] if shims else None


class PanelUnreachable(Exception):
    """The shim's socket could not be connected to, so nothing was sent through it.

    Kept apart from every later failure because it is the one case where the message is
    known not to have left: a read that times out after the write may still have landed.
    """


def _request(socket_path: str, payload: Dict[str, Any], timeout: float) -> Dict[str, Any]:
    connection = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    connection.settimeout(CONNECT_TIMEOUT_SECONDS)
    try:
        try:
            connection.connect(socket_path)
        except (OSError, socket.timeout) as e:
            raise PanelUnreachable(f'{type(e).__name__}: {e} ({socket_path})') from e
        connection.sendall((json.dumps(payload, ensure_ascii=False) + '\n').encode('utf-8'))

        connection.settimeout(timeout)
        buffer = b''
        while b'\n' not in buffer:
            chunk = connection.recv(65536)
            if not chunk:
                break
            buffer += chunk
        if not buffer:
            return {'ok': False, 'is_unreachable': True,
                    'error': 'shim closed the connection without answering'}
        return json.loads(buffer.split(b'\n', 1)[0].decode('utf-8'))
    finally:
        try:
            connection.close()
        except OSError:
            pass


def _reread_socket(shim: Dict[str, Any]) -> Dict[str, Any]:
    """The shim as its registration describes it now.

    A shim that rebuilds its listener may put it somewhere else - on the same path normally,
    elsewhere if that directory is unusable - and the registration is what names it. Only the
    socket is taken from the new record, and only if it is the same process that wrote it.
    """
    try:
        with open(str(shim.get('registry_path')), 'r', encoding='utf-8') as f:
            record = json.load(f)
        # the same process, not merely the same pid: one that exited may have had it reused
        if (record.get('pid') == shim.get('pid') and record.get('socket')
                and record.get('instance') == shim.get('instance')):
            return {**shim, 'socket': record['socket']}
    except Exception:
        pass
    return shim


def _request_through_repair(shim: Dict[str, Any], payload: Dict[str, Any],
                            timeout: float) -> Dict[str, Any]:
    """`_request`, riding out a listener the shim is in the middle of rebuilding.

    PanelUnreachable means nothing was sent, so asking again can never deliver a message twice,
    and an `await` is a question that can be asked as often as anyone likes. A shim that is
    gone, or too old to repair itself, is not waited for.
    """
    current = shim
    waits_until = time.monotonic() + (REPAIR_GRACE_SECONDS if is_self_repairing(shim) else 0)
    while True:
        try:
            return _request(current['socket'], payload, timeout)
        except PanelUnreachable:
            if time.monotonic() >= waits_until or not _is_pid_alive(int(shim.get('pid') or -1)):
                raise
        time.sleep(REPAIR_POLL_SECONDS)
        current = _reread_socket(current)


def read_status(shim: Dict[str, Any]) -> Dict[str, Any]:
    """The shim's status, or `ok: false`. `is_unreachable` marks an answer that never came.

    Kept apart from a shim that answered with an error: the first says nothing about what the
    shim holds, the second is the shim speaking.
    """
    try:
        if shim.get('transport') == 'copilot-ahp':
            from . import copilot_transport
            return copilot_transport.request(shim, {'op': 'status'}, CONNECT_TIMEOUT_SECONDS)
        if shim.get('transport') == 'opencode-api':
            from . import opencode
            info = opencode.service_info(probe_unknown=False)
            if info is None:
                return {'ok': False, 'is_unreachable': True,
                        'error': 'the OpenCode background service could not be reached'}
            return {'ok': True, 'agent': config.AGENT_OPENCODE, 'pid': info.get('pid'),
                    'version': info.get('version')}
        return _request(shim['socket'], {'op': 'status'}, CONNECT_TIMEOUT_SECONDS)
    except Exception as e:
        return {'ok': False, 'is_unreachable': True, 'error': f'{type(e).__name__}: {e}'}


def _unreachable_among(shims: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    found: List[Dict[str, Any]] = []
    for shim in shims:
        if shim.get('transport') == 'copilot-ahp' or not shim.get('registry_path'):
            continue
        # Any answer but a good one: a shim that replies with an error is no more usable than one
        # that does not reply, and its process still has the conversation open.
        status = read_status(shim)
        if status.get('ok'):
            continue
        if _is_original_process(shim) is False:
            logger.info(f'unreachable_shims [stale]: pid={shim.get("pid")} now belongs to '
                        'another process; registration removed')
            _forget_shim(str(shim['registry_path']), shim)
            continue
        shim['unreachable_error'] = status.get('error')
        found.append(shim)
    return found


def unreachable_shims(agent: Optional[str] = None) -> List[Dict[str, Any]]:
    """Live panel processes of this machine that are registered but cannot be talked to.

    These are not closed panels. The process exists, and with it the agent and whatever
    conversations it has open - which is exactly why a headless resume of one of them fails
    with `thread already has an active writer`. A registration whose pid has been given to an
    unrelated process is not one of them, and is cleaned up instead.
    """
    return _unreachable_among(list_shims(agent))


def registered_holders(agent: str, session_id: str) -> List[Dict[str, Any]]:
    """Live panel processes of this machine whose registration lists the session.

    The registration lists the sessions its shim hosts, which is what makes the question
    answerable without the socket - and costs a read of the registry, no connection. A shim
    from before it did so is never named: nothing is known about what it holds, and refusing
    on a guess would block resumes that are fine.
    """
    wanted = str(session_id).lower()
    return [s for s in list_shims(agent)
            if wanted in {str(i).lower() for i in s.get('sessions') or []}]


def find_unreachable_owner(agent: str, session_id: str) -> Optional[Dict[str, Any]]:
    """The live panel process that holds this session open but cannot be reached, if any."""
    return next(iter(_unreachable_among(registered_holders(agent, session_id))), None)


def read_presence(shim: Dict[str, Any], session_id: str) -> Dict[str, Any]:
    """Keep actual editor presence separate from the SDK caller's own live runtime."""
    from . import copilot_transport
    try:
        return copilot_transport.request(
            shim, {'op': 'presence', 'sessionId': session_id}, CONNECT_TIMEOUT_SECONDS)
    except Exception:
        return {'ok': False, 'is_open_in_panel': False, 'is_caller_runtime_available': False}


def is_return_available(shim: Dict[str, Any], session_id: str) -> bool:
    """A catalog entry alone is insufficient; an exact SDK caller can receive its own reply."""
    if shim.get('transport') == 'copilot-ahp':
        presence = read_presence(shim, session_id)
        return bool(presence.get('ok') and (
            presence.get('is_open_in_panel') or presence.get('is_caller_runtime_available')))
    # an opencode-api route needs no re-availability check here: it is built in the
    # bridge's _return_shim, which has asked the service gate and the session already and
    # returns before this can be reached for one
    return True


def find_live_sessions(agent: str) -> List[Dict[str, Any]]:
    """Every panel session of this window, the one the user is working in first.

    A window keeps one process per conversation tab and nothing anywhere records which tab is
    focused, so the ordering is built from the strongest evidence available:

      1. when the human last typed into that tab, observed by the shim
      2. failing that (no tab has been typed into since the shims started, e.g. right after a
         window reload) the transcript's last write, which survives across restarts
      3. failing that, the most recently launched process - the most recently opened tab

    Observed input strictly outranks transcript time, because a bridged turn also touches the
    transcript and must never make the bridge keep picking its own last target.
    """
    return sessions_of(agent, find_local_shims(agent))


def foreign_shims(agent: str) -> List[Dict[str, Any]]:
    """Registered shims for this agent that belong to some other editor window."""
    local_pids = {s.get('pid') for s in find_local_shims(agent)}
    return [s for s in list_shims(agent) if s.get('pid') not in local_pids]


def find_foreign_sessions(agent: str) -> List[Dict[str, Any]]:
    """Panel sessions open in other editor windows.

    Reachable, but never auto-selected: the caller has to name one.
    """
    sessions = sessions_of(agent, foreign_shims(agent))
    for session in sessions:
        session['is_foreign_window'] = True
    return sessions


def sessions_of(agent: str, shims: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Read every conversation the given shims are hosting, best target first."""
    sessions: List[Dict[str, Any]] = []

    for shim in shims:
        status = read_status(shim)
        if not status.get('ok'):
            continue
        shim_activity = float(status.get('last_user_activity') or 0)

        for entry in (status.get('sessions') or status.get('threads') or []):
            session = dict(entry)
            session['session_id'] = session.get('session_id') or session.get('thread_id')
            if not session['session_id']:
                continue
            session['shim'] = shim
            session['shim_pid'] = shim.get('pid')
            session['last_user_activity'] = float(
                session.get('last_user_activity') or shim_activity)
            session['started_at'] = float(shim.get('started_at') or 0)
            session['transcript_mtime'] = _transcript_mtime(agent, session['session_id'])
            sessions.append(session)

    has_observed_input = any(s['last_user_activity'] for s in sessions)
    if has_observed_input:
        sessions.sort(key=lambda s: (s['last_user_activity'], s['started_at']), reverse=True)
    else:
        sessions.sort(key=lambda s: (s['transcript_mtime'], s['started_at']), reverse=True)
    return sessions


def _transcript_mtime(agent: str, session_id: str) -> float:
    from . import discovery
    try:
        found = discovery.find_session(agent, session_id)
    except Exception:
        return 0.0
    return float((found or {}).get('mtime') or 0)


def find_live_session(agent: str, session_id: Optional[str] = None) -> Optional[Dict[str, Any]]:
    """The panel session to deliver to: a specific one when asked, else the active one.

    Without an id the answer is always this window's conversation. With an id, this window is
    still searched first, and only a session the caller named by hand is chased into another
    window - where the CLI fallback could not have reached it anyway.
    """
    sessions = find_live_sessions(agent)
    if not session_id:
        return sessions[0] if sessions else None

    match = next((s for s in sessions if s['session_id'] == session_id), None)
    if match:
        return match

    foreign = next((s for s in find_foreign_sessions(agent)
                    if s['session_id'] == session_id), None)
    if foreign:
        logger.info(f'find_live_session [other window]: {agent} {session_id} is hosted by '
                    f'shim pid={foreign.get("shim_pid")}')
    return foreign


def find_own_session(agent: str) -> Optional[Dict[str, Any]]:
    """The conversation this very process is running inside.

    Every other lookup here answers "which session should we talk to". This one answers "which
    session are we", and it is not a guess: the shim sits between the extension and the agent,
    so the agent - and this MCP server under it - are its descendants. The shim whose pid is
    in our own ancestry is therefore the one hosting us, not merely a plausible candidate.

    Worth having a separate answer for. Inferring our own identity from the registry lets a
    pin - which records where to *send* - stand in for who we *are*, and a pin left over from
    an old session then sends our return address somewhere that no longer exists.
    """
    own_chain = set(process_ancestry(os.getpid()))
    hosting = [s for s in find_local_shims(agent) if s.get('pid') in own_chain]
    if not hosting:
        return None

    sessions = sessions_of(agent, hosting)
    return sessions[0] if sessions else None


def find_panel_host(agent: str) -> Optional[Dict[str, Any]]:
    """A panel process that can host a brand new conversation, or None.

    This is a last resort. A panel showing only its conversation list still has a live
    process behind it, so a new conversation started there is at least visible - but starting
    one when an existing session could have been resumed would throw away the context the
    caller meant to reach, so callers must exhaust every lookup before asking for this.

    Only a shim that says it can open one is offered. "Has a process" is not the same as "can
    open a conversation": the Claude shim can only write into the stdin it was started with,
    so a panel already driving a session cannot host a second - and choosing it anyway is how
    a request for a fresh conversation ended up in the middle of an unrelated one. A shim too
    old to answer the question is not chosen either; there is a CLI path for that.
    """
    for shim in sorted(find_local_shims(agent),
                       key=lambda s: float(s.get('started_at') or 0), reverse=True):
        status = read_status(shim)
        if not status.get('ok'):
            continue
        if not status.get('can_create_session'):
            logger.info(f'find_panel_host [cannot create]: {agent} shim pid={shim.get("pid")} '
                        f'is driving {len(status.get("sessions") or [])} session(s)')
            continue
        return {'session_id': None, 'cwd': None, 'shim': shim, 'opens_new_session': True}
    return None


def send(text: str, shim: Dict[str, Any], session_id: Optional[str], timeout: int,
         cwd: Optional[str] = None, title: Optional[str] = None,
         accept_timeout: Optional[int] = None,
         create_new: bool = False,
         requires_interactive_client: bool = False,
         prompt_id: Optional[str] = None) -> Dict[str, Any]:
    """Hand a message to the panel.

    With `accept_timeout` the shim answers as soon as the peer has taken the message, with
    `pending: true` and an `injectionId` for `await_turn`. Without it - or on a shim from before
    this existed, which ignores the field - the shim answers when the turn ends, so the socket
    is allowed the whole turn budget either way.
    """
    payload: Dict[str, Any] = {'op': 'send', 'text': text, 'timeout': timeout}
    if session_id:
        payload['sessionId'] = session_id
    if cwd:
        payload['cwd'] = cwd
    if title:
        payload['title'] = title
    if accept_timeout is not None:
        payload['acceptTimeout'] = accept_timeout
    if create_new:
        # said out loud to the shim as well, not only decided here: the shim is the only
        # party that knows whether it can honour it
        payload['createNew'] = True
    if requires_interactive_client:
        payload['requiresInteractiveClient'] = True

    logger.info(f'send [BEGIN]: via {shim.get("agent")} panel shim '
                f'pid={shim.get("pid")} session={session_id}')
    try:
        if shim.get('transport') == 'copilot-ahp':
            from . import copilot_transport
            return copilot_transport.request(shim, payload, timeout + CONNECT_TIMEOUT_SECONDS)
        if shim.get('transport') == 'opencode-api':
            from . import opencode
            if not session_id:
                return {'ok': False, 'accepted': False,
                        'error': 'an OpenCode delivery needs its session id'}
            # an admission call, not a turn: the short cap is the whole point, since a stuck
            # CLI here holds the worker, the busy lock, and - worst case - a service startup
            # the route was resolved when the job was built, and this attempt may be
            # minutes later - a reply that waited on the busy lock while the service was
            # stopped would otherwise be posted into a service the post itself starts
            if opencode.service_status() is False:
                return {'ok': False, 'accepted': False,
                        'error': 'the OpenCode background service has stopped since the '
                                 'route was resolved; nothing was sent'}
            return opencode.send_prompt(
                session_id, text, opencode.API_TIMEOUT_SECONDS,
                resume=shim.get('resume', True), prompt_id=prompt_id)
        return _request_through_repair(shim, payload, timeout + CONNECT_TIMEOUT_SECONDS)
    except PanelUnreachable as e:
        logger.error(f'send [unreachable]: {e}')
        return {'ok': False, 'accepted': False, 'error': f'panel shim unreachable: {e}'}
    except Exception as e:
        logger.error(f'send [exception]: {e}')
        return {'ok': False, 'error': f'{type(e).__name__}: {e}'}
    finally:
        logger.info('send [END]')


def await_turn(shim: Dict[str, Any], injection_id: str, timeout: int) -> Dict[str, Any]:
    """Wait for a turn that `send` left running in the panel, up to `timeout` seconds.

    The answer has the same shape as `send`'s: `pending: true` while the turn goes on, `ok`
    with the reply once it ends. Asking again is always allowed; the shim keeps the turn until
    it has been collected.
    """
    payload = {'op': 'await', 'injectionId': injection_id, 'timeout': timeout}
    try:
        if shim.get('transport') == 'copilot-ahp':
            from . import copilot_transport
            return copilot_transport.request(shim, payload, timeout + CONNECT_TIMEOUT_SECONDS)
        if shim.get('transport') == 'opencode-api':
            # a prompt to the service is admitted, not awaited: the queue behind a running
            # turn is OpenCode's own, and nobody polls it from here
            return {'ok': True, 'pending': False}
        return _request_through_repair(shim, payload, timeout + CONNECT_TIMEOUT_SECONDS)
    except Exception as e:
        logger.error(f'await_turn [exception]: {injection_id} {e}')
        return {'ok': False, 'error': f'{type(e).__name__}: {e}', 'is_transport_error': True}


def is_enabled() -> bool:
    return config.UI_HOOK_MODE != UI_HOOK_OFF
