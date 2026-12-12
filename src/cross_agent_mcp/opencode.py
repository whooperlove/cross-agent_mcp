"""OpenCode transport: the one background service every OpenCode session lives in.

OpenCode has no per-session transcript files and no editor shim to wedge into. One service
owns the session database, and every client - a TUI, `opencode run`, `opencode api` - is a
client of that same service. Two things follow for the bridge:

- a turn the bridge starts through `opencode run` shows up in an open TUI by itself, because
  the TUI is only another subscriber of the same service. There is no "second writer" to
  refuse and no panel socket to find;
- return traffic to an OpenCode sender does not need a panel either: `POST
  /api/session/<id>/prompt` hands the message to the service, which queues it behind any
  running turn and delivers it into the session - rendered live when a TUI has it open,
  executed by the service alone when none does.

Every call here goes through the `opencode` CLI, which reads the service's own registration
(url and password) from the user's state directory. The bridge never parses those files, so
an authentication token never enters a bridge record or a log - the same rule the Copilot
endpoint registry follows.

The service-info lookup is cached briefly: `_return_shim` asks on every send, and a fresh
subprocess per receipt would double the cost of sending for nothing.
"""

import json
import logging
import subprocess
import time
from typing import Any, Dict, Optional

from . import config


logger: logging.Logger = logging.getLogger('cross_agent_mcp.opencode')

# one CLI round trip; these are localhost calls behind a process spawn, so this bounds a
# stuck CLI rather than a slow network
API_TIMEOUT_SECONDS = 10

# `opencode api get /api/info` is asked before every return-route resolution; the answer is
# stable for far longer than this, and the cache exists so a send does not pay for it twice
INFO_CACHE_SECONDS = 15

_info_cached_at: float = 0.0
_info_cache: Optional[Dict[str, Any]] = None


class NotAServiceReply(Exception):
    """The CLI ran but did not say anything the bridge can use - wrong version, bad output."""


def _parse_cli_reply(stdout: str) -> Dict[str, Any]:
    """The first JSON object the CLI printed, with `api_error` set when it is an error body.

    `opencode api` prints the endpoint's JSON answer and, for a failing HTTP status, a plain
    `HTTP 404 Not Found` line after it (and exits non-zero). The JSON body is the reply: an
    error body carries `_tag` (for example `SessionNotFoundError`) and is returned as such,
    because "the service answered no" is different information from "no service answered".
    """
    for line in (stdout or '').splitlines():
        line = line.strip()
        if not line.startswith('{'):
            continue
        try:
            parsed = json.loads(line)
        except ValueError:
            continue
        if not isinstance(parsed, dict):
            continue
        if parsed.get('_tag') or parsed.get('error'):
            return {'api_error': str(parsed.get('message') or parsed.get('_tag') or 'API error')}
        return parsed
    raise NotAServiceReply('the opencode CLI printed no JSON reply')


def _api(method: str, path: str, data: Optional[Dict[str, Any]] = None,
         timeout: float = API_TIMEOUT_SECONDS) -> Optional[Dict[str, Any]]:
    """One call through `opencode api`. None means the service could not be reached at all.

    A reply with `api_error` means the service answered and refused - a missing session, a
    closed one - and is returned, not turned into None: the callers distinguish the two.
    """
    command = [config.OPENCODE_BIN, 'api', method, path]
    if data is not None:
        command += ['--data', json.dumps(data)]
    try:
        completed = subprocess.run(
            command, capture_output=True, text=True, timeout=timeout,
            stdin=subprocess.DEVNULL,
        )
    except FileNotFoundError:
        logger.debug(f'_api [no cli]: {config.OPENCODE_BIN}')
        return None
    except subprocess.TimeoutExpired:
        logger.debug(f'_api [timeout]: {method} {path}')
        return None
    except OSError as e:
        logger.debug(f'_api [exception]: {method} {path} {e}')
        return None

    try:
        return _parse_cli_reply(completed.stdout)
    except NotAServiceReply as e:
        detail = (completed.stderr or completed.stdout or '').strip()[-300:]
        logger.debug(f'_api [unparsed]: {method} {path} {e}: {detail}')
        return None


def service_info(refresh: bool = False) -> Optional[Dict[str, Any]]:
    """Whether the background service is reachable, and what it says about itself.

    Cached: this is asked once per send (the receipt's return-route probe) and once more when
    an answer is on its way back, and the answer does not change within a few seconds.
    """
    global _info_cached_at, _info_cache
    if not refresh and _info_cache is not None and time.time() - _info_cached_at < INFO_CACHE_SECONDS:
        return _info_cache

    info = _api('get', '/api/info', timeout=5)
    if info is None or info.get('api_error'):
        info = None
    _info_cached_at, _info_cache = time.time(), info
    return info


def session_path(session_id: str) -> Optional[str]:
    """The API path for one session, or None when the id is not shaped like one.

    The id is spliced into a path, so its shape is decided before it is used - the same rule
    that keeps a session id out of a store glob.
    """
    from . import discovery
    if not discovery.is_opencode_session_id(session_id):
        return None
    return '/api/session/' + session_id


def session_exists(session_id: str) -> bool:
    """Whether the service is reachable and holds this session. False covers both unknowns."""
    path = session_path(session_id)
    if path is None:
        return False
    reply = _api('get', path, timeout=5)
    return reply is not None and not reply.get('api_error')


def active_session_ids() -> Optional[set]:
    """The ids of sessions running a turn right now, or None when the service is unreachable.

    A prompt to a busy session would steer the running turn - `opencode run` delivers with
    `steer` - so the bridge waits instead, and this is what it waits on.
    """
    reply = _api('get', '/api/session/active', timeout=5)
    if reply is None or reply.get('api_error'):
        return None
    data = reply.get('data')
    return set(data.keys()) if isinstance(data, dict) else set()


def send_prompt(session_id: str, text: str,
                timeout: float = API_TIMEOUT_SECONDS) -> Dict[str, Any]:
    """Hand a message to the service for one session, queued behind any running turn.

    This is return traffic - a reply or a notice - so it asks for `queue`, never `steer`: the
    message must not cut into a turn the sender is in the middle of. The endpoint returns
    once the message is admitted to the session's inbox, not when the session answers it.

    The answer is shaped like a panel shim's, because that is how it is consumed:

    - `ok: True, accepted: True` - the service took the message;
    - `ok: False, accepted: False` - nothing left this machine (no CLI, an unreachable
      service, a refusal, a body the CLI could not carry), which the outbox classifies as
      never-landed and may retry after re-resolving the route;
    - `ok: False` with no `accepted` - the request may already have been admitted and a
      duplicate would run the turn twice, so nothing is retried and the session's own
      transcript is where the answer will be read from.
    """
    path = session_path(session_id)
    if path is None:
        return {'ok': False, 'accepted': False,
                'error': f'not an OpenCode session id: {session_id!r}'}

    # The body rides as one argument of `opencode api`, the CLI's only way to send it: it
    # takes neither stdin nor a file. Two consequences are accepted rather than worked
    # around with a second implementation of the CLI's own auth: the text is visible in a
    # `ps` listing for the life of the call, and a body past the kernel's per-argument
    # limit (~128 KiB on Linux) cannot be sent this way at all - it fails below, as
    # never-landed, rather than arriving cut.
    data = json.dumps({'text': text, 'delivery': 'queue'})
    try:
        completed = subprocess.run(
            [config.OPENCODE_BIN, 'api', 'post', path + '/prompt', '--data', data],
            capture_output=True, text=True, timeout=timeout, stdin=subprocess.DEVNULL,
        )
    except FileNotFoundError:
        return {'ok': False, 'accepted': False,
                'error': f'CLI not found: {config.OPENCODE_BIN}'}
    except subprocess.TimeoutExpired:
        return {'ok': False,
                'error': f'the service did not confirm the prompt within {timeout}s. It may '
                         'already be queued in the session; it is not re-sent, and the '
                         "session's transcript is where its answer will be read from."}
    except OSError as e:
        return {'ok': False, 'accepted': False,
                'error': f'the prompt could not be handed to the CLI: {e}'}

    try:
        reply = _parse_cli_reply(completed.stdout)
    except NotAServiceReply:
        detail = (completed.stderr or completed.stdout or 'no reply printed').strip()[-200:]
        return {'ok': False, 'accepted': False,
                'error': f'the service did not answer the prompt call: {detail}'}
    if reply.get('api_error'):
        return {'ok': False, 'accepted': False, 'error': str(reply['api_error'])}
    return {'ok': True, 'accepted': True, 'sessionId': session_id}


def return_route(session_id: str) -> Optional[Dict[str, Any]]:
    """The transport record for delivering return traffic into an OpenCode session.

    Resolved like a panel: the service must be reachable and must hold the session. The
    record carries no address and no credential - `opencode api` finds both on its own - only
    the service pid, so a delivery log can say which service answered.
    """
    if not session_id:
        return None
    info = service_info()
    if info is None:
        return None
    if not session_exists(session_id):
        return None
    return {'agent': config.AGENT_OPENCODE, 'transport': 'opencode-api',
            'pid': info.get('pid')}
