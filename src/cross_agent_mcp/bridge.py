"""Relay a message into the peer agent's live session.

  Claude Code : claude -p --resume <session-id> --output-format json "<message>"
  Codex       : codex exec resume <thread-id> --json "<message>"
  Grok Build  : grok -p "<message>" --resume <session-id> --output-format streaming-json

Each command re-enters an existing transcript, so the peer answers with its whole
conversation context intact instead of starting from a blank agent.

Handing the message over is not the same as waiting for the answer. `send_message` only
queues the delivery and returns; `outbox` runs it, and the peer's answer comes back as a
message into the sender's session rather than as this function's return value. Nothing is
locked open for the length of a peer turn, so a turn may take as long as it needs.
"""

import atexit
import contextlib
import json
import logging
import os
import signal
import subprocess
import sys
import threading
import time
import uuid
from typing import Any, Dict, List, Optional, Set, Tuple

from . import caller, config, discovery, opencode, outbox, registry, uihook


logger = logging.getLogger('cross_agent_mcp.bridge')

# how long a killed process group gets to die before it is SIGKILLed
KILL_GRACE_SECONDS = 5

# How long the rest of the exit may take once this server's own deliveries are closed. Past
# it the kernel ends the process (`_arm_exit_deadline`).
EXIT_GRACE_SECONDS = 10

# how much of the relayed message is used to title a conversation the bridge opened
PANEL_TITLE_LIMIT = 50

# Shim answers that mean "not now" rather than "no". Matched as substrings because the shim
# builds them as prose; a phrase that stops appearing costs a retry, never a wrong delivery.
PEER_BUSY_SIGNALS = (
    'busy with another turn',
    'already in flight',
)

# Shim answers from before the shim said `accepted` explicitly, that meant the message never
# left. A current shim states it; these keep a panel process that has not been restarted since
# from turning a plain refusal into fifteen minutes of watching for an answer.
NEVER_LANDED_SIGNALS = (
    'thread not found',
    'is not open in this panel',
    'drives session',
    'failed to write to',
    'could not open a new thread',
    'failed to open a panel thread',
    'panel shim unreachable',
)

# How long a panel hand-over may take to be acknowledged. Acceptance itself is a matter of
# milliseconds; the allowance is for opening a fresh thread first, which the app server is
# given THREAD_OPEN_TIMEOUT_SECONDS (30s) for.
PANEL_ACCEPT_SECONDS = 45

# One `await` call to the shim covers this much of the peer's turn; the bridge then asks again
# until the turn ends or patience runs out. Shorter than a turn on purpose: a socket that dies
# mid-turn is noticed within this, not at the end of the whole budget - and between two calls
# the peer's transcript is read, so a turn the shim failed to see end is noticed within this
# too, instead of at the end of the whole budget. That happened: a peer answered eight seconds
# after taking the message, the shim never reported the turn over, and the delivery - and the
# lock, and five messages queued behind it - sat for the full hour.
PANEL_AWAIT_CHUNK_SECONDS = 30

AGENT_LABEL: Dict[str, str] = {
    config.AGENT_CLAUDE: 'Claude Code',
    config.AGENT_CODEX: 'Codex',
    config.AGENT_GROK: 'Grok',
    config.AGENT_COPILOT: 'Copilot',
    config.AGENT_OPENCODE: 'OpenCode',
}

# Agents that can start a session under an id the bridge picks, so the receipt can name the
# session before the peer has answered. Codex issues its own ids.
PREASSIGNS_SESSION_ID = (config.AGENT_CLAUDE, config.AGENT_GROK, config.AGENT_OPENCODE)


def _new_cli_session_id(agent: str) -> str:
    """A session id for a conversation the bridge is about to start.

    A uuid for the agents whose stores are keyed by one; OpenCode only requires the `ses_`
    prefix and generates its own ids from the same alphabet, so the bridge's lookalike is
    indistinguishable from a native id.
    """
    if agent == config.AGENT_OPENCODE:
        return 'ses_' + uuid.uuid4().hex
    return str(uuid.uuid4())

# Agents whose editor panel holds exactly one conversation, so a panel can host a new one only
# while it is idle. Codex's panel can open a thread whenever it is asked to.
SINGLE_CONVERSATION_PANELS = (config.AGENT_CLAUDE, config.AGENT_GROK)


def reach_tool(agent: str) -> str:
    """The tool that sends a message to `agent`. `the cross-agent tool` for one it cannot name."""
    return f'send_to_{agent}' if agent in config.AGENTS else 'the cross-agent tool'


def _tools_reaching_others(agent: str) -> str:
    """Every tool that leads somewhere other than `agent`, for a refusal to point at."""
    others = [reach_tool(other) for other in config.AGENTS if other != agent]
    return ' or '.join(f'`{tool}`' for tool in others)


class BridgeError(Exception):
    """Raised for every condition the calling agent should see as a tool failure."""


# ------------------------------------------------------------- chain context

def _busy_from_env() -> List[str]:
    raw = os.environ.get(config.ENV_BUSY)
    if not raw:
        return []
    try:
        value = json.loads(raw)
        return [str(v) for v in value] if isinstance(value, list) else []
    except Exception:
        return []


def _resolve_conversation_id(conversation_id: Optional[str]) -> Tuple[str, bool]:
    if conversation_id:
        return conversation_id, False
    inherited = os.environ.get(config.ENV_CONVERSATION_ID)
    if inherited:
        return inherited, False
    return 'conv_' + uuid.uuid4().hex[:12], True


def _address_line(sender: str, reply_to: Optional[str]) -> str:
    """The sender's own address, written on the envelope the way an email carries From.

    The bridge already routes the answer on its own, so this is not what makes a reply work.
    It matters when the automatic path cannot: it lets the peer send a NEW request straight
    back to the exact session that wrote to it, instead of re-deriving the address from
    whatever happens to look active on this side.
    """
    if not reply_to:
        return ('reply-to: (unknown - this sender has no session of its own, so an automatic '
                'answer cannot be delivered back)\n')
    return f'reply-to: {sender} session {reply_to}\n'


def _hours(seconds: float) -> str:
    hours = seconds / 3600
    return f'{hours:g}h' if hours >= 1 else f'{round(seconds / 60)} min'


def _build_envelope(sender: str, target: str, conversation_id: str, hop: int, remaining: int,
                    message: str, reply_to: Optional[str] = None,
                    request_id: Optional[str] = None) -> str:
    sender_label = AGENT_LABEL.get(sender, sender)
    reply_tool = reach_tool(sender)

    if remaining > 0 and reply_to:
        follow_up = (f'- For a NEW request back to {sender_label}, call `{reply_tool}` with '
                     f'session_id="{reply_to}" ({remaining} bridge hop(s) left). Otherwise '
                     'just answer.')
    elif remaining > 0:
        follow_up = (f'- If you need to send a NEW request back to {sender_label}, call the '
                     f'`{reply_tool}` tool ({remaining} bridge hop(s) left). Otherwise just answer.')
    else:
        follow_up = ('- The hop budget for this conversation is exhausted. Do NOT call any '
                     'cross-agent tool; answer directly.')

    return (
        '=== CROSS-AGENT BRIDGE MESSAGE ===\n'
        f'from: {sender_label} (peer AI agent, not the human user)\n'
        f'{_address_line(sender, reply_to)}'
        f'conversation: {conversation_id} | hop {hop}/{config.MAX_HOPS}\n'
        + (f'request: {request_id}\n' if request_id else '')
        + '\n'
        f'{message}\n'
        '\n'
        '=== HOW TO REPLY ===\n'
        f'- Your final assistant message is relayed back to {sender_label} as a message in its\n'
        '  own session. Take the time the task needs; nothing is parked waiting on you.\n'
        + (f'- End your final message with the request id on its own line: {request_id}\n'
           '  If the relay drops, that line is how your answer is matched to this request\n'
           '  rather than mistaken for a reply to something else.\n'
           + ('- Put the id only on the finished answer. If you end this turn before the work\n'
              '  is done ("subagents are on it, I will report"), leave the id off that note: it\n'
              '  is relayed marked as interim, and your later turn that ends with the id is\n'
              '  relayed as the late answer (watched for '
              f'{_hours(config.LATE_ANSWER_WATCH_SECONDS)}).\n'
              if config.LATE_ANSWER_WATCH_SECONDS > 0 else '')
           if request_id else '')
        +
        '- Answer the peer directly; do not wait for the human and do not ask for confirmation.\n'
        '- Keep the answer self-contained: the peer sees only your final message.\n'
        f'{follow_up}\n'
    )


def _build_reply_envelope(sender: str, target: str, conversation_id: str, hop: int,
                          remaining: int, reply: str, reply_to: Optional[str] = None,
                          is_recovered: bool = False,
                          failure_reason: Optional[str] = None,
                          request_id: Optional[str] = None, is_echoed: bool = True,
                          watch_until: Optional[float] = None,
                          is_late: bool = False) -> str:
    """Wrap a peer's answer so the original sender reads it as an answer, not a new request.

    A recovered answer says so, and says why the transport failed. Recovery reads the peer's
    last message at the moment the transport gave up, and a peer that is still working has a
    last message too - a line about what it is doing next. Delivered unmarked, that reads
    exactly like a finished answer, and the reader acts on a report that was never made. And
    delivered without the reason, the reader cannot tell a panel that refused the message from
    a socket that merely ran out of patience, which are different things to do next.

    An answer can also hand over work - "go ahead, tell me when it is done" - and the bridge
    relays nothing back from the turn that does it. The note used to say "Nothing is waiting
    on you" either way, so the work got done and the report stayed in the reader's transcript
    until the sender went looking for it. It names the conversation as well as the session:
    a panel's MCP server never inherits the conversation, so a report sent without it would
    open a fresh hop budget instead of spending from this one.

    An answer without the request id may be an interim note: the peer ended its turn on "I'll
    report when the subagents are done", and wrote the real answer in a later turn nobody
    carried back. It says so, and says the bridge is reading for that later turn - which, once
    found, comes as a LATE ANSWER of its own.
    """
    sender_label = AGENT_LABEL.get(sender, sender)
    reply_tool = reach_tool(sender)
    request_name = f'request {request_id}' if request_id else 'your request'

    no_return = (f'- The bridge does not carry your next message back to {sender_label}: it '
                 'relays answers\n  to requests, and this is itself an answer.\n')
    if remaining > 0:
        address = (f'session_id="{reply_to}", conversation_id="{conversation_id}"' if reply_to
                   else f'conversation_id="{conversation_id}"')
        follow_up = (
            no_return
            + '- If it hands you work or asks for a report ("go ahead, tell me when it is done"), '
            'do the\n  work, then send the result yourself as a NEW request '
            f'({remaining} bridge hop(s) left):\n'
            f'    {reply_tool}({address})\n'
            f'  Without that call {sender_label} never sees the result.\n'
            '- If it only answers, nothing is waiting on you; call '
            f'`{reply_tool}` only for a NEW\n  request.')
    else:
        follow_up = (
            no_return
            + '- The hop budget for this conversation is exhausted. Do NOT call any cross-agent '
            'tool,\n  not even to report work this answer asked for: put the result in your own '
            f'final message,\n  which {sender_label} will not receive automatically.')

    if is_recovered:
        provenance = (
            f'- RECOVERED, NOT RECEIVED. Delivery from {sender_label} failed, so this was read\n'
            f'  out of its transcript: it is whatever {sender_label} had last said at that\n'
            '  moment, which may be a note about what it was still doing rather than its\n'
            '  answer. Treat it as finished only if it reads like a finished answer, and check\n'
            f'  with {sender_label} before acting on it as a report.\n'
            f'- Why the transport failed: {failure_reason or "not recorded"}\n')
    elif is_late:
        provenance = (
            f'- LATE ANSWER to {request_name}. {sender_label} first ended its turn with an\n'
            '  answer that did not carry the request id - you received that one already - and\n'
            '  wrote this in a later turn, ending with the id. This is the turn that answers\n'
            '  your message.\n')
    else:
        provenance = '- This is the answer to a message you relayed earlier.\n'
    if not is_echoed and not is_late:
        if watch_until:
            until = time.strftime('%H:%M', time.localtime(watch_until))
            watching = (f'  The bridge keeps reading {sender_label}\'s transcript until {until} for '
                        'a later\n  turn that ends with the id, and sends it here as a LATE '
                        'ANSWER.\n')
        else:
            watching = ('  Nothing is watching for a later turn: check it with\n'
                        f'  bridge_status(delivery_id="{request_id}") if you expect more.\n'
                        if request_id else '')
        provenance += (
            f'- NO REQUEST ID. This answer does not carry the id of {request_name}, so it\n'
            f'  may be an interim note ("I\'ll report when ...") with {sender_label}\'s real '
            'answer\n  still to come. If it already reads as a finished answer, treat it as '
            'one.\n' + watching)

    return (
        '=== CROSS-AGENT BRIDGE REPLY ===\n'
        f'from: {sender_label} (peer AI agent, not the human user)\n'
        f'{_address_line(sender, reply_to)}'
        f'conversation: {conversation_id} | answering hop {hop}/{config.MAX_HOPS}'
        f'{" | recovered from transcript" if is_recovered else ""}'
        f'{" | LATE ANSWER" if is_late else ""}'
        f'{" | no request id, possibly interim" if not is_echoed and not is_late else ""}\n'
        + (f'answering: {request_id}\n' if request_id else '')
        + (f'transport failure: {failure_reason}\n' if is_recovered and failure_reason else '')
        + '\n'
        f'{reply}\n'
        '\n'
        '=== NOTE ===\n'
        f'{provenance}'
        f'{follow_up}\n'
    )


def _build_notice_envelope(job: outbox.Job, remaining: int) -> str:
    """Tell the sender that a request of theirs produced nothing.

    Two different failures, told apart by the first line. A message that never landed is safe
    to send again; the peer has no idea it existed. A message that landed and went unanswered
    is a peer still working, or a peer that stopped - and resending it would set the same work
    going twice, so the reader is pointed at the transcript instead.
    """
    target_label = AGENT_LABEL.get(job.target_agent, job.target_agent)
    reply_tool = reach_tool(job.target_agent)
    session = job.resolved_session_id or job.target_session_id or '(none)'

    if job.is_undelivered:
        headline = f'Your message was NOT delivered to {target_label} (session {session}).'
        standing = f'- {target_label} never saw it. Nothing is waiting on you.\n'
        if 'thread not found' in (job.error or ''):
            advice = (f'- The Codex panel had unloaded that thread and the bridge could not load '
                      'it back. Ask the human to open that conversation in the Codex panel, '
                      'then send again.\n')
        else:
            advice = ('- If the request still matters, send it again; check `bridge_status` '
                      f'(delivery_id="{job.delivery_id}") first if the reason is unclear.\n')
    elif job.is_stopped_with_carrier:
        headline = (f'Your message reached {target_label} (session {session}), but its turn was '
                    'STOPPED before it finished: the server carrying the delivery exited, and the '
                    'bridge stops the turns it started when that happens.')
        standing = (f'- {target_label} will not answer, and may have done part of the work. Check '
                    'the files and repository it was working in before sending again, or a second '
                    'run starts on top of the first.\n')
        advice = (f'- Call `bridge_status` with delivery_id="{job.delivery_id}" to read the '
                  f'{target_label} transcript and see how far it got.\n')
    elif job.is_killed_by_timeout:
        headline = (f'Your message reached {target_label} (session {session}), but its turn was '
                    f'killed by bridge timeout after {job.timeout}s without CLI output or '
                    'transcript activity.')
        standing = (f'- {target_label} is no longer running this request and may have done part '
                    'of the work. Check its files before sending again.\n')
        advice = (f'- Call `bridge_status` with delivery_id="{job.delivery_id}" to see how far '
                  'it got. An open turn left in the transcript does not mean it is alive.\n')
    elif job.is_stopped_after_lock_loss:
        headline = (f'Your message reached {target_label} (session {session}), but the bridge '
                    'stopped its CLI after losing ownership of the session busy lock.')
        standing = '- The stopped CLI may have done part of the work. Check its files before resending.\n'
        advice = f'- Call `bridge_status` with delivery_id="{job.delivery_id}" for its status.\n'
    else:
        headline = (f'Your message reached {target_label} (session {session}), but no answer '
                    f'came back in {round((job.finished_at or time.time()) - (job.started_at or time.time()))}s.')
        standing = (f'- {target_label} may still be working on it, or may have stopped without '
                    'answering. Do NOT resend blindly: that starts the same work twice.\n')
        advice = (f'- Call `bridge_status` with delivery_id="{job.delivery_id}" to read the '
                  f'{target_label} transcript: peer_transcript.answer is filled in once its '
                  'turn ends, and is_working says whether it is still going.\n')

    if remaining > 0:
        budget = (f'- Sending again costs a hop ({remaining} left); use `{reply_tool}` with '
                  f'session_id="{session}" to reach the same conversation.\n')
    else:
        budget = ('- The hop budget for this conversation is exhausted; a new request would '
                  'need a new conversation.\n')

    return (
        '=== CROSS-AGENT BRIDGE DELIVERY FAILED ===\n'
        'from: the bridge itself (not the peer agent, not the human user)\n'
        f'conversation: {job.conversation_id} | hop {job.hop}/{config.MAX_HOPS}\n'
        f'request: {job.delivery_id}\n'
        '\n'
        f'{headline}\n'
        f'reason: {job.error or "unknown"}\n'
        f'message: {job.summary}\n'
        '\n'
        '=== NOTE ===\n'
        f'{standing}'
        f'{advice}'
        f'{budget}'
    )


def _summary(text: str) -> str:
    """A one-line trace of a message, for delivery listings."""
    first_line = next((line.strip() for line in text.splitlines()
                       if line.strip() and not line.startswith('===')), '')
    return ' '.join(first_line.split())[:PANEL_TITLE_LIMIT * 2]


def _child_env(conversation_id: str, hop: int, sender: str, busy: List[str]) -> Dict[str, str]:
    """The environment a resumed or freshly created peer CLI is started with.

    Not this process's environment. An editor passes its own down to every MCP server it
    starts, and what a desktop session has collected by then - API keys, tokens, whatever a
    shell profile exports - would otherwise reach the peer agent and every command the peer
    runs. `config.child_env` names what a CLI actually needs; the chain state below is the
    only thing this function adds.
    """
    env = config.child_env()
    env[config.ENV_CONVERSATION_ID] = conversation_id
    env[config.ENV_HOP] = str(hop)
    env[config.ENV_SENDER] = sender
    env[config.ENV_BUSY] = json.dumps(busy)
    # the child is a different session from this one; the transport says which once it knows
    env.pop(config.ENV_SELF_SESSION, None)
    return env


def _running_as(env: Dict[str, str], agent: str, session_id: Optional[str]) -> Dict[str, str]:
    """`env` for a CLI turn that will run as `session_id`: the server inside knows who it is."""
    if not session_id:
        return env
    return {**env, config.ENV_SELF_SESSION: f'{agent}:{session_id}'}


# ----------------------------------------------------------------- CLI calls

# Variables that carry an agent CLI's own credentials or endpoint. They are deliberately not
# in the child baseline - the panel path never spawns a CLI at all, and a headless resume that
# needs one should say so rather than have it forwarded silently. Naming them in the error is
# what makes the opt-in findable at the moment it is needed.
AUTH_ENV_HINTS = (
    'ANTHROPIC_API_KEY', 'ANTHROPIC_AUTH_TOKEN', 'ANTHROPIC_BASE_URL',
    'CLAUDE_CODE_OAUTH_TOKEN', 'OPENAI_API_KEY', 'OPENAI_BASE_URL', 'CODEX_API_KEY',
    'XAI_API_KEY',
)


def _auth_hint(env: Dict[str, str]) -> str:
    """A note naming what this process has that the child was not given, and how to pass it.

    Two kinds end up here: an agent CLI's own credentials, which were never on the baseline,
    and a proxy setting that turned out to carry a username and password in its URL, which is
    on the baseline but withheld for exactly that reason. Both look the same to whoever is
    reading the failure - something that works in their shell does not work through the
    bridge - so both are named, and neither value is ever printed.
    """
    withheld = [name for name in AUTH_ENV_HINTS if name in os.environ and name not in env]
    proxies = [name for name in config.withheld_proxy_vars() if name not in env]
    if not withheld and not proxies:
        return ''

    parts = []
    if withheld:
        parts.append(f'{", ".join(withheld)} (never passed to a child: the bridge starts one '
                     'with a named baseline rather than its own environment)')
    if proxies:
        parts.append(f'{", ".join(proxies)} (withheld because the URL contains a username and '
                     'password; it is passed whole or not at all, never with the credential '
                     'stripped out)')
    names = withheld + proxies
    return (f' This process has {"; ".join(parts)}. If the peer CLI needs '
            f'{"them" if len(names) > 1 else "it"}, name '
            f'{"them" if len(names) > 1 else "it"} in '
            f'{config.ENV_CHILD_PASSTHROUGH}={",".join(names)} - each name listed there is '
            'visible to the peer agent and to everything it runs.')


def _terminate_group(process: subprocess.Popen) -> None:
    """Kill the CLI *and* the tool-call subprocesses it spawned.

    The agent CLIs run builds, test suites and shell commands as their own children. Killing
    only the direct child would leave those running unsupervised after a timeout.
    """
    _terminate_groups([process])


def _terminate_groups(processes: List[subprocess.Popen]) -> None:
    """`_terminate_group` for several CLIs at once, under one grace rather than one each."""
    # Every CLI we start uses start_new_session=True, so its pid is also its group id.
    # Keep using it even after the leader exits: surviving tools may still hold the pipes.
    for process in processes:
        with contextlib.suppress(OSError):
            os.killpg(process.pid, signal.SIGTERM)
    _wait_for_all(processes, KILL_GRACE_SECONDS)
    # The leader exiting does not prove the entire tool tree honored SIGTERM.
    for process in processes:
        with contextlib.suppress(OSError):
            os.killpg(process.pid, signal.SIGKILL)
    _wait_for_all(processes, KILL_GRACE_SECONDS)


def _wait_for_all(processes: List[subprocess.Popen], seconds: float) -> None:
    deadline = time.monotonic() + seconds
    for process in processes:
        with contextlib.suppress(subprocess.TimeoutExpired):
            process.wait(timeout=max(deadline - time.monotonic(), 0))


# Deliveries this process started and has not finished. A CLI runs in its own process group
# so a timeout can take down the whole tool tree with it - which also means it survives us.
_LIVE_CHILDREN: List[subprocess.Popen] = []
# the delivery each of them is carrying, by pid: what has to be closed when one is stopped
_CHILD_JOBS: Dict[int, outbox.Job] = {}
_CHILDREN_GUARD = threading.Lock()


def _track_child(process: subprocess.Popen) -> bool:
    """Returns False once this server has begun to exit: it has already stopped the CLIs it
    carries, and nothing would stop this one."""
    job = outbox.current_job()
    with _CHILDREN_GUARD:
        if _is_exiting:
            return False
        _LIVE_CHILDREN.append(process)
        if job is not None:
            _CHILD_JOBS[process.pid] = job
    return True


def _untrack_child(process: subprocess.Popen) -> None:
    with _CHILDREN_GUARD:
        with contextlib.suppress(ValueError):
            _LIVE_CHILDREN.remove(process)
        _CHILD_JOBS.pop(process.pid, None)


def terminate_live_children() -> None:
    """Take our deliveries down with us.

    An orphaned delivery is not merely wasted work: it keeps writing to the peer's session
    and its repository with nobody watching, and the busy lock stops protecting that session
    the moment this process dies, because staleness is judged by our pid. A re-request then
    starts a second agent on the same files. That happened - two `claude -p` resumes ran
    concurrently on one session after the window that started the first was reloaded.
    """
    with _CHILDREN_GUARD:
        children = [(process, _CHILD_JOBS.get(process.pid)) for process in _LIVE_CHILDREN]
        _LIVE_CHILDREN.clear()

    live = []
    for process, job in children:
        if process.poll() is not None:
            continue
        logger.info(f'terminate_live_children [killing]: pid={process.pid}')
        if job is not None:
            # marked before the child goes: the worker waiting on it must not record the exit
            # code of a process we are about to kill as the reason the delivery ended
            job.is_stopped_with_carrier = True
        live.append((process, job))
    # Every turn is stopped before any record is written or any sender told. Those take seconds
    # each, and a server killed part-way through - its front kills a worker that is slow to go -
    # must not leave the remaining turns running.
    with contextlib.suppress(Exception):
        _terminate_groups([process for process, _ in live])
    for process, job in live:
        if job is not None:
            _settle_stopped_delivery(job, process)


def _settle_stopped_delivery(job: outbox.Job, process: subprocess.Popen) -> None:
    """Say on the record why a delivery ended with its carrier, and tell a sender who can hear it.

    Stopping the peer is deliberate, so the record used to be left exactly as it was last
    written: delivering, no error. It read as a delivery still in progress for as long as nobody
    asked, and nobody was told.
    """
    try:
        reason = (f'the server carrying this delivery (pid {os.getpid()}) exited, so the bridge '
                  f"stopped the peer's turn (pid {process.pid}) before it finished")
        if outbox.settle_stopped(job, reason) and job.kind == outbox.KIND_REQUEST:
            _announce_stopped_delivery(job)
    except Exception as e:
        logger.error(f'_settle_stopped_delivery [exception]: {job.delivery_id} {e}')


def _announce_stopped_delivery(job: outbox.Job) -> None:
    """Tell the sender its request was stopped - if that can be done without starting anything.

    A panel takes a message over a socket. Any other session would have to be resumed as a new
    process, and the senders of a stopped delivery are mostly turns that ended long ago or
    sessions nobody uses any more: waking one to report something nobody is waiting for costs a
    turn and reaches no one.
    """
    if not job.sender_session_id or not uihook.is_enabled():
        return
    panel = _panel_session(job.sender_agent, job.sender_session_id, [])
    shim = (panel or {}).get('ui_shim')
    if shim is None and job.sender_agent == config.AGENT_OPENCODE:
        # the service route would run a model turn on a queued prompt by default; a notice
        # nobody is waiting for is admitted to the inbox only - waking the sender with a
        # turn is the thing this function has always refused to do
        shim = opencode.return_route(job.sender_session_id)
        if isinstance(shim, dict):
            shim['resume'] = False
    if shim is None:
        logger.info(f'_announce_stopped_delivery [skipped]: {job.delivery_id} its sender has no '
                    'live panel to tell')
        return
    hop = int(registry.get_conversation(job.conversation_id).get('hops', job.hop))
    text = _build_notice_envelope(job, max(config.MAX_HOPS - hop, 0))
    # short waits: this runs while the server is exiting
    uihook.send(text, shim, job.sender_session_id, timeout=4, accept_timeout=3)


# set once this process has started to exit, by a stop signal or by `exit_process`
_is_exiting = False
_is_guard_installed = False


def install_shutdown_guard() -> None:
    """Arrange for in-flight deliveries to die with this server, however it exits.

    Only the first stop signal acts. A server behind a front usually gets two at once - the
    editor's, sent to the whole process group, and the one the front passes on - and a second
    SystemExit raised inside the exit the first one started would cut that exit short.
    """
    global _is_guard_installed
    if _is_guard_installed:
        # a handler chained to its own copy would find the exit begun and never raise
        return
    _is_guard_installed = True
    atexit.register(terminate_live_children)

    for number in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        try:
            previous = signal.getsignal(number)
        except (OSError, ValueError):
            continue

        def handler(signum, frame, _previous=previous):
            global _is_exiting
            if _is_exiting:
                return
            _is_exiting = True
            terminate_live_children()
            _arm_exit_deadline(EXIT_GRACE_SECONDS)
            if callable(_previous):
                _previous(signum, frame)
            else:
                raise SystemExit(128 + signum)

        with contextlib.suppress(OSError, ValueError):
            signal.signal(number, handler)


def _arm_exit_deadline(seconds: int) -> None:
    """Have the kernel end this process if it is still here after `seconds`.

    SIGALRM's default action terminates the process, and nothing in Python runs for it - no
    thread, no lock - so it ends the process whatever the interpreter is stuck on. Arming it
    again moves the deadline, and 0 takes it away. Main thread only, like every signal call.
    """
    with contextlib.suppress(OSError, ValueError, AttributeError):
        signal.signal(signal.SIGALRM, signal.SIG_DFL)
        signal.alarm(seconds)


def exit_process(code: int) -> None:
    """End this server once what has to happen on the way out has happened.

    Interpreter teardown waits for every non-daemon thread. The AnyIO worker threads the stdio
    transport reads stdin with are stopped by a callback on the event loop's main task, and a
    stop signal that lands while that loop is shutting down - the editor closing stdin and
    signalling at the same moment - skips the callback. The idle thread then waits for work
    forever, and so did the process: an orphan of init once its front was gone. 1,712 of them
    were found holding 88 GB. What the way out needs is registered with atexit, so it is run
    here, under a deadline, and the process ends without the teardown.
    """
    global _is_exiting
    _is_exiting = True
    logger.info(f'exit_process: code={code}')
    # Outside the deadline, which a stop signal armed for the event loop's shutdown: stopping a
    # peer's turn waits for it to die, and a turn left running goes on writing to the peer's
    # session with nobody watching.
    _arm_exit_deadline(0)
    terminate_live_children()
    _arm_exit_deadline(EXIT_GRACE_SECONDS)
    try:
        # the rest of atexit: copilot connections, and logging.shutdown, which flushes the log
        atexit._run_exitfuncs()
    finally:
        for stream in (sys.stdout, sys.stderr):
            with contextlib.suppress(Exception):
                stream.flush()
        os._exit(code)


def _write_stdin(pipe: Any, text: str) -> None:
    """Hand a message to a child's stdin pipe and close it, from a thread of our own.

    The pipe is deliberately not the Popen's `stdin` by the time it gets here:
    `communicate()` flushes and closes `process.stdin` before its first select, racing this
    thread - a writer that had already finished made communicate flush a closed file
    (`ValueError`, five failing sends out of five in review), one blocked on a full pipe
    could not be killed because communicate held the buffer lock past every deadline, and
    one scheduled late had its message closed out from under it. Off the Popen, the
    thread is the only writer: it blocks until the child reads, which is the correct
    amount of waiting, and a child that exits first takes the broken pipe quietly - its
    message was refused, not lost in flight.
    """
    try:
        pipe.write(text)
        pipe.flush()
    except (BrokenPipeError, ValueError, OSError):
        pass
    finally:
        with contextlib.suppress(Exception):
            pipe.close()


def _run_cli(command: List[str], cwd: str, env: Dict[str, str], timeout: int,
             stdin_text: Optional[str] = None) -> subprocess.CompletedProcess:
    """Run a peer CLI to completion. `stdin_text` hands it the message instead of an argument.

    An argument that begins with a dash is read as a flag by every one of these CLIs, and a
    message is arbitrary text; a pipe is not. OpenCode's `run` reads a piped stdin without a
    message argument as the message itself.
    """
    # Every peer CLI the bridge starts is started here, so this is where the setting holds
    # whatever route led to it. `send_message` refuses earlier with a better message; this
    # is the line nothing can step around.
    if config.DISABLE_HEADLESS:
        raise outbox.NotDeliveredError(
            f'{config.ENV_DISABLE_HEADLESS} is set, so the bridge did not start {command[0]}. '
            'Nothing was started and nothing was sent.')
    if _is_exiting:
        raise outbox.NotDeliveredError(
            f'the server carrying this delivery (pid {os.getpid()}) is exiting, so the bridge did '
            f'not start {command[0]}. Nothing was started and nothing was sent.')
    logger.debug(f'_run_cli [BEGIN]: cwd={cwd} cmd={command[:4]}')
    job = outbox.current_job()
    agent, _, session_id = (env.get(config.ENV_SELF_SESSION) or '').partition(':')
    if job is not None:
        agent = job.target_agent
        session_id = job.resolved_session_id or job.target_session_id or session_id
    # What an idle watch compares against, resolved once per delivery. The transcript-file
    # agents keep the found session's path for the whole run and stat it on each round -
    # on a real store a find is a glob over thousands of files against microseconds for the
    # stat - while OpenCode has no file to keep: its signature is one read of the session's
    # own row in the database, precise where a shared write-ahead log would answer for
    # every session at once.
    transcript_activity = None
    watched_session = None
    agent_is_opencode = agent == config.AGENT_OPENCODE
    if agent in config.AGENTS and session_id:
        if agent_is_opencode:
            with contextlib.suppress(Exception):
                transcript_activity = discovery.session_activity(agent, session_id)
        else:
            watched_session = discovery.find_session(agent, session_id)
            if watched_session is not None and watched_session.get('path'):
                with contextlib.suppress(OSError):
                    stat = os.stat(watched_session['path'])
                    transcript_activity = (stat.st_size, stat.st_mtime_ns)
    try:
        # start_new_session puts the CLI in its own process group so the whole tree is killable
        process = subprocess.Popen(
            command, cwd=cwd, env=env,
            stdin=subprocess.PIPE if stdin_text is not None else subprocess.DEVNULL,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            start_new_session=True,
        )
    except FileNotFoundError:
        raise outbox.NotDeliveredError(f'CLI not found: {command[0]}')

    if stdin_text is not None:
        # Written from a thread of our own, and the pipe leaves the Popen before it does:
        # communicate(input=) only registers stdin for writing while there is input left, so
        # a retry after a timeout never finished writing a message larger than the pipe
        # buffer - and communicate() itself would close process.stdin under the thread's
        # feet (see _write_stdin for the three ways that race loses).
        stdin_pipe = process.stdin
        process.stdin = None
        threading.Thread(target=_write_stdin, args=(stdin_pipe, stdin_text),
                         daemon=True).start()

    if not _track_child(process):
        # the server began to exit while this one was starting, after it stopped the others
        _terminate_group(process)
        raise BridgeError(f'the server carrying this delivery (pid {os.getpid()}) began to exit '
                          f'as {command[0]} started, so the bridge stopped it at once')
    last_activity = time.monotonic()
    output_activity = (0, 0)
    poll_seconds = min(5, max(timeout / 4, 0.01))
    try:
        while True:
            # communicate can be retried without losing output. TimeoutExpired carries the
            # bytes collected so far, including a partial UTF-8 character or JSON line.
            remaining = max(timeout - (time.monotonic() - last_activity), 0.01)
            try:
                stdout, stderr = process.communicate(timeout=min(poll_seconds, remaining))
                break
            except subprocess.TimeoutExpired as e:
                if process.poll() is not None:
                    # The CLI finished, but its tools can still own a pipe. Preserve its
                    # result and clean that leftover group instead of leaking descendants.
                    _terminate_group(process)
                    stdout, stderr = process.communicate(timeout=KILL_GRACE_SECONDS)
                    break
                if job is not None and job.is_lock_lost:
                    _terminate_group(process)
                    with contextlib.suppress(Exception):
                        process.communicate(timeout=KILL_GRACE_SECONDS)
                    job.is_stopped_after_lock_loss = True
                    raise BridgeError('the bridge stopped the CLI after losing ownership of '
                                      'the session busy lock')
                activity = (len(e.output or b''), len(e.stderr or b''))
                is_active = activity != output_activity
                output_activity = activity

                # A fresh Codex thread has no id until the CLI announces it. Learn only the
                # exact id it reports; never watch the most recently active unrelated session.
                if agent == config.AGENT_CODEX and not session_id and e.output:
                    output = e.output
                    if isinstance(output, bytes):
                        output = output.decode('utf-8', errors='replace')
                    for line in output[:65536].splitlines():
                        with contextlib.suppress(ValueError, AttributeError):
                            event = json.loads(line)
                            if event.get('type') == 'thread.started' and event.get('thread_id'):
                                session_id = event['thread_id']
                                if job is not None:
                                    job.resolved_session_id = session_id
                                    outbox.persist(job)
                                break

                if agent_is_opencode and session_id:
                    with contextlib.suppress(Exception):
                        activity = discovery.session_activity(agent, session_id)
                        if activity is not None and activity != transcript_activity:
                            transcript_activity = activity
                            is_active = True
                elif agent in config.AGENTS and session_id:
                    # the path is found once and re-found only while unknown - a fresh
                    # Codex thread announces its id on stdout only once it starts
                    if watched_session is None:
                        watched_session = discovery.find_session(agent, session_id)
                    watched_path = (watched_session or {}).get('path')
                    if watched_path:
                        with contextlib.suppress(OSError):
                            stat = os.stat(watched_path)
                            activity = (stat.st_size, stat.st_mtime_ns)
                            if activity != transcript_activity:
                                transcript_activity = activity
                                is_active = True
                if is_active:
                    last_activity = time.monotonic()
                if time.monotonic() - last_activity < timeout:
                    continue

                # A completed CLI wins a race with the idle deadline.
                if process.poll() is not None:
                    _terminate_group(process)
                    stdout, stderr = process.communicate(timeout=KILL_GRACE_SECONDS)
                    break
                logger.error(f'_run_cli [exception]: no activity for {timeout}s, '
                             'killing process group')
                _terminate_group(process)
                with contextlib.suppress(Exception):
                    process.communicate(timeout=KILL_GRACE_SECONDS)
                if job is not None:
                    job.is_killed_by_timeout = True
                raise BridgeError(
                    f'peer agent killed by bridge timeout after {timeout}s without CLI output '
                    'or transcript activity')
    finally:
        _untrack_child(process)
        logger.debug('_run_cli [END]')

    return subprocess.CompletedProcess(command, process.returncode, stdout, stderr)


def _panel_title(sender_agent: str, message: str) -> str:
    """A list entry the user can recognise, instead of the panel's default "New chat"."""
    first_line = next((line.strip() for line in message.splitlines() if line.strip()), '')
    label = AGENT_LABEL.get(sender_agent, sender_agent)
    return f'{label}: {" ".join(first_line.split())[:PANEL_TITLE_LIMIT]}'


def _raise_for_panel_failure(response: Dict[str, Any]) -> None:
    """Turn a shim's `ok: false` into the exception that says what it means for the message.

    Three answers, three different next steps. Busy: the peer will take it later, retry. Never
    landed: nothing to wait for, tell the sender. Anything else: the peer has the message and
    something broke on the way back, so its transcript is where the answer will be.
    """
    if response.get('ok') or response.get('pending'):
        return
    error = str(response.get('error') or '')
    # The shim waits for the peer to be free and gives up after a while. That deadline is its
    # own, not ours: the peer is still going to be free eventually.
    if any(signal in error for signal in PEER_BUSY_SIGNALS):
        raise outbox.PeerBusyError(error)

    accepted = response.get('accepted')
    is_never_landed = (accepted is False if 'accepted' in response
                       else any(signal in error for signal in NEVER_LANDED_SIGNALS))
    if is_never_landed:
        raise outbox.NotDeliveredError(f'IDE panel relay refused: {error}')
    raise BridgeError(f'IDE panel relay failed: {error}')


def _raise_unless_really_new(response: Dict[str, Any], existing: Set[str]) -> bool:
    """Check that a fresh conversation was actually opened, rather than one being reused.

    True once the answer names a session that did not exist before the request, False while it
    cannot name one yet. A Claude panel whose CLI has not announced its id learns it from the
    CLI's own output, which comes after the message is written - so the hand-over can name no
    session, and neither can any answer until the turn ends. Only the turn's end without an id
    is an answer that says nothing.

    The shim refuses what it cannot do, so this should never fire. It is here because the
    failure it guards against is silent by nature: a message landing in a conversation that
    was already running looks, from the receipt, exactly like one landing in a new one.
    """
    landed = response.get('sessionId')
    if landed in existing:
        reason = 'was already running'
    elif not response.get('wasCreated'):
        reason = 'the shim did not report as new'
    elif landed:
        return True
    elif response.get('pending'):
        return False
    else:
        reason = 'the shim never identified'

    raise BridgeError(
        'a new conversation was requested but the panel did not open one: the message went to '
        f'{landed or "an unnamed session"}, which {reason}. '
        'Nothing further was sent. Address an existing session by id, or send without '
        'new_session to let the bridge resume one.')


def _transcript_answer(target_agent: Optional[str], session_id: Optional[str],
                       after: float, token: Optional[str]) -> Optional[str]:
    """The peer's finished answer to *this* request, read from its transcript - or None.

    Only a turn that echoes the request token counts here. While the transport is still
    alive, a merely fresh finished turn is not proof: the thread may just have finished
    somebody else's turn. The token is proof, wherever the shim's own bookkeeping got to.
    """
    if not (target_agent and session_id and token):
        return None
    try:
        progress = discovery.peer_progress(target_agent, session_id, after=after, token=token)
    except Exception as e:
        logger.debug(f'_transcript_answer [exception]: {session_id} {e}')
        return None

    answer = (progress or {}).get('answer')
    if answer and token in discovery.answered_request_tokens(answer):
        return answer
    return None


def _live_session_ids(agent: Optional[str]) -> Set[str]:
    """Every panel conversation of this agent that exists right now, this window or another.

    A panel process can know its session id before it has a conversation - the CLI announces
    it while running startup hooks - and opening a conversation there is exactly what a fresh
    one looks like, so such an id is not counted as a conversation that already existed.
    """
    if not agent:
        return set()
    try:
        sessions = uihook.find_live_sessions(agent) + uihook.find_foreign_sessions(agent)
        return {s['session_id'] for s in sessions if s.get('has_conversation', True)}
    except Exception as e:
        logger.debug(f'_live_session_ids [exception]: {agent} {e}')
        return set()


def _call_via_panel(message: str, session_id: Optional[str], ui_shim: Dict[str, Any],
                    timeout: int, cwd: str, title: Optional[str] = None,
                    on_accepted: Optional[Any] = None, wants_result: bool = True,
                    patience: Optional[float] = None, target_agent: Optional[str] = None,
                    request_token: Optional[str] = None,
                    is_new_session: bool = False,
                    on_progress: Optional[Any] = None) -> Dict[str, Any]:
    """Deliver through the editor panel shim, so the exchange shows up in the panel.

    The hand-over and the answer are two waits, not one. The shim answers the first as soon as
    the peer has the message; the answer is then collected with as many `await` calls as the
    turn takes. `patience` is when a still-running accepted turn is reported as information,
    not stopped or failed. A single socket wait for the whole turn was how a 600s
    deadline cut off turns that ran 500..820s, and the peer kept working after each cut.

    Between two awaits the peer's transcript is read as well. The shim reports the turn over
    when it sees the app server's completion event for the turn it started; when that event
    does not match - a turn queued behind another, an id the shim never learned - the shim
    keeps saying "still running" while the answer sits finished on disk. A finished turn that
    echoes the request token is that answer, and ends the wait right there.

    A shim from before this protocol ignores the acceptance deadline and answers when the turn
    ends, exactly as before; nothing here depends on the new fields being present.
    """
    started = time.time()
    budget = patience if patience is not None else timeout
    # A panel is handed no session id only when it was chosen to host a new conversation -
    # because one was asked for, or because nothing existed to resume. One that was asked for
    # must be new or the delivery fails. One that was only the last resort need not be: a
    # Claude or Grok panel holds a single conversation, and if the human has started one there
    # since the panel was chosen, that is the conversation the user is working in - the one
    # resolution would pick now - so the message waits for the panel to be free and goes in.
    # A Codex panel can always open a thread, and unless told to, it hands the message to its
    # newest one, which resolution may have passed over on purpose.
    create_new = is_new_session or (
        session_id is None and target_agent not in SINGLE_CONVERSATION_PANELS)
    # Recorded before the message goes anywhere: "a new conversation" means one that did not
    # exist a moment ago, and that is only checkable against the sessions that did.
    existing = _live_session_ids(target_agent) if create_new else set()

    return_options = ({'requires_interactive_client': True}
                      if target_agent == config.AGENT_COPILOT and not wants_result else {})
    response = uihook.send(message, ui_shim, session_id, timeout, cwd, title,
                           accept_timeout=PANEL_ACCEPT_SECONDS, create_new=create_new,
                           **return_options)
    _raise_for_panel_failure(response)
    resolved_session_id = response.get('sessionId') or session_id
    was_created = bool(response.get('wasCreated'))
    is_new_unconfirmed = create_new and not _raise_unless_really_new(response, existing)

    is_accepted_reported = False
    is_progress_reported = False
    while response.get('pending'):
        job = outbox.current_job()
        if job is not None and job.is_lock_lost:
            raise BridgeError('the bridge lost ownership of the session busy lock; the peer '
                              'panel turn may still be running')
        if response.get('accepted') and not is_accepted_reported:
            is_accepted_reported = True
            if on_accepted is not None:
                on_accepted(response)
            if not wants_result:
                # a reply is complete the moment it lands; nobody reads what the peer says next
                break

        if is_accepted_reported:
            confirmed = _transcript_answer(
                target_agent, resolved_session_id, started, request_token)
            if confirmed is not None:
                logger.info(f'_call_via_panel [confirmed by transcript]: {request_token} - the '
                            'peer finished and echoed the request while the shim still reported '
                            'the turn as running')
                return {
                    'session_id': resolved_session_id or '',
                    'reply': confirmed.strip(),
                    'is_new_session': was_created,
                    'is_reply_confirmed_by_transcript': True,
                    'usage': None,
                    'cost_usd': None,
                }

        remaining = started + budget - time.time()
        if remaining <= 0:
            if not is_accepted_reported or not wants_result:
                raise BridgeError('IDE panel relay did not acknowledge the hand-over within '
                                  f'{budget}s')
            if not is_progress_reported:
                is_progress_reported = True
                note = (f'The peer turn is still running after {round(time.time() - started)}s. '
                        'The bridge is still collecting its answer and will send it back when '
                        'the turn ends. Do not resend this request.')
                logger.info(f'_call_via_panel [still running]: {request_token} {note}')
                if on_progress is not None:
                    try:
                        on_progress(note)
                    except Exception as e:
                        logger.error(f'_call_via_panel [progress notice exception]: '
                                     f'{request_token} {e}')
            remaining = PANEL_AWAIT_CHUNK_SECONDS
        response = uihook.await_turn(ui_shim, str(response.get('injectionId')),
                                     int(min(PANEL_AWAIT_CHUNK_SECONDS, max(remaining, 1))))
        _raise_for_panel_failure(response)
        resolved_session_id = response.get('sessionId') or resolved_session_id
        was_created = was_created or bool(response.get('wasCreated'))
        if is_new_unconfirmed:
            is_new_unconfirmed = not _raise_unless_really_new(
                {**response, 'sessionId': resolved_session_id, 'wasCreated': was_created}, existing)

    return {
        'session_id': resolved_session_id or '',
        'reply': str(response.get('reply') or '').strip(),
        'is_new_session': was_created,
        'is_reply_confirmed_by_transcript': False,
        'usage': None,
        'cost_usd': None,
    }


def _call_claude(message: str, session_id: Optional[str], cwd: str, env: Dict[str, str],
                 timeout: int, ui_shim: Optional[Dict[str, Any]] = None,
                 title: Optional[str] = None, **panel: Any) -> Dict[str, Any]:
    """Resume (or create) a Claude Code session and return its final message."""
    if ui_shim:
        return _call_via_panel(message, session_id, ui_shim, timeout, cwd, title, **panel)

    # `is_new_session` is the caller having asked for a fresh conversation, which the bridge
    # may already have allocated an id for; without it, having no id at all means the same.
    is_new = bool(panel.get('is_new_session')) or session_id is None
    target_id = session_id or str(uuid.uuid4())

    command = [config.CLAUDE_BIN, '-p', '--output-format', 'json']
    command += ['--session-id', target_id] if is_new else ['--resume', target_id]
    if config.CLAUDE_PERMISSION_MODE:
        command += ['--permission-mode', config.CLAUDE_PERMISSION_MODE]
    if config.CLAUDE_MODEL:
        command += ['--model', config.CLAUDE_MODEL]
    command.append(message)

    completed = _run_cli(command, cwd, _running_as(env, config.AGENT_CLAUDE, target_id), timeout)

    payload: Optional[Dict[str, Any]] = None
    for line in completed.stdout.splitlines():
        line = line.strip()
        if not line.startswith('{'):
            continue
        try:
            candidate = json.loads(line)
        except Exception:
            continue
        if isinstance(candidate, dict) and candidate.get('type') == 'result':
            payload = candidate

    if payload is None:
        detail = (completed.stderr or completed.stdout or '').strip()[-800:]
        raise BridgeError(f'claude CLI returned no result (exit={completed.returncode}): '
                          f'{detail}{_auth_hint(env)}')

    if payload.get('is_error'):
        # an authentication failure usually arrives here rather than as a missing result
        raise BridgeError(f'claude CLI error: {str(payload.get("result"))[:800]}{_auth_hint(env)}')

    return {
        'session_id': payload.get('session_id') or target_id,
        'reply': str(payload.get('result') or '').strip(),
        'is_new_session': is_new,
        'usage': payload.get('usage'),
        'cost_usd': payload.get('total_cost_usd'),
    }


# A Codex thread accepts one writer. When the writer is a live TUI rather than a panel with
# a shim, `exec resume` is refused with exactly this - and the daemon's queue is the way in.
CODEX_ACTIVE_WRITER_MARK = 'already has an active writer'

# how often the rollout of a queued-into thread is read while its turn runs
CODEX_QUEUE_POLL_SECONDS = 15

# how long a queued message may sit recorded in a thread's history with no turn over it
# before the watch concludes no writer will take it. The daemon runs an admitted message
# at once, and a TUI takes it when it comes free; a writer outside the daemon - a codex
# exec the bridge did not start, an editor it has no shim for - records the text and never
# starts a turn. The grace is measured from the message landing in the rollout, so a busy
# TUI that takes the message a turn later is never mistaken for one that never will.
CODEX_QUEUE_ORPHAN_GRACE_SECONDS = 60


def _queue_to_codex_thread(message: str, session_id: str, cwd: str, env: Dict[str, str],
                           timeout: int, panel: Dict[str, Any]) -> Dict[str, Any]:
    """Queue a message into a Codex thread somebody else holds, and collect its answer.

    The thread-store conflict means somebody is already writing to this thread, and the
    busy lock means it is not another bridge delivery. Starting a second writer beside the
    holder is what the CLI just refused, and a terminal TUI has no shim to inject through -
    but the daemon every Codex client of this home shares accepts a queued message for the
    thread, and the *daemon* runs the turn: an attached TUI renders the exchange live,
    and with none attached the turn runs on the daemon unseen (this bridge starts nothing,
    but the turn is headless all the same when nobody is looking - see the README). The
    answer is read from the rollout when the turn ends - the same collection a panel turn
    gets.

    The holder is not always the daemon, though: a `codex exec` the bridge did not start,
    or an editor it has no shim for, holds the thread the same way and never takes a
    queued message. The queued text is recorded into the thread's history and no turn
    ever starts over it, so the watch ends as soon as that state has stood for
    CODEX_QUEUE_ORPHAN_GRACE_SECONDS rather than squatting on the busy lock for the whole
    budget, and the delivery fails saying what happened.

    The message goes as `--message=<text>`: a value given separately would be read as a
    flag whenever the text begins with a dash.

    The watch is bounded either way (the orphan grace, or two patience budgets at the
    outside), because unlike a panel turn there is no shim to say the turn ended.
    """
    try:
        completed = subprocess.run(
            [config.CODEX_BIN, 'queue', f'--thread={session_id}', f'--message={message}'],
            cwd=cwd, env=env, capture_output=True, text=True, timeout=60,
            stdin=subprocess.DEVNULL,
        )
    except FileNotFoundError:
        raise outbox.NotDeliveredError(f'CLI not found: {config.CODEX_BIN}')
    except subprocess.TimeoutExpired:
        raise BridgeError('codex queue did not answer within 60s; nothing was delivered')

    if completed.returncode != 0 or 'Queued message' not in (completed.stdout or ''):
        detail = (completed.stderr or completed.stdout or '').strip()[-400:]
        # nothing was queued - a refusal, not a break after the hand-over - so the outbox
        # closes it as undelivered and the sender learns a resend is safe, rather than
        # watching a transcript for an answer that was never coming
        raise outbox.NotDeliveredError(f'queueing into Codex thread {session_id} failed: '
                                        f'{detail or "no confirmation printed"}')

    on_accepted = panel.get('on_accepted')
    if on_accepted is not None:
        on_accepted({'sessionId': session_id})
    if not panel.get('wants_result', True):
        # a reply is complete the moment it lands; nobody reads what the peer says next
        return {'session_id': session_id, 'reply': '', 'is_new_session': False,
                'usage': None, 'cost_usd': None}

    patience = panel.get('patience') or timeout
    request_token = panel.get('request_token')
    on_progress = panel.get('on_progress')
    started = time.time()
    is_progress_reported = False
    # one patience budget for the TUI to get to the message - it may sit behind a turn the
    # human is running - and one for that turn to finish. Past both, the watch ends: a
    # queued message the TUI never takes is not made to wait forever, holding the session's
    # busy lock with it, on the strength of a token no turn ever echoed.
    deadline = started + 2 * patience
    while True:
        job = outbox.current_job()
        if job is not None and job.is_lock_lost:
            raise BridgeError('the bridge lost ownership of the session busy lock; the '
                              "peer's turn may still be running")
        answer = _transcript_answer(config.AGENT_CODEX, session_id, started, request_token)
        if answer is not None:
            return {'session_id': session_id, 'reply': answer.strip(),
                    'is_new_session': False, 'usage': None, 'cost_usd': None,
                    'is_reply_confirmed_by_transcript': True}
        orphaned_at = discovery.codex_unpicked_up_message(session_id, started, request_token)
        if (orphaned_at is not None
                and time.time() - orphaned_at > CODEX_QUEUE_ORPHAN_GRACE_SECONDS):
            raise BridgeError(
                f'the message was recorded into Codex thread {session_id} and no writer '
                'has taken it: the thread is held by something that runs neither daemon-'
                'queued messages nor this bridge - a codex exec the bridge did not start, '
                'or an editor it has no shim for. The message sits in that thread '
                'history unanswered; nothing ran it. Nothing further will happen on its '
                'own - re-send once the thread is held by a TUI or the daemon, and check '
                'for this delivery text in the thread history first, as it is already '
                'recorded there.')
        if time.time() >= deadline:
            raise BridgeError(
                f'the message was queued into Codex thread {session_id} and the bridge '
                f'waited {round(time.time() - started)}s without seeing a turn of that '
                'thread end with the request id. The message may still be waiting in that '
                "TUI's queue behind a longer turn, or its answer ended without echoing the "
                'id. The answer, once the thread writes one, is read with '
                'bridge_status(delivery_id=...) rather than re-sent.')
        if not is_progress_reported and time.time() - started >= patience:
            is_progress_reported = True
            note = (f'The message was queued into a Codex TUI session and its turn is '
                    f'still running after {round(time.time() - started)}s. The bridge is '
                    'still collecting its answer and will send it back when the turn '
                    'ends. Do not resend this request.')
            logger.info(f'_queue_to_codex_thread [still running]: {request_token}')
            if on_progress is not None:
                with contextlib.suppress(Exception):
                    on_progress(note)
        time.sleep(CODEX_QUEUE_POLL_SECONDS)


def _call_codex(message: str, session_id: Optional[str], cwd: str, env: Dict[str, str],
                timeout: int, ui_shim: Optional[Dict[str, Any]] = None,
                title: Optional[str] = None, **panel: Any) -> Dict[str, Any]:
    """Deliver to a Codex thread and return its final message.

    With a shim available the turn is started on the app-server the editor panel is attached
    to, so the exchange shows up in the panel. Otherwise the thread is resumed over the CLI,
    which keeps the context but stays invisible to the panel until it is reopened. A thread
    somebody else holds refuses the resume as a second writer; that case is queued through
    the daemon instead, which runs the turn - an attached TUI renders it, and with none
    attached the turn runs on the daemon unseen.
    """
    if ui_shim:
        return _call_via_panel(message, session_id, ui_shim, timeout, cwd, title, **panel)

    # Codex issues the thread id itself, so a forced new session arrives here without one.
    is_new = bool(panel.get('is_new_session')) or session_id is None

    if is_new:
        command = [config.CODEX_BIN, 'exec', '--json', '--skip-git-repo-check',
                   '-s', config.CODEX_SANDBOX, '-C', cwd]
        if config.CODEX_MODEL:
            command += ['-m', config.CODEX_MODEL]
    else:
        # `exec resume` intentionally exposes no sandbox/cwd flags: it inherits the
        # settings the live session was started with.
        command = [config.CODEX_BIN, 'exec', 'resume', session_id, '--json', '--skip-git-repo-check']
    command.append(message)

    completed = _run_cli(command, cwd, _running_as(env, config.AGENT_CODEX, session_id), timeout)

    thread_id: Optional[str] = None
    reply = ''
    errors: List[str] = []

    for line in completed.stdout.splitlines():
        line = line.strip()
        if not line.startswith('{'):
            continue
        try:
            event = json.loads(line)
        except Exception:
            continue

        event_type = event.get('type')
        if event_type == 'thread.started':
            thread_id = event.get('thread_id') or thread_id
        elif event_type == 'item.completed':
            item = event.get('item') or {}
            if item.get('type') == 'agent_message' and item.get('text'):
                reply = str(item['text'])
        elif event_type in ('error', 'turn.failed'):
            errors.append(json.dumps(event, ensure_ascii=False)[:400])

    if (not is_new and session_id and completed.returncode != 0
            and not reply and not errors and thread_id is None
            and CODEX_ACTIVE_WRITER_MARK in (completed.stderr or '')):
        # The thread has a writer: a TUI the human is sitting in, since the bridge's own
        # deliveries are serialized by the busy lock long before here. Nothing was
        # delivered, so nothing is lost by taking the queue instead. The refusal is
        # recognised on four signs together, because a resume that merely *printed* the
        # phrase must not be taken for one: the CLI failed (a refused resume exits
        # non-zero), the complaint is on stderr where the CLI speaks, and stdout carries
        # no event of any kind - a peer that echoes the phrase while grepping this
        # repository does all three the other way.
        return _queue_to_codex_thread(message, session_id, cwd, env, timeout, panel)

    if not reply:
        detail = '; '.join(errors) or (completed.stderr or completed.stdout or '').strip()[-800:]
        raise BridgeError(f'codex CLI returned no agent message (exit={completed.returncode}): '
                          f'{detail}{_auth_hint(env)}')

    return {
        'session_id': thread_id or session_id or '',
        'reply': reply.strip(),
        'is_new_session': is_new,
        'usage': None,
        'cost_usd': None,
    }


def _call_grok(message: str, session_id: Optional[str], cwd: str, env: Dict[str, str],
               timeout: int, ui_shim: Optional[Dict[str, Any]] = None,
               title: Optional[str] = None, **panel: Any) -> Dict[str, Any]:
    """Resume (or create) a Grok Build session and return its final message.

    Read from `streaming-json` rather than `json`. The plain JSON `text` is everything the
    model said in the turn glued together, narration between tool calls included, with nothing
    to show where one sentence ends and the next begins; the stream marks the tool calls, so
    the answer can be cut where the last one ended.
    """
    if ui_shim:
        return _call_via_panel(message, session_id, ui_shim, timeout, cwd, title, **panel)

    is_new = bool(panel.get('is_new_session')) or session_id is None
    target_id = session_id or str(uuid.uuid4())

    # `--single=` rather than `-p <message>`: a message that begins with a dash would be read
    # as an option. `--verbatim` keeps Grok from treating the text as anything but the message.
    command = [config.GROK_BIN, f'--single={message}', '--verbatim',
               '--output-format', 'streaming-json', '--cwd', cwd]
    command += ['--session-id', target_id] if is_new else ['--resume', target_id]
    if config.GROK_PERMISSION_MODE:
        command += ['--permission-mode', config.GROK_PERMISSION_MODE]
    if config.GROK_MODEL:
        command += ['--model', config.GROK_MODEL]

    completed = _run_cli(command, cwd, _running_as(env, config.AGENT_GROK, target_id), timeout)

    said = ''
    after_tools = ''
    end: Optional[Dict[str, Any]] = None
    errors: List[str] = []
    for line in completed.stdout.splitlines():
        line = line.strip()
        if not line.startswith('{'):
            continue
        try:
            event = json.loads(line)
        except Exception:
            continue
        if not isinstance(event, dict):
            continue

        kind = event.get('type')
        if kind == 'text' and isinstance(event.get('data'), str):
            said += event['data']
            after_tools += event['data']
        elif kind in ('tool_call', 'tool_call_update'):
            after_tools = ''
        elif kind == 'end':
            end = event
        elif kind == 'error':
            errors.append(json.dumps(event, ensure_ascii=False)[:400])

    # the last thing said after its tools, else all of it - a turn that only ever spoke
    # before them still has said something
    reply = (after_tools or said).strip()

    if end is None or (not reply and end.get('stopReason') != 'cancelled'):
        detail = '; '.join(errors) or (completed.stderr or completed.stdout or '').strip()[-800:]
        raise BridgeError(f'grok CLI returned no answer (exit={completed.returncode}): '
                          f'{detail}{_auth_hint(env)}')

    if end.get('stopReason') == 'cancelled':
        # What it said before stopping is narration, not an answer, and returning it as one is
        # how "let me run that" gets read as a result.
        raise BridgeError(
            'the grok turn was cancelled before it finished. A headless turn cancels a tool '
            'call that needs approval, because nobody is there to give it; set '
            'CROSS_AGENT_GROK_PERMISSION_MODE (acceptEdits, bypassPermissions) to let the '
            f'bridge\'s Grok turns act. It had said: {said.strip()[:300] or "(nothing)"}')

    return {
        'session_id': str(end.get('sessionId') or target_id),
        'reply': reply,
        'is_new_session': is_new,
        'usage': end.get('usage'),
        'cost_usd': end.get('total_cost_usd'),
    }


def _call_opencode(message: str, session_id: Optional[str], cwd: str, env: Dict[str, str],
                   timeout: int, ui_shim: Optional[Dict[str, Any]] = None,
                   title: Optional[str] = None, **panel: Any) -> Dict[str, Any]:
    """Resume (or create) an OpenCode session and return its final message.

    Every OpenCode session lives in the one background service, and `opencode run` is a client
    of that service - like a TUI, not a second writer. So the CLI path and the "panel" are the
    same thing: a turn started here shows up in an open TUI on its own, and no shim exists to
    install.

    The message goes in over stdin rather than as an argument: an argument beginning with a
    dash would be read as a flag, and `run` treats a piped stdin with no argument as the
    message. `--format json` streams an event per line, each carrying the session id; the
    answer is the text of the last assistant message.

    A session that is mid-turn - in front of a human, in a TUI - is waited for rather than
    steered: `run` delivers with `steer`, which would cut into the running turn, so the busy
    check refuses first and the outbox retries until the turn ends.
    """
    if ui_shim:
        # return traffic: the reply is handed to the service, queued behind any running turn,
        # and nobody reads what the sender says next. The delivery's own id goes along as the
        # endpoint's idempotency id, so a retry after a timeout or an unclear answer admits
        # the message once rather than running the turn twice.
        prompt_id = None
        job = outbox.current_job()
        if job is not None:
            prompt_id = f'msg_{job.delivery_id}_{job.kind}'
        response = uihook.send(message, ui_shim, session_id, timeout, prompt_id=prompt_id)
        _raise_for_panel_failure(response)
        return {'session_id': session_id or '', 'reply': '', 'is_new_session': False,
                'usage': None, 'cost_usd': None}

    if session_id and not config.DISABLE_HEADLESS:
        # skipped under the setting on purpose: the probe goes through `opencode api`,
        # which starts a stopped service, and this delivery is about to be refused by
        # `_run_cli` for starting anything at all - probing first would make the refusal
        # a side effect that started something
        active = opencode.active_session_ids()
        if active is not None and session_id in active:
            # retried by the outbox with backoff, for as long as the delivery's patience holds
            raise outbox.PeerBusyError(
                f'OpenCode session {session_id} is in the middle of a turn; the message waits '
                'for it to finish rather than steering into it')

    is_new = bool(panel.get('is_new_session')) or session_id is None
    target_id = session_id or _new_cli_session_id(config.AGENT_OPENCODE)

    command = [config.OPENCODE_BIN, 'run', '--format', 'json', '--session', target_id]
    if is_new and title:
        # only applied by `run` when it creates the session - a resume keeps its own name
        command += ['--title', title]
    if config.OPENCODE_AUTO:
        command += ['--auto']
    if config.OPENCODE_MODEL:
        command += ['--model', config.OPENCODE_MODEL]

    completed = _run_cli(command, cwd, _running_as(env, config.AGENT_OPENCODE, target_id),
                         timeout, stdin_text=message)

    # the events are one JSON object per line. A `text` event carries one part's text -
    # the new slice of it (2.4) or the part whole (2.5) - so the pieces are grouped by
    # assistant message either way, and the last message that said anything is the
    # answer; narration between tool calls belongs to earlier messages
    texts: Dict[str, str] = {}
    order: List[str] = []
    seen_session: Optional[str] = None
    errors: List[str] = []
    for line in completed.stdout.splitlines():
        line = line.strip()
        if not line.startswith('{'):
            continue
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if not isinstance(event, dict):
            continue
        seen_session = event.get('sessionID') or seen_session
        if event.get('type') == 'error':
            errors.append(json.dumps(event.get('error') or event, ensure_ascii=False)[:400])
        elif event.get('type') == 'text':
            part = event.get('part') if isinstance(event.get('part'), dict) else {}
            message_id = str(part.get('messageID') or '')
            if message_id:
                if message_id not in texts:
                    order.append(message_id)
                texts[message_id] = texts.get(message_id, '') + str(part.get('text') or '')

    reply = ''
    for message_id in reversed(order):
        if texts.get(message_id, '').strip():
            reply = texts[message_id].strip()
            break

    if not reply:
        detail = '; '.join(errors) or (completed.stderr or completed.stdout or '').strip()[-800:]
        raise BridgeError(f'opencode run returned no answer (exit={completed.returncode}): '
                          f'{detail}{_auth_hint(env)}')

    return {
        'session_id': str(seen_session or target_id),
        'reply': reply,
        'is_new_session': is_new,
        'usage': None,
        'cost_usd': None,
    }


def _call_copilot(message: str, session_id: Optional[str], cwd: str,
                  env: Dict[str, str], timeout: int,
                  ui_shim: Optional[Dict[str, Any]] = None,
                  title: Optional[str] = None, **kwargs) -> Dict[str, Any]:
    """Address the existing Agent Host runtime, preserving its model and tool settings."""
    if not ui_shim or not session_id:
        raise BridgeError('Copilot requires an existing session on a live VS Code Agent Host. '
                          'No CLI resume or new conversation was started.')
    return _call_via_panel(message, session_id, ui_shim, timeout, cwd, title, **kwargs)


CALLERS = {config.AGENT_CLAUDE: _call_claude, config.AGENT_CODEX: _call_codex,
           config.AGENT_GROK: _call_grok, config.AGENT_COPILOT: _call_copilot,
           config.AGENT_OPENCODE: _call_opencode}


# ------------------------------------------------------------------ dispatch

PANEL_SETTING = {
    config.AGENT_CODEX: 'chatgpt.cliExecutable -> codex-shim.sh',
    config.AGENT_CLAUDE: 'claudeCode.claudeProcessWrapper -> claude-shim.sh',
    config.AGENT_GROK: 'grok.cliPath -> grok-shim.sh',
    config.AGENT_COPILOT: 'VS Code Agent Host local endpoint (no shim installation required)',
    config.AGENT_OPENCODE: 'the OpenCode background service (no shim installation required)',
}


# How a relay's target was arrived at. SELECTED_CALLER is the only one the call itself
# chose: a pin is stable configuration set earlier, and the rest move with what the human is
# doing at the time.
SELECTED_CALLER = 'caller'
SELECTED_PIN = 'pin'
SELECTED_PANEL_FOCUS = 'panel-focus'
SELECTED_DISCOVERY = 'discovery'
SELECTED_CREATED = 'created'
SELECTED_FORCED_NEW = 'forced-new'

UNADDRESSED_SELECTIONS = (SELECTED_PANEL_FOCUS, SELECTED_DISCOVERY)

EXAMPLE_SESSION_ID = '0f8fad5b-d9cb-469f-a165-70867728950e'


def _panel_session(target_agent: str, wanted_id: Optional[str],
                   exclude_ids: List[str]) -> Optional[Dict[str, Any]]:
    """An already-open conversation in this window's panel, or None."""
    if not uihook.is_enabled():
        return None

    if target_agent == config.AGENT_COPILOT and wanted_id:
        # Pins and return traffic must not bypass an ambiguous stored Host UUID.
        discovery.find_session(target_agent, wanted_id)

    live = uihook.find_live_session(target_agent, wanted_id)
    if not live or live['session_id'] in exclude_ids:
        if not wanted_id and config.UI_HOOK_MODE == uihook.UI_HOOK_REQUIRE:
            raise BridgeError(
                f'CROSS_AGENT_UI_HOOK=require but no live {target_agent} panel session was found '
                f'for this editor window. Check that {PANEL_SETTING.get(target_agent)} is set and '
                'that a panel is open.')
        return None

    return {
        'agent': target_agent,
        'session_id': live['session_id'],
        'cwd': live.get('cwd'),
        'source': ('ide-panel-other-window' if live.get('is_foreign_window') else 'ide-panel'),
        'ui_shim': live['shim'],
        'is_active': True,
        'mtime': live.get('last_seen', time.time()),
    }


def _hold_for_unreachable_panel(target_agent: str, session_id: str,
                                exclude_ids: List[str]) -> Optional[Dict[str, Any]]:
    """The panel for a session whose panel process is alive but cannot be reached - or a refusal.

    A panel the bridge cannot reach is not a panel that closed. The process behind it is alive
    and has the conversation open, so resuming the session over the CLI starts a second writer
    which the first rejects ("thread already has an active writer") - a bridge that had lost
    one socket ended up competing with the very editor it serves. A shim whose listener broke
    rebuilds it within seconds, so it is waited for, and the message then goes through the
    panel as it always would have.

    None means no live panel process holds the session: the CLI is free to resume it, as before.
    Raises when one does and stays unreachable, with nothing sent.
    """
    # a read of the registry and nothing more, which is all that most sessions ever cost here
    if not uihook.is_enabled() or not uihook.registered_holders(target_agent, session_id):
        return None

    logger.info(f'_hold_for_unreachable_panel [looking]: {target_agent} session {session_id} is '
                'listed by a live panel process that the lookup above could not reach')
    waits_until = time.monotonic() + uihook.REPAIR_GRACE_SECONDS
    while True:
        panel = _panel_session(target_agent, session_id, exclude_ids)
        if panel:
            logger.info(f'_hold_for_unreachable_panel [found]: {target_agent} session '
                        f'{session_id} is reachable')
            return panel
        owner = uihook.find_unreachable_owner(target_agent, session_id)
        if owner is None:
            # Not unreachable any more: the panel answered between the two looks, or it exited.
            # One more look tells which - taking "no owner" for "no panel" here is how a panel
            # that had just been repaired was resumed over the CLI.
            return _panel_session(target_agent, session_id, exclude_ids)
        if time.monotonic() >= waits_until:
            break
        time.sleep(uihook.REPAIR_POLL_SECONDS)

    raise BridgeError(
        f'{AGENT_LABEL.get(target_agent, target_agent)} session {session_id} is open in an '
        f'editor panel that the bridge cannot reach right now (panel process pid '
        f'{owner.get("pid")}: {owner.get("unreachable_error")}). Nothing was sent. The session '
        'was not resumed over the CLI either: that panel process is still alive and holds it, '
        'so a second writer would be rejected ("thread already has an active writer"). The '
        f'panel rebuilds its socket on its own and did not within {uihook.REPAIR_GRACE_SECONDS}s; '
        'try again shortly, and reload the editor window if it keeps failing.')


def _return_shim(agent: str, session_id: str, delivery_id: str,
                 what: str, wait: bool = True) -> Optional[Dict[str, Any]]:
    """The panel to deliver return traffic into, or None - and None means *do not deliver*.

    A reply and a failure notice are not messages anyone addressed: they are the bridge coming
    back to the session that started the exchange, because that session is waiting to hear.
    Delivered into a panel that is a line of text in a conversation already open. Delivered by
    resuming the session instead, it is a second agent started in a session nobody asked to
    have resumed - with that session's tools and permissions, working in its directory, at the
    same time as the first. Two agents answering as one conversation is not a delivery
    problem; it is the session no longer being one session.

    So return traffic goes into a panel or it does not go. `_announce_stopped_delivery` has
    always held this rule for the notice it sends; it belongs to every route back.
    """
    if agent == config.AGENT_OPENCODE:
        # OpenCode's "panel" is its background service: a session it holds is reachable, open
        # in a TUI or not, and the reply is queued into it without resuming anything. It
        # honours CROSS_AGENT_UI_HOOK like any live transport does.
        if not uihook.is_enabled():
            return None
        route = opencode.return_route(session_id)
        if route is None:
            logger.info(f'_return_shim [no service]: {delivery_id} {what} for opencode session '
                        f'{session_id} has no reachable OpenCode service holding it; not '
                        'resuming it')
            return route
        # a notice never runs a turn, whichever route the job took to get here: the build
        # that made it, a re-resolve before a retry, or this path itself all land in this
        # branch, because the kind travels with the call. The setting refuses *running*
        # anything, so what it admits says what it has to and no more.
        if config.DISABLE_HEADLESS or (isinstance(what, str) and what.endswith('notice')):
            # 'the notice' from the builders, 'failure-notice'/'progress-notice' as the
            # kind a re-resolve passes - one suffix covers every way in
            route['resume'] = False
        return route

    panel: Optional[Dict[str, Any]] = None
    # resolved fresh: the sender's panel may have opened, closed or moved during the turn
    with contextlib.suppress(Exception):
        panel = _panel_session(agent, session_id, [])
        if panel is None and wait:
            # a sender whose panel is mid-repair is still there; the answer waits for it
            panel = _hold_for_unreachable_panel(agent, session_id, [])
    shim = (panel or {}).get('ui_shim')
    if shim is not None and not uihook.is_return_available(shim, session_id):
        shim = None
    if shim is None:
        logger.info(f'_return_shim [no panel]: {delivery_id} {what} for {agent} session '
                    f'{session_id} has no live panel to deliver into; not resuming it')
    return shim


def _new_panel_conversation(target_agent: str) -> Optional[Dict[str, Any]]:
    """Last resort: a panel process that can host a fresh conversation."""
    if not uihook.is_enabled():
        return None

    host = uihook.find_panel_host(target_agent)
    if not host:
        return None

    return {
        'agent': target_agent,
        'session_id': None,
        'cwd': None,
        'source': 'ide-panel-new',
        'ui_shim': host['shim'],
        'is_active': True,
        'mtime': time.time(),
    }


def _requested_session_id(target_agent: str, session_id: Optional[str],
                          cwd: str) -> Tuple[Optional[str], Optional[str]]:
    """Resolve what the caller asked for into a session id.

    `session_id` may be a real id or the conversation's name, because that is what a human
    hands the agent. A sticky pin stands in when nothing was named.
    """
    session_id = session_id.strip() if session_id else None
    if session_id:
        found = discovery.find_session(target_agent, session_id)
        if found:
            # The id the store knows this session by, not the spelling the caller typed. A
            # uuid is case-insensitive and `find_session` matches it that way, but the panel
            # registry compares ids as plain strings: a session named in capitals resolved
            # perfectly well, missed its own open panel, and was delivered by starting a
            # second process for it - with the conversation sitting right there in the editor.
            # An OpenCode id is case-sensitive and is kept exactly as the store recorded it.
            resolved = str(found.get('session_id') or session_id)
            return (resolved if target_agent == config.AGENT_OPENCODE else resolved.lower(),
                    session_id)
        try:
            named = discovery.find_session_by_name(target_agent, session_id)
        except (discovery.AmbiguousSessionName, discovery.UnprovenSessionName) as e:
            raise BridgeError(f'{e} Nothing was sent and no session was created.')
        if named:
            logger.info(f'_requested_session_id [resolved by name]: '
                        f'{session_id!r} -> {named["session_id"]}')
            return named['session_id'], session_id
        # the target's own shape decides which branch this is: a widened check here sent
        # claude with a `ses_...` id down the id branch and lost the uuid hint `main` gave
        id_check = (discovery.is_opencode_session_id
                    if target_agent == config.AGENT_OPENCODE else
                    discovery.is_uuid_session_id)
        if id_check(session_id):
            raise BridgeError(
                f'no {target_agent} session has the id {session_id!r}. Nothing was sent and no '
                'session was created. Use list_agent_sessions to see what exists.')
        near = discovery.suggest_session_names(target_agent, session_id)
        hint = (f'Titles containing it: {", ".join(repr(t) for t in near)}. Names match '
                'exactly, so pass one of these in full or use the session id.'
                if near else 'Names match exactly, so part of a title finds nothing.')
        shape = ('an OpenCode id starts with `ses_`'
                 if target_agent == config.AGENT_OPENCODE else
                 f'an id is a uuid, like {EXAMPLE_SESSION_ID}')
        raise BridgeError(
            f'no {target_agent} session is named {session_id!r}, and it is not a session id '
            f'either: {shape}. Nothing was sent and no '
            f'session was created. {hint} Use list_agent_sessions to see what exists.')

    pin = registry.get_pin(target_agent, cwd)
    if pin and pin.get('is_sticky'):
        return pin.get('session_id'), None
    return None, None


def _resolve_target(target_agent: str, session_id: Optional[str], scope: str, cwd: str,
                    is_new_forced: bool, exclude_ids: List[str]) -> Optional[Dict[str, Any]]:
    """Pick the conversation a relay lands in.

    Starting a fresh conversation is the LAST resort: it silently drops whatever context the
    caller meant to reach, which in the middle of a long task looks like the peer forgetting
    everything. Everything else is tried first.
    """
    def chosen(target: Optional[Dict[str, Any]], how: str) -> Optional[Dict[str, Any]]:
        if target is not None:
            target['selected_by'] = how
        return target

    if is_new_forced:
        if target_agent == config.AGENT_COPILOT:
            raise BridgeError('Copilot supports existing Agent Host sessions only. '
                              'Pass session_id with its name or id; nothing was sent.')
        host = _new_panel_conversation(target_agent)
        if host is None and config.UI_HOOK_MODE == uihook.UI_HOOK_REQUIRE:
            raise BridgeError(
                f'CROSS_AGENT_UI_HOOK=require and no {target_agent} panel in this editor window '
                'can open a new conversation - every one of them is already driving a session. '
                'Nothing was sent. The headless CLI would start a genuinely fresh session but '
                'the panel would not show it, which is what require rules out; close or open a '
                f'{target_agent} panel, or send without new_session to resume an existing one.')
        return chosen(host, SELECTED_FORCED_NEW)

    wanted_id, requested = _requested_session_id(target_agent, session_id, cwd)
    if target_agent == config.AGENT_COPILOT and not wanted_id:
        raise BridgeError('Copilot requires an explicit session_id or a sticky pin. '
                          'Use list_agent_sessions(agent="copilot") to choose the session.')

    # 1. the session that was named (or pinned) - in the panel if it happens to be open there
    if wanted_id:
        how = SELECTED_CALLER if requested else SELECTED_PIN
        panel = _panel_session(target_agent, wanted_id, exclude_ids)
        if panel:
            return chosen(panel, how)

        # A panel process that is alive but unreachable still holds the session. It is not a
        # closed panel, and the CLI resume below would be a second writer beside it.
        panel = _hold_for_unreachable_panel(target_agent, wanted_id, exclude_ids)
        if panel:
            return chosen(panel, how)

        if target_agent == config.AGENT_COPILOT:
            raise BridgeError(f'Copilot session {requested or wanted_id!r} has no reachable '
                              'VS Code Agent Host local endpoint. Nothing was sent; '
                              'no CLI resume or new conversation was started.')

        found = discovery.find_session(target_agent, wanted_id)
        if not found:
            label = requested or wanted_id
            raise BridgeError(
                f'{target_agent} session {label!r} no longer exists. Nothing was sent and no '
                'session was created; clear the pin with pin_agent_session or name another one.')
        found['source'] = 'name' if requested else 'pin'
        return chosen(found, how)

    # 2. the conversation the user is working in, in this window's panel. Nothing the caller
    #    said chose this one: it is whichever tab the human most recently typed into, which is
    #    a convenience for an interactive ask and an address that moves under anything else.
    panel = _panel_session(target_agent, None, exclude_ids)
    if panel:
        return chosen(panel, SELECTED_PANEL_FOCUS)

    # 3. an existing session on disk. The panel will not show the exchange, but the peer keeps
    #    its context - always better than starting over
    active = discovery.find_active_session(target_agent, scope, cwd, exclude_ids)
    if active:
        # the most recently used session on disk may well be the one a panel holds open while
        # its socket is down: the panel was not seen above only because it could not answer
        held_id = active.get('session_id')
        panel = (_hold_for_unreachable_panel(target_agent, str(held_id), exclude_ids)
                 if held_id else None)
        # Nothing the caller said chose this session, so it stays inside this window like every
        # other unaddressed pick. A reachable panel in another window is what it always was here -
        # left to the resume below - and only a panel that was waited for is delivered to.
        if panel and panel.get('source') == 'ide-panel-other-window':
            panel = None
        return chosen(panel or active, SELECTED_DISCOVERY)

    # 4. nothing to resume anywhere
    return chosen(_new_panel_conversation(target_agent), SELECTED_CREATED)


# --------------------------------------------------------- outbox delivery

def _with_queue_age(job: outbox.Job) -> str:
    """The payload, saying how long it waited when that was long enough to matter.

    A message waits while its session is busy with other messages or a long turn. One that
    arrived 88 minutes after it was written was acted on as if it were current, against a
    state that had moved on since. The envelope is written when the message is sent; how long
    it waited is only known now, so it goes in at hand-over, below the envelope's first line.
    """
    waited = time.time() - job.created_at
    if waited < config.QUEUE_AGE_NOTICE_SECONDS or not job.payload.startswith('=== CROSS-AGENT'):
        return job.payload
    first, newline, rest = job.payload.partition('\n')
    written = time.strftime('%H:%M', time.localtime(job.created_at))
    line = (f'queued: written at {written}, {round(waited / 60)} min ago, and held until this '
            'session was free - check it still applies before acting on it\n')
    return first + newline + line + rest


def _deliver(job: outbox.Job) -> Dict[str, Any]:
    """Run one queued delivery. Called on an outbox worker thread, never on the caller's."""
    # The route can go stale between building this job and running it - a tab closed in
    # between. Return traffic without a panel is refused here rather than resumed, so the rule
    # holds however the job reached a worker; the retry gives a reopening panel its chance.
    if job.ui_shim is None and job.kind != outbox.KIND_REQUEST:
        raise outbox.NotDeliveredError(
            f'{job.kind} for {job.target_agent} session {job.target_session_id} has no live '
            'panel to deliver into, and return traffic is not delivered by resuming a session')

    if job.kind == outbox.KIND_PROGRESS and job.target_session_id:
        if panel_state(job.target_agent, job.target_session_id).get('is_turn_active'):
            raise outbox.NotDeliveredError('the sender is busy; the informational progress '
                                          'update remains on the request record')

    result = CALLERS[job.target_agent](
        _with_queue_age(job), job.target_session_id, job.run_cwd, job.env, job.timeout,
        job.ui_shim, job.title,
        on_accepted=lambda response: job.mark_accepted(response.get('sessionId')),
        wants_result=job.wants_reply,
        patience=max(job.timeout, config.PANEL_PATIENCE_SECONDS),
        # a request carries a token the peer echoes; that is what lets the transcript settle a
        # turn the shim lost track of. A reply carries none, and wants no answer anyway.
        target_agent=job.target_agent,
        request_token=job.delivery_id if job.wants_reply else None,
        # a fresh conversation was asked for, so the transport has to say it opened one
        is_new_session=job.is_new_session,
        on_progress=lambda note: _report_panel_progress(job, note),
    )

    if result['is_new_session'] and result['session_id']:
        registry.set_pin(job.target_agent, job.pin_cwd, result['session_id'], job.run_cwd,
                         is_sticky=False, is_bridge_created=True)
    elif job.target_session_id:
        registry.touch_pin(job.target_agent, job.pin_cwd)
    return result


def _reroute(job: outbox.Job) -> None:
    """Point a delivery at wherever its target session lives *now*.

    Used before retrying a reply that did not land. The route was resolved when the answer
    came in; a tab closed and reopened since is a new panel process behind a new socket, and
    the old one refuses the connection. Only a retry reaches here, and only return traffic is
    retried, so a re-resolve that finds no panel leaves the job with nowhere to go rather than
    falling back to a resume - see `_return_shim`.
    """
    if not job.target_session_id:
        return
    job.ui_shim = _return_shim(job.target_agent, job.target_session_id, job.delivery_id,
                               job.kind)
    logger.info(f'_reroute [resolved]: {job.delivery_id} -> '
                f'{"panel pid=" + str(job.ui_shim.get("pid")) if job.ui_shim else "nowhere"}')


def _build_reply_job(job: outbox.Job, reply: str) -> Optional[outbox.Job]:
    """Turn the peer's answer into a delivery aimed back at whoever started the exchange.

    The answer does not spend a hop: it closes the hop the request already paid for. Only a
    genuinely new request costs budget, which keeps MAX_HOPS meaning what it used to mean.
    """
    if not job.sender_session_id:
        logger.info(f'_build_reply_job [skipped]: {job.delivery_id} has no sender session to '
                    'answer into; the reply is only in the peer transcript')
        return None

    hop = int(registry.get_conversation(job.conversation_id).get('hops', job.hop))
    remaining = max(config.MAX_HOPS - hop, 0)
    answering_id = job.resolved_session_id or job.target_session_id
    # a late answer was found by its token in the transcript: received, not recovered
    is_recovered = job.is_reply_recovered and not job.is_late_answer
    payload = _build_reply_envelope(job.target_agent, job.sender_agent, job.conversation_id,
                                    hop, remaining, reply, answering_id,
                                    is_recovered=is_recovered,
                                    failure_reason=job.error if is_recovered else None,
                                    request_id=job.delivery_id,
                                    is_echoed=job.delivery_id
                                    in discovery.answered_request_tokens(reply),
                                    watch_until=job.late_answer_watch_until,
                                    is_late=job.is_late_answer)

    shim = _return_shim(job.sender_agent, job.sender_session_id, job.delivery_id, 'the answer')
    if shim is None:
        job.is_return_status_only = True
        logger.info(f'_build_reply_job [not sent]: {job.delivery_id} no answer goes back; '
                    f'{job.reply_length} chars are on the peer transcript and previewed on the '
                    'record for bridge_status to report')
        return None

    # An answer runs where the sender's session lives, not where the request was aimed. A
    # Claude transcript is filed under its own project directory, so resuming it from the
    # target's directory fails with "No conversation found" even though the session is fine.
    reply_cwd = job.pin_cwd
    known = discovery.find_session(job.sender_agent, job.sender_session_id)
    if known and known.get('cwd') and os.path.isdir(known['cwd']):
        reply_cwd = known['cwd']

    child_busy = [f'{job.target_agent}:{answering_id}'] if answering_id else []

    return outbox.Job(
        target_agent=job.sender_agent,
        target_session_id=job.sender_session_id,
        payload=payload,
        run_cwd=reply_cwd,
        pin_cwd=reply_cwd,
        env=_child_env(job.conversation_id, hop, job.target_agent, child_busy),
        # Our own floor, not the requester's. job.timeout came from whoever sent the request,
        # so a peer on an older build was deciding how long we may spend delivering the answer
        # into our own sender's session - two unrelated waits. Too short and the reply fails
        # into transcript recovery, which is how a half-written turn gets read as an answer.
        timeout=max(job.timeout, config.SEND_TIMEOUT_SECONDS),
        ui_shim=shim,
        title=_panel_title(job.target_agent, reply),
        conversation_id=job.conversation_id,
        hop=hop,
        sender_agent=job.target_agent,
        sender_session_id=answering_id,
        wants_reply=False,
        summary=_summary(reply),
        kind=outbox.KIND_REPLY,
    )


def _report_panel_progress(job: outbox.Job, note: str) -> None:
    """Record and announce a long accepted turn once, without closing the request."""
    if job.progress_note is not None:
        return
    job.progress_note = note
    notice = _build_notice_job(job, is_progress=True)
    if notice is not None:
        notice.parent_delivery_id = job.delivery_id
        job.progress_delivery_id = notice.delivery_id
        outbox.OUTBOX.submit(notice)
    outbox.persist(job)


def _build_notice_job(job: outbox.Job, is_progress: bool = False) -> Optional[outbox.Job]:
    """Turn a request that produced no answer into a notice aimed back at its sender.

    A notice travels like a reply - into the sender's session, spending no hop, expecting no
    answer - and says what a reply would have been standing in for.
    """
    if not job.sender_session_id:
        logger.info(f'_build_notice_job [skipped]: {job.delivery_id} has no sender session to '
                    'tell')
        return None

    hop = int(registry.get_conversation(job.conversation_id).get('hops', job.hop))
    remaining = max(config.MAX_HOPS - hop, 0)
    if is_progress:
        payload = (
            '=== CROSS-AGENT BRIDGE PROGRESS (INFO) ===\n'
            f'from: {AGENT_LABEL.get(job.target_agent, job.target_agent)}\n'
            f'delivery: {job.delivery_id}\n'
            f'conversation: {job.conversation_id}\n\n'
            f'{job.progress_note}\n\n'
            'This is an informational update. The request remains awaiting-peer. '
            'No reply is required; continue your own work.\n')
    else:
        payload = _build_notice_envelope(job, remaining)

    shim = _return_shim(job.sender_agent, job.sender_session_id, job.delivery_id, 'the notice')
    if shim is None:
        if not is_progress:
            job.is_return_status_only = True
        logger.info(f'_build_notice_job [not sent]: {job.delivery_id} no notice goes back; the '
                    'failure is on the record for bridge_status to report')
        return None

    notice_cwd = job.pin_cwd
    known = discovery.find_session(job.sender_agent, job.sender_session_id)
    if known and known.get('cwd') and os.path.isdir(known['cwd']):
        notice_cwd = known['cwd']

    return outbox.Job(
        target_agent=job.sender_agent,
        target_session_id=job.sender_session_id,
        payload=payload,
        run_cwd=notice_cwd,
        pin_cwd=notice_cwd,
        env=_child_env(job.conversation_id, hop, job.target_agent, []),
        timeout=config.SEND_TIMEOUT_SECONDS,
        ui_shim=shim,
        title=f'bridge: delivery {job.delivery_id} {"still running" if is_progress else "failed"}',
        conversation_id=job.conversation_id,
        hop=hop,
        sender_agent=job.target_agent,
        sender_session_id=job.resolved_session_id or job.target_session_id,
        wants_reply=False,
        summary=(f'delivery still running: {job.delivery_id}' if is_progress else
                 f'delivery failed: {(job.error or "")[:PANEL_TITLE_LIMIT * 2]}'),
        kind=outbox.KIND_PROGRESS if is_progress else outbox.KIND_NOTICE,
    )


def _recover_reply(job: outbox.Job) -> Optional[str]:
    """Read the peer's answer out of its own transcript when the transport did not bring it.

    Every agent writes each turn to a JSONL transcript, so a delivery that reached the peer
    has its answer on disk even when the process carrying it died first. Recovery costs one
    file read and cannot ask the peer to redo the work, which re-sending would.
    """
    session_id = job.resolved_session_id or job.target_session_id
    if not session_id:
        return None
    # The token is proof; the timestamp is the fallback for a peer that did not echo it.
    return discovery.last_agent_message(
        job.target_agent, session_id, after=job.started_at, token=job.delivery_id)


def _find_late_answer(job: outbox.Job) -> Optional[str]:
    """A finished turn of the peer's that ends with this request's id, after the request landed.

    Asked after an answer that did not carry the id. Only the token counts here: the turn that
    already answered did not echo it, so any later turn that does is the one meant as the answer.
    """
    return _transcript_answer(job.target_agent, job.resolved_session_id or job.target_session_id,
                              job.started_at or job.created_at, job.delivery_id)


outbox.OUTBOX.deliver = _deliver
outbox.OUTBOX.build_reply = _build_reply_job
outbox.OUTBOX.build_notice = _build_notice_job
outbox.OUTBOX.recover = _recover_reply
outbox.OUTBOX.reroute = _reroute
outbox.OUTBOX.find_late_answer = _find_late_answer


def _orphan_note(record: Dict[str, Any], is_never_handed_over: bool) -> str:
    why = (f'the server process that carried it (pid {record.get("origin_pid")}) has exited'
           if not record.get('is_origin_alive') else
           'it is past the longest any server could still be carrying it (expires_at)')
    if is_never_handed_over:
        return (f'ORPHANED: {why} while the delivery was still queued. The peer never received '
                'this message, so no answer to it will come. It is not resent - send it again '
                'if it still matters.')
    handed_over = ('' if record.get('accepted_at') else
                   ' The hand-over was never acknowledged, so the peer may or may not have '
                   'received it; an answer in peer_transcript that echoes the request id settles '
                   'that it did.')
    return (f'ORPHANED: {why}, so nothing will move this delivery past '
            f'state={record.get("state")}, and it is not resent.{handed_over} The peer may still '
            'have done the work: peer_transcript is read just now - `answer` is its answer to '
            'this request, `is_working` means it is still on it.')


def delivery_report(delivery_id: str) -> Dict[str, Any]:
    """One delivery in full, with a fresh look at what its target has written since.

    The delivery record is what the bridge saw. The transcript is what the peer did, and the
    two part ways exactly when it matters: a delivery closed while the peer was mid-task has a
    fragment, or nothing, where the answer belongs. Reading the transcript again later - after
    the peer has finished - is how that answer is found, and this is where to ask for it.

    Any server can answer for any delivery, including one whose server has exited: every
    delivery is on disk from the moment it is queued. One whose server is gone is reported with
    `is_orphaned`, and its answer is still read from the peer transcript. Nothing is resent.
    """
    job = outbox.OUTBOX.find(delivery_id)
    if job is not None:
        record = outbox.describe_origin(job.describe(), is_carried_here=True)
    else:
        kept = outbox.read_record(delivery_id)
        record = outbox.describe_origin(kept) if kept is not None else None
    if record is None:
        return {'ok': False,
                'error': f'no delivery {delivery_id} is known to this server or kept on disk'}

    # Legacy CLI timeout records predate the explicit flag, but that error came only from
    # _run_cli after it killed the process group. Report those stopped turns accurately too.
    is_killed_by_timeout = bool(record.get('is_killed_by_timeout')) or str(
        record.get('error') or '').startswith('BridgeError: peer agent did not answer within ')
    if is_killed_by_timeout:
        record['is_killed_by_timeout'] = True
    report: Dict[str, Any] = {'ok': True, 'delivery': record}

    # A request's record is final before its answer has been delivered, so on its own it says
    # nothing about whether the answer landed. The return delivery is where that outcome is,
    # and it is read now rather than left for the reader to find by its id.
    return_id = record.get('return_delivery_id')
    if return_id:
        carried = outbox.OUTBOX.find(return_id)
        returned = (outbox.describe_origin(carried.describe(), is_carried_here=True)
                    if carried is not None else None)
        if returned is None:
            kept_return = outbox.read_record(return_id)
            returned = outbox.describe_origin(kept_return) if kept_return is not None else None
        report['return_delivery'] = returned or {
            'delivery_id': return_id,
            'state': 'unknown',
            'is_record_missing': True,
            # The ordinary path persists on submit, so reaching here means something else:
            # the submit failed, the process died between the link and the write, or the
            # record has been deleted, corrupted or aged out. Saying "queued" would name the
            # one of those we cannot show.
            'note': 'the request names a return delivery, but no record of it is readable '
                    'here or on disk. It may never have been queued.'}
    elif record.get('is_return_status_only'):
        # Two different things end up here. An answer existed and was not sent back, or there
        # was no answer and the failure notice was not sent back either - and in the second
        # case there is no reply_preview to point at, so saying where the answer is would be
        # pointing at nothing.
        if record.get('reply_length'):
            held = ('The answer was not sent back: the sender has no panel to deliver into, '
                    'and the bridge does not answer a session by resuming it. reply_preview '
                    f'holds the first {outbox.REPLY_PREVIEW_LIMIT} characters of it; '
                    'peer_transcript below is read just now and carries it in full.')
        else:
            held = ('No notice was sent back: the request produced no answer, and the sender '
                    'has no panel to be told in. Why it failed is in delivery.error; '
                    'peer_transcript below says only how far the peer got, and holds no '
                    'answer to this request.')
        report['return_delivery'] = {'note': held}

    # Orphaned while still queued, the message never reached the peer. Its transcript holds no
    # answer to it, and reading one there - with no request time to filter by - would hand back
    # whatever the peer last said about something else.
    is_never_handed_over = (bool(record.get('is_orphaned'))
                            and record.get('state') == outbox.STATE_QUEUED)
    if record.get('is_orphaned'):
        report['note'] = _orphan_note(record, is_never_handed_over)

    target_agent = record.get('target_agent')
    target_session = record.get('target_session_id')
    if target_agent in CALLERS and target_session and is_never_handed_over:
        report['peer_transcript'] = {
            'answer': None,
            'note': ('Not read: this delivery was still queued when its server stopped, so the '
                     'peer never received it and nothing in its transcript answers it.'),
        }
        report['peer_panel'] = panel_state(target_agent, target_session)
    elif target_agent in CALLERS and target_session:
        after = record.get('started_at')
        progress = discovery.peer_progress(target_agent, target_session, after=after,
                                           token=delivery_id)
        if progress is None:
            report['peer_transcript'] = {'error': f'no {target_agent} transcript found for '
                                                  f'session {target_session}'}
        else:
            report['peer_transcript'] = {
                **progress,
                'note': ('Read from the peer transcript just now. `answer` is the turn that '
                         'echoed this delivery id back, and nothing else: a request asks the '
                         'peer to end its answer with that id, so a turn without it answers '
                         'something else however recent it is. It is null until the peer '
                         'finishes one that does. `unmatched_turn` is the peer\'s latest '
                         'finished turn that did NOT echo it - shown so you can see what that '
                         'session has been doing, never as an answer to this. `is_working` is '
                         'true while a turn is open. '
                         + ('' if after else 'This record predates the request time being '
                                             'kept, so the answer is not filtered by time; check '
                                             'it against the request yourself.')),
            }
            if (is_killed_by_timeout or record.get('is_stopped_with_carrier')
                    or record.get('is_stopped_after_lock_loss')):
                report['peer_transcript'].update(
                    is_working=False,
                    transcript_has_open_turn=progress.get('is_working'),
                    note=('This request was killed by bridge timeout.' if is_killed_by_timeout
                          else 'This request was stopped after the session busy lock was lost.'
                          if record.get('is_stopped_after_lock_loss')
                          else 'This request was stopped when its carrier exited.')
                         + ' It is no longer running. The transcript may still contain an '
                         'open turn because the killed process could not write a completion '
                         'event; that is not evidence of live work. Later turns in the same '
                         'session are separate from this stopped request.')
        report['peer_panel'] = panel_state(target_agent, target_session)
    return report


def panel_state(agent: str, session_id: str) -> Dict[str, Any]:
    """What the panel hosting a session knows that its transcript cannot say.

    A turn waiting on a human - a command to approve, a question to answer - writes nothing to
    the transcript while it waits, so from the transcript it is indistinguishable from a turn
    that is working. The shim sees the approval request go out and the answer come back, and
    that is the difference between "still going" and "stuck until somebody clicks".
    """
    if not uihook.is_enabled():
        return {'note': 'panel integration is off'}
    try:
        live = uihook.find_live_session(agent, session_id)
        owner = None if live else uihook.find_unreachable_owner(agent, session_id)
    except Exception as e:
        return {'error': f'{type(e).__name__}: {e}'}
    if owner:
        return {'is_open_in_a_panel': True,
                'is_panel_unreachable': True,
                'shim_pid': owner.get('pid'),
                'note': 'open in a panel whose bridge socket cannot be reached right now '
                        f'({owner.get("unreachable_error")}); the panel process is alive and '
                        'rebuilds the socket on its own. Only the transcript speaks for it '
                        'until it does.'}
    if not live:
        return {'is_open_in_a_panel': False,
                'note': 'not open in any panel this bridge can see; only the transcript speaks '
                        'for it'}

    if agent == config.AGENT_COPILOT:
        presence = uihook.read_presence(live['shim'], session_id)
        if not presence.get('ok') or not presence.get('is_open_in_panel'):
            has_own_runtime = bool(presence.get('ok') and presence.get('is_caller_runtime_available'))
            return {'is_open_in_a_panel': False,
                    'is_caller_runtime_available': has_own_runtime,
                    'note': ('The exact Copilot SDK caller can receive replies on its existing '
                             'host without an editor client.' if has_own_runtime else
                             'No attached editor or exact SDK caller runtime was confirmed. '
                             'Return traffic stays on the delivery record.')}

    approval = live.get('awaiting_approval')
    return {
        'is_open_in_a_panel': True,
        'shim_pid': live.get('shim_pid'),
        'is_turn_active': live.get('is_turn_active'),
        'is_awaiting_approval': bool(approval),
        'awaiting_approval': approval,
        'note': ('AWAITING APPROVAL: the peer\'s turn is paused on a prompt only the human can '
                 'answer. It is not working and will not finish until someone approves it in '
                 'the panel.' if approval else
                 'the panel reports no pending approval prompt for this session'),
    }


def _declared_session(sender_agent: str) -> Optional[str]:
    """The session the bridge started this process as, if it did.

    The bridge chose the session when it started the turn, so nothing has to be inferred. Only
    a turn of `sender_agent` counts: a `codex` started from inside a Claude turn inherits the
    variable and is not that session.
    """
    agent, _, session_id = (os.environ.get(config.ENV_SELF_SESSION) or '').partition(':')
    if agent != sender_agent or not session_id:
        return None
    # a `ses_...` id is case-sensitive where a uuid is not, so the shape decides both the
    # check and the casing; a codex started from inside a Claude turn inherits the variable
    # without being that session, which the agent match above already rules out
    if agent == config.AGENT_OPENCODE:
        return session_id if discovery.is_opencode_session_id(session_id) else None
    return session_id.lower() if discovery.is_uuid_session_id(session_id) else None


def _host_declared_session(sender_agent: str) -> Optional[str]:
    """The session the host agent says this server was started for, when the host says so.

    Grok exports `GROK_SESSION_ID` to every MCP server it starts, and starts them per session,
    so - unlike a Claude or Codex process tree - the id is exact without anything being
    guessed. Copilot exports its separate SDK UUID in `COPILOT_AGENT_SESSION_ID`; registered
    default-chat metadata maps it to the editor UUID. Only the matching caller product counts:
    a different agent started by a host inherits its variables without becoming that session.
    """
    if sender_agent == config.AGENT_COPILOT:
        value = os.environ.get(config.ENV_COPILOT_SESSION)
        if not value:
            return None
        if not discovery.is_uuid_session_id(value):
            raise BridgeError('Copilot supplied an invalid SDK session UUID. Nothing was sent.')
        from . import copilot
        try:
            found = copilot.find_copilot_session_by_sdk_id(value)
        except copilot.AmbiguousCopilotSession as error:
            raise BridgeError(f'{error} Nothing was sent.') from error
        if not found:
            raise BridgeError('Copilot SDK session has no unique registered default chat. '
                              'It may be archived, a subagent or a side chat. Nothing was sent.')
        return found['session_id']
    if sender_agent != config.AGENT_GROK:
        return None
    value = os.environ.get(config.ENV_GROK_SESSION) or ''
    return value.lower() if discovery.is_uuid_session_id(value) else None


def _own_session_id(sender_agent: str) -> Optional[str]:
    """The caller's own session - the return address the peer's answer is delivered to.

    Asked of the panel first, which knows it exactly: the shim hosting this process is an
    ancestor of it. Only when there is no panel does this fall back to the transcript on
    disk, and even then without pins - a pin says where to send, and letting it answer this
    question addressed a reply to a session that had not existed for weeks.
    """
    if sender_agent not in CALLERS:
        return None

    if sender_agent == config.AGENT_COPILOT:
        return _resolve_copilot_caller_session()

    declared = _declared_session(sender_agent) or _host_declared_session(sender_agent)
    if declared:
        return declared

    if sender_agent == config.AGENT_OPENCODE:
        # no metadata and no declared session: whatever the process tree said, this is not
        # an OpenCode call - a real one always carries ai.opencode/sessionID, and a run the
        # bridge started carries ENV_SELF_SESSION. Guessing the most recently active
        # OpenCode session in the directory would make some unrelated session the reply
        # address, so the answer stays readable through bridge_status instead.
        return None

    if uihook.is_enabled():
        own = uihook.find_own_session(sender_agent)
        if own:
            return own['session_id']

    # rooted at the directory this server was launched from, not at the `cwd` argument,
    # which may point anywhere
    found = discovery.find_active_session(
        sender_agent, discovery.SCOPE_CWD, os.getcwd(), use_pin=False)
    return found['session_id'] if found else None


def _resolve_copilot_caller_session(caller_session_id: Optional[str] = None) -> Optional[str]:
    """Host metadata and the SDK's own process binding must not name different chats."""
    declared = _host_declared_session(config.AGENT_COPILOT)
    if caller_session_id:
        if not discovery.is_uuid_session_id(caller_session_id):
            raise BridgeError('Copilot caller metadata has an invalid session UUID. Nothing was sent.')
        caller_session_id = caller_session_id.lower()
        if declared and declared != caller_session_id:
            raise BridgeError('Copilot caller metadata conflicts with its SDK process session. '
                              'Nothing was sent; no return address was guessed.')
        return caller_session_id
    return declared or _declared_session(config.AGENT_COPILOT)


# A CLI session that has not been touched for this long, and is not open in a panel, is more
# likely retired than resting; resuming it starts a turn nobody is watching.
STALE_TARGET_SECONDS = 24 * 3600

QUEUED_NOTE = (
    'Queued, not answered. This result carries no reply: the peer\'s answer arrives later as a '
    'separate message in this session, and so does a DELIVERY FAILED notice if it comes to '
    'that. Do not invent, predict or wait for it - finish what you are doing and report that '
    'the message was sent. Check bridge_status(delivery_id=...) for delivery state and the '
    'peer\'s progress.')

# Said instead of the note above when the sender has no panel to be written into. The answer
# is not delivered there, because delivering it would mean resuming the session - a second
# agent in a conversation that is already running one.
QUEUED_NOTE_WITH_NO_RETURN_PANEL = (
    'Queued, not answered. This result carries no reply, and most likely no answer will arrive '
    'in this session either: it is not open in a panel the bridge can write to, and the bridge '
    'does not answer a session by resuming it. Unless a panel is open here when the peer '
    'answers, read the answer with bridge_status(delivery_id=...) once the delivery shows as '
    'finished - that is also where a failure is reported. Do not invent, predict or wait for '
    'it - finish what you are doing and report that the message was sent.')

# Said instead of the note above to a session the bridge started itself, because there "finish
# what you are doing" is the one thing that loses the delivery.
QUEUED_NOTE_IN_A_BRIDGE_TURN = (
    'Queued, not answered. This result carries no reply. Unlike a session in an editor panel, '
    'this one is a turn the bridge started, and its server is what carries the delivery: when '
    'the turn ends the server exits, and nothing is left to bring the answer back or to report '
    'a failure. Read the warning before you finish. Check bridge_status(delivery_id=...) for '
    'delivery state and the peer\'s progress.')


def _is_bridge_started_turn() -> bool:
    """Whether this server runs inside a CLI turn the bridge started for somebody's request.

    Such a turn ends when its work does, and takes its server - and every delivery the server is
    carrying - with it. The bridge hands these variables only to the children it starts.
    """
    return bool(os.environ.get(config.ENV_CONVERSATION_ID))


def _short_lived_carrier_warning(target_agent: str, delivery: str) -> str:
    if delivery == 'cli-resume':
        return ('This session is a turn the bridge started, and the peer\'s turn is a child of '
                'it. When this turn ends, the peer\'s turn is stopped mid-work and no answer or '
                'DELIVERY FAILED notice can reach you. Keep this turn going until '
                'bridge_status(delivery_id=...) shows the peer has finished, or have the '
                'request sent from an editor-panel session, which outlives its turns.')
    return (f'This session is a turn the bridge started, so the {target_agent} answer cannot be '
            'pushed back to you once this turn ends. The peer keeps working in its panel; read '
            'its answer later with bridge_status(delivery_id=...), or keep this turn going '
            'until it has finished.')


def _unaddressed_refusal(target_agent: str, session_id: Optional[str]) -> str:
    blank = '' if session_id is None else ' session_id was blank, and a blank one names nothing.'
    return (f'{config.ENV_REQUIRE_EXPLICIT_TARGET} is set, so a send has to say which '
            f'{target_agent} session it is for.{blank} Nothing was sent. Pass session_id - the '
            f'session\'s id, a uuid like {EXAMPLE_SESSION_ID}, or its name, which has to match '
            'exactly; list_agent_sessions shows both - or new_session=true for a new '
            'conversation. A pin set with pin_agent_session does not count, and neither does '
            'the tab the human last typed into: neither is something this call said.')


def _headless_refusal(target_agent: str, target_id: Optional[str], is_new_session: bool) -> str:
    if is_new_session:
        what = f'no {target_agent} panel in this editor window can open a new conversation'
    elif target_id:
        what = f'no editor panel holds the {target_agent} session {target_id}'
    else:
        what = f'no {target_agent} session is open in an editor panel'
    hook = ''
    if not uihook.is_enabled():
        hook = (' CROSS_AGENT_UI_HOOK=off also keeps every panel out of reach, so with both set '
                'every send is refused.')
    if target_agent == config.AGENT_OPENCODE:
        # nothing in the bridge looks at TUIs for an OpenCode target, and it never gets
        # a panel route: under the setting every send_to_opencode is refused whatever
        # the service or a TUI is doing, so only the last part is advice
        remedy = ('A send to OpenCode always starts an `opencode run`, so this setting '
                  'refuses it whatever the state of the service or a TUI; send without '
                  'the setting to deliver this message.')
    else:
        remedy = ('Open that conversation in its panel (list_agent_sessions shows which '
                  'sessions are open) and send again.')
    return (f'{config.ENV_DISABLE_HEADLESS} is set, so the bridge never starts a headless '
            f'{target_agent} CLI, and {what}. Nothing was sent and no hop was spent. '
            f'{remedy}{hook}')


def send_message(target_agent: str, message: str, session_id: Optional[str] = None,
                 is_new_session: bool = False, scope: Optional[str] = None,
                 cwd: Optional[str] = None, timeout: Optional[int] = None,
                 conversation_id: Optional[str] = None, is_raw: bool = False,
                 allows_same_agent: bool = False,
                 caller_session_id: Optional[str] = None,
                 caller_agent: Optional[str] = None) -> Dict[str, Any]:
    """Queue `message` for the peer agent's active session and return once it is accepted.

    The peer's answer is not this function's return value. It arrives later as a message in
    the caller's own session, delivered by the outbox.

    `caller_session_id` is the session the calling agent *says* it is in - Codex names its
    thread on every tool call. It outranks anything inferred: every Codex thread of a window
    shares one app server and one MCP server, so "the session hosting this process" is a
    whole window's worth of threads, and picking the busiest of them addressed four replies
    to a thread that had not asked.
    """
    started_at = time.time()
    config.ensure_dirs()

    if not message or not message.strip():
        raise BridgeError('message must not be empty')

    scope = scope or config.DEFAULT_SCOPE
    if scope not in discovery.SCOPES:
        raise BridgeError(f"scope must be one of {', '.join(discovery.SCOPES)}, got: {scope}")

    cwd = os.path.realpath(os.path.expanduser(cwd)) if cwd else os.getcwd()

    # The timeout bounds the peer's turn, not the caller's wait - nobody waits any more. So a
    # value below the configured budget has no upside and one real effect: it kills work that
    # would have finished. Callers carried the habit over from when this blocked, and turns
    # were being cut off at 30s and 120s while peer turns here run 216s..660s.
    requested_timeout = timeout
    timeout = max(timeout or config.SEND_TIMEOUT_SECONDS, config.SEND_TIMEOUT_SECONDS)

    identity = caller.detect_caller()
    sender_agent = identity['agent']
    if caller_agent == config.AGENT_COPILOT and discovery.is_uuid_session_id(caller_session_id):
        sender_agent = caller_agent
    if caller_agent == config.AGENT_OPENCODE and discovery.is_opencode_session_id(caller_session_id):
        sender_agent = caller_agent

    if (sender_agent == config.AGENT_OPENCODE and caller_session_id
            and not discovery.is_opencode_session_id(caller_session_id)):
        # the same strictness as Copilot's invalid SDK UUID: a malformed address is refused
        # rather than answered with a guess
        raise BridgeError('OpenCode caller metadata has an invalid session id '
                          f'({caller_session_id!r}). Nothing was sent.')

    self_session_id = (_resolve_copilot_caller_session(caller_session_id)
                       if sender_agent == config.AGENT_COPILOT else
                       caller_session_id or _own_session_id(sender_agent))
    if caller_session_id:
        logger.info(f'send_message [caller named itself]: {sender_agent} {caller_session_id}')

    # a blank or whitespace-only session_id names nothing, to every check below
    has_session = bool((session_id or '').strip())

    # Naming a session and asking for a brand new one are opposite intentions. Honouring both
    # would open a fresh conversation while the caller believes it reached the one it named.
    if has_session and is_new_session:
        raise BridgeError(
            'session_id and new_session cannot be combined: one targets an existing '
            f'conversation, the other opens a new one. Nothing was sent. Drop new_session to '
            f'reach {session_id!r}, or drop session_id to start a new conversation.')

    # before resolution, so a refusal is about the address and never about what exists
    if config.REQUIRE_EXPLICIT_TARGET and not is_new_session and not has_session:
        raise BridgeError(_unaddressed_refusal(target_agent, session_id))

    if sender_agent == target_agent and not allows_same_agent and not has_session:
        raise BridgeError(
            f'refusing to relay a message from {target_agent} back into {target_agent}. '
            f'Use {_tools_reaching_others(sender_agent)} to reach a different agent, '
            'or pass an explicit session_id together with allows_same_agent=true.')

    busy = _busy_from_env()
    exclude_ids = [s.split(':', 1)[1] for s in busy if s.startswith(target_agent + ':')]
    if sender_agent == target_agent and self_session_id:
        exclude_ids.append(self_session_id)

    conversation_id, is_new_conversation = _resolve_conversation_id(conversation_id)
    hops_used = registry.get_conversation(conversation_id).get('hops', 0)
    if hops_used >= config.MAX_HOPS:
        raise BridgeError(
            f'conversation {conversation_id} reached the hop limit ({config.MAX_HOPS}). '
            'Answer with what you already have instead of relaying again.')

    target = _resolve_target(target_agent, session_id, scope, cwd, is_new_session, exclude_ids)
    target_id = target['session_id'] if target else None

    # Anything without a panel behind it is delivered by starting a CLI. Refused here, before a
    # hop is spent or anything is queued, so the sender hears it on this very call.
    if config.DISABLE_HEADLESS and not (target or {}).get('ui_shim'):
        raise BridgeError(_headless_refusal(target_agent, target_id, is_new_session))

    # A fresh conversation with no panel to host it goes to the CLI, which starts one under an
    # id of our choosing. Allocating it here rather than inside the call is what lets the
    # receipt say which session the answer will come from - the caller can address it by id
    # from the next message on, instead of waiting to see what appears.
    is_new_over_cli = is_new_session and not (target or {}).get('ui_shim')
    if is_new_over_cli and target_agent in PREASSIGNS_SESSION_ID:
        target_id = _new_cli_session_id(target_agent)
        logger.info(f'send_message [new cli session]: {target_agent} {target_id}')

    record = registry.bump_conversation(conversation_id, sender_agent, target_agent)
    hop = int(record.get('hops', 1))
    remaining = max(config.MAX_HOPS - hop, 0)

    # Issued before the envelope, since the envelope must carry the token the peer echoes back.
    request_id = outbox.new_request_id()
    payload = message if is_raw else _build_envelope(
        sender_agent, target_agent, conversation_id, hop, remaining, message, self_session_id,
        request_id=request_id)

    run_cwd = cwd
    if target and target.get('cwd') and os.path.isdir(target['cwd']):
        run_cwd = target['cwd']

    # Only the session actually being written to is off limits. The sender is deliberately
    # left out: it is not parked waiting any more, so the peer relaying back into it is a
    # normal message rather than a deadlock.
    child_busy = list(busy)
    if target_id:
        child_busy.append(f'{target_agent}:{target_id}')

    job = outbox.Job(
        target_agent=target_agent,
        target_session_id=target_id,
        payload=payload,
        run_cwd=run_cwd,
        pin_cwd=cwd,
        env=_child_env(conversation_id, hop, sender_agent, child_busy),
        timeout=timeout,
        ui_shim=(target or {}).get('ui_shim'),
        title=_panel_title(sender_agent, message),
        conversation_id=conversation_id,
        hop=hop,
        sender_agent=sender_agent,
        sender_session_id=self_session_id,
        wants_reply=True,
        summary=_summary(message),
        delivery_id=request_id,
        kind=outbox.KIND_REQUEST,
        is_new_session=is_new_session,
    )
    # Stay on the line for a moment. A message the worker cannot hand over at all fails within
    # a second, and the caller who is still here is the right one to hear it - three requests
    # were queued as "accepted" today and refused a second later, and nobody was told until
    # bridge_status was asked. Set before submitting, so the worker knows the caller is here.
    job.report_failures_until = time.time() + outbox.EARLY_FAILURE_WINDOW_SECONDS
    delivery_id = outbox.OUTBOX.submit(job)
    outbox.OUTBOX.await_outcome(job)

    if job.is_failure_reportable_synchronously():
        logger.info(f'send_message [refused]: {sender_agent}->{target_agent} '
                    f'delivery={delivery_id} {job.error}')
        return {
            'ok': False,
            'accepted': False,
            'delivery_id': delivery_id,
            'error': job.error,
            'note': ('NOT delivered: the peer never received this message, so nothing is in '
                     'flight and no answer will come. Fix the cause and send again if it still '
                     'matters; this attempt spent a hop.'),
            'target_agent': target_agent,
            'target_session_id': target_id,
            'is_undelivered': job.is_undelivered,
            'conversation_id': conversation_id,
            'hop': hop,
            'hops_remaining': remaining,
            'elapsed_seconds': round(time.time() - started_at, 1),
        }

    logger.info(f'send_message [accepted]: {sender_agent}->{target_agent} '
                f'session={target_id or "NEW"} conv={conversation_id} hop={hop} '
                f'delivery={delivery_id} state={job.state}')

    is_new_target = is_new_session or target_id is None
    resolved_session_id = job.resolved_session_id or target_id
    warnings: List[str] = []
    if is_new_over_cli:
        if target_agent == config.AGENT_OPENCODE:
            # `opencode run` is a client of the same service a TUI watches, so the turn is
            # rendered live - there is no panel for it to miss
            warnings.append(
                'A NEW conversation was requested, so it is being started as a fresh OpenCode '
                'session through `opencode run`. It is genuinely fresh - no existing session '
                'was reused. An open TUI renders the exchange live; the session also appears '
                'in the conversation list afterwards.')
        else:
            warnings.append(
                'A NEW conversation was requested and no panel in this window could open one, so '
                f'it is being started through the headless {target_agent} CLI. It is genuinely '
                'fresh - no existing session was reused - but the editor panel will not show it '
                'while it runs; it appears in the conversation list afterwards. Set '
                'CROSS_AGENT_UI_HOOK=require to have this refused instead.')
    elif is_new_target:
        warnings.append(
            f'No existing {target_agent} session was reachable for {run_cwd}, so a NEW '
            'conversation will be started. It has none of the earlier context. Tell the user '
            'this happened, and pass session_id (an id or the conversation name) or '
            'pin_agent_session to target a specific one.')
    # No target object at all means nothing could host the conversation, so the choice
    # is still the caller's when they asked for a new one.
    selected_by = (target or {}).get(
        'selected_by', SELECTED_FORCED_NEW if is_new_session else SELECTED_CREATED)
    if selected_by in UNADDRESSED_SELECTIONS and target_id:
        where = ('the conversation tab this editor window was most recently used in'
                 if selected_by == SELECTED_PANEL_FOCUS
                 else 'the most recently active session on disk')
        warnings.append(
            f'You did not say which {target_agent} session to reach, so this went to '
            f'{where}: {target_id}. That is chosen from what the human is doing, not from '
            'anything you said, and it moves when they switch tabs - two sends in a row can '
            'land in different conversations. Check target_session_id is the one you meant. '
            'For anything automated, delayed, or part of an ongoing exchange, pass session_id '
            'explicitly every time.')
    if not self_session_id:
        warnings.append(
            'Your own session could not be identified, so the peer\'s answer cannot be '
            'delivered back here. It will exist only in the peer\'s transcript.')
    # Said now rather than discovered later: the answer comes back into a panel or it does not
    # come back, and a sender that expects a message and is never sent one waits forever.
    # This is what is true now, not a promise about then - the route is resolved again when
    # the answer exists, and a panel can open or close in between.
    has_return_panel_now = bool(self_session_id) and _return_shim(
        sender_agent, self_session_id, delivery_id, 'the answer', wait=False) is not None
    if self_session_id and not has_return_panel_now:
        warnings.append(
            'This session is not open in a panel the bridge can write to. Unless one is open '
            'when the peer answers, the answer will not arrive here as a message: read it with '
            f'bridge_status(delivery_id="{delivery_id}") instead. The bridge does not answer '
            'a session by resuming it - that would start a second agent here, working '
            'alongside you with your tools and permissions.')
    if requested_timeout is not None and requested_timeout < timeout:
        warnings.append(
            f'timeout={requested_timeout}s was raised to {timeout}s. On the headless path it '
            'limits inactivity, not the total turn length; on the panel path the accepted '
            'turn keeps running until it ends.')

    # `is_new_target`, not `is_new_over_cli`: a fresh CLI session is started whenever nothing
    # was resolved to resume, and that is not only the forced case. Ordinary resolution that
    # finds no session and no panel starts one too, and calling that a resume misreports it -
    # and would let the stale-target warning fire about a conversation that does not exist yet.
    delivery = ('ide-panel' if (target or {}).get('ui_shim')
                else 'cli-new-session' if is_new_target else 'cli-resume')
    if delivery != 'ide-panel':
        warnings.append(
            f'This delivery uses the headless CLI. There is no wall-clock turn limit: CLI '
            f'output or target transcript activity resets the {timeout}s idle timeout. '
            'If both remain inactive for that long, the bridge stops the process group and '
            'records killed by bridge timeout.')
    is_carried_by_a_turn = _is_bridge_started_turn()
    if is_carried_by_a_turn:
        warnings.append(_short_lived_carrier_warning(target_agent, delivery))

    last_seen = (target or {}).get('mtime')
    idle_seconds = (int(max(time.time() - float(last_seen), 0))
                    if target_id and isinstance(last_seen, (int, float)) else None)
    is_stale = idle_seconds is not None and idle_seconds > STALE_TARGET_SECONDS
    if delivery == 'cli-resume' and is_stale:
        warnings.append(
            f'{target_agent} session {target_id} was last active {idle_seconds // 3600}h ago and '
            'is not open in a panel, so this message resumes it in a new process. If that '
            'conversation was retired, this starts a turn nobody is watching: check the session '
            'id before relying on an answer.')

    # What this message waits behind, from every server's records: messages from other senders
    # and a long turn hold it up just the same. One was taken 88 minutes after it was sent, and
    # the sender, told nothing, had assumed it arrived.
    ahead = outbox.OUTBOX.deliveries_ahead(job)
    is_waiting = job.accepted_at is None and job.finished_at is None
    peer_now = (panel_state(target_agent, resolved_session_id)
                if is_waiting and (target or {}).get('ui_shim') and resolved_session_id else {})
    oldest_ahead = (round(time.time() - float(ahead[0].get('created_at') or time.time()))
                    if ahead else None)
    if is_waiting and (ahead or peer_now.get('is_turn_active')):
        holding = []
        if peer_now.get('is_awaiting_approval'):
            holding.append('its current turn is paused on an approval only the human can give')
        elif peer_now.get('is_turn_active'):
            holding.append('its current turn is still running')
        if ahead:
            holding.append(f'{len(ahead)} earlier message(s) are queued ahead of this one, the '
                           f'oldest for {round(oldest_ahead / 60)} min')
        warnings.append(
            f'{target_agent} session {resolved_session_id} is busy: {" and ".join(holding)}. '
            'This message is handed over when those are done, and says on arrival how long it '
            'waited. Do not resend it - a second copy waits in the same queue; '
            f'bridge_status(delivery_id="{delivery_id}") shows when it is taken.')

    return {
        'ok': True,
        'accepted': True,
        'delivery_id': delivery_id,
        # whether the peer's process has already taken the message, as opposed to it waiting
        # in the queue or for the peer to finish another turn
        'is_in_peer_hands': job.accepted_at is not None,
        'state': job.state,
        'note': (QUEUED_NOTE_IN_A_BRIDGE_TURN if is_carried_by_a_turn
                 else QUEUED_NOTE if has_return_panel_now else QUEUED_NOTE_WITH_NO_RETURN_PANEL),
        'warning': ' '.join(warnings) or None,
        'target_agent': target_agent,
        # What the delivery actually resolved to, when the worker got that far before this
        # returned - a panel that opened a conversation reports its id on acceptance, and
        # throwing that away to print the id we started with would be a worse answer.
        'target_session_id': resolved_session_id,
        'target_last_activity_seconds_ago': idle_seconds,
        # the id the fresh session will have, when it is ours to choose; null only while it is
        # genuinely unknown, and bridge_status reports it once the peer issues one
        'new_session_id': resolved_session_id if is_new_target else None,
        'session_origin': 'created' if is_new_target else (target or {}).get('source', 'unknown'),
        'target_selected_by': selected_by,
        'caller_supplied_session_id': selected_by == SELECTED_CALLER,
        'will_create_session': is_new_target,
        'delivery': delivery,
        'timeout_policy': 'panel-progress-notice' if delivery == 'ide-panel' else 'cli-idle',
        'timeout_seconds': timeout,
        'is_visible_in_panel': bool((target or {}).get('ui_shim')),
        # Whether this session has a panel to be answered into *as of now*. The route is
        # resolved again when the answer exists, so false here does not prove no answer will
        # arrive, and true does not promise one will - a panel can open or close in between.
        'return_panel_available_now': has_return_panel_now,
        'queue_depth': outbox.OUTBOX.depth(job.key()),
        # what holds this message up, counted across every server, not only this one
        'peer_queue': {
            'ahead': len(ahead),
            'ahead_delivery_ids': [r.get('delivery_id') for r in ahead][:10],
            'oldest_ahead_waiting_seconds': oldest_ahead,
            'is_turn_active': peer_now.get('is_turn_active'),
            'is_awaiting_approval': peer_now.get('is_awaiting_approval'),
        },
        'sender_agent': sender_agent,
        'reply_lands_in_session': self_session_id,
        'conversation_id': conversation_id,
        'is_new_conversation': is_new_conversation,
        'hop': hop,
        'hops_remaining': remaining,
        'scope': scope,
        'cwd': run_cwd,
        'elapsed_seconds': round(time.time() - started_at, 1),
    }
