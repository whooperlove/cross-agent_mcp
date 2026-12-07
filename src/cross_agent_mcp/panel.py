"""Shared plumbing for the editor-panel shims.

Both agents run their live session inside a process the VS Code extension spawns and talks to
over stdio. A shim sits in that pipe, forwards every byte, and opens a side socket so the
bridge can hand a message to the session the user is actually looking at.

This module holds the parts that do not depend on which agent is being wrapped: the registry
that lets the bridge find the shim belonging to its own editor window, and the socket server.
"""

import contextlib
import fcntl
import functools
import hashlib
import json
import logging
import logging.handlers
import os
import re
import select
import socket
import stat
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from typing import Any, Dict, List, Optional

from . import config


logger = logging.getLogger('cross_agent_mcp.panel')

# Discovery metadata: which shims exist, where their socket is, which sessions they host. It
# lives in the state tree, which an installation may share between nodes.
REGISTRY_DIR: str = config.HOME_DIR + 'panels/'

# The sockets themselves live on storage local to the node - see config._default_runtime_dir.
SOCKET_DIR: str = config.RUNTIME_DIR

# Room for every bridge that connects at once. On macOS a full backlog refuses the next connect with
# ECONNREFUSED - the very symptom of a dead listener - so a shim that is merely busy looked broken.
SOCKET_BACKLOG = 64
MAX_REQUEST_BYTES = 4_000_000
DEFAULT_INJECT_TIMEOUT = 600

# A shim confirms every few seconds that a connect to its own pathname is answered by itself,
# and rebuilds the listener - only the listener - when it is not. The accept loop wakes this
# often, which is how it notices a listener the watchdog has replaced: closing a socket that
# another thread is blocked in accept() on does not wake that thread on every platform.
LISTENER_CHECK_SECONDS = 3.0
LISTENER_PROBE_SECONDS = 2.0
LISTENER_RECHECK_SECONDS = 0.5
ACCEPT_POLL_SECONDS = 1.0

# The machine this process runs on, by name. Only informational and a fallback: a laptop's
# hostname follows the network it is on, so it cannot say whether a registration is ours.
NODE_NAME: str = socket.gethostname()


@functools.lru_cache(maxsize=1)
def boot_session() -> Optional[str]:
    """An id of the kernel - and, on Linux, the PID namespace - that a pid and a socket belong to.

    A registration from another machine - a home directory shared over the network carries
    every node's - names a pid and a socket that mean nothing here, and so does one left by a
    previous boot of this machine, or by a container that shares this kernel but not its
    process table. A hostname cannot tell: it differs between two networks on a laptop and is
    the same across a reboot. The boot id and the PID namespace do neither.
    """
    found = None
    try:
        with open('/proc/sys/kernel/random/boot_id', 'r', encoding='ascii') as f:
            found = f.read().strip() or None
    except OSError:
        pass
    if found is None:
        try:
            completed = subprocess.run(['sysctl', '-n', 'kern.bootsessionuuid'],
                                       capture_output=True, text=True, timeout=5)
            if completed.returncode == 0:
                found = completed.stdout.strip() or None
        except Exception:
            pass
    if found is not None:
        try:
            # `pid:[4026531836]`: the same for every process of a container, different between
            # two containers on one kernel
            found += '/' + os.readlink('/proc/self/ns/pid')
        except OSError:
            pass
    return found


def node_tag() -> str:
    """A short, filename-safe name for this node, so two nodes' registrations never collide.

    Registrations share a directory and are named by pid, and two nodes can each have a shim
    with the same pid: one overwrote the other's record, and the other's exit deleted it.
    """
    return hashlib.sha1((boot_session() or NODE_NAME).encode('utf-8')).hexdigest()[:8]


def process_start_marker(pid: int) -> Optional[str]:
    """What identifies one process among all the ones a pid has ever named, where it can be read.

    Linux keeps a process's start time in jiffies since boot, which no clock adjustment moves.
    None elsewhere, where the age from `ps` is all there is.
    """
    try:
        with open(f'/proc/{pid}/stat', 'r', encoding='ascii') as f:
            started = start_time_from_stat(f.read())
    except OSError:
        return None
    return f'{boot_session()}:{started}' if started else None


def start_time_from_stat(text: str) -> Optional[str]:
    """Field 22 of a /proc/<pid>/stat line: when the process started, in jiffies since boot.

    The command name is field 2, in parentheses, and may hold spaces and parentheses of its own,
    so the fields are counted from the last closing one.
    """
    fields = text.rpartition(')')[2].split()
    return fields[19] if len(fields) > 19 else None


# A turn that ended while nobody was connected is kept this long for the bridge to collect. The
# bridge reconnects within seconds; an hour covers a bridge that was itself restarted meanwhile.
RETAIN_FINISHED_SECONDS = 3600

# our injected requests use string ids in a private namespace, so they can never collide with
# the integer ids the extension hands out
INJECT_ID_PREFIX = 'xagent-'


def process_ancestry(pid: int, depth: int = 12) -> List[int]:
    """Parent pid chain, used to tell which editor window a process belongs to."""
    chain: List[int] = []
    current = pid
    for _ in range(depth):
        if current <= 1:
            break
        try:
            completed = subprocess.run(['ps', '-o', 'ppid=', '-p', str(current)],
                                       capture_output=True, text=True, timeout=5)
            parent = int(completed.stdout.strip())
        except Exception:
            break
        chain.append(parent)
        current = parent
    return chain


def process_age_seconds(pid: int) -> Optional[float]:
    """How long a process has been running, or None when `ps` cannot say.

    A pid says that *a* process exists, not that it is the one that registered: a registration
    left behind by a killed shim names a pid that is later given to something else. Age tells
    them apart - a process cannot be older than the registration it supposedly wrote - without
    depending on the time zone, which `ps`'s start-time column does.
    """
    try:
        completed = subprocess.run(['ps', '-o', 'etime=', '-p', str(pid)],
                                   capture_output=True, text=True, timeout=5)
        text = completed.stdout.strip()
        if completed.returncode != 0 or not text:
            return None
        days, _, clock = text.rpartition('-')
        seconds = 0
        for part in clock.split(':'):
            seconds = seconds * 60 + int(part)
        return float(seconds + (int(days) * 86400 if days else 0))
    except Exception:
        return None


def split_wrapper_argv(argv: List[str]) -> tuple:
    """Separate the wrapped executable from the arguments meant for it.

    A wrapper is invoked as `<wrapper> <real-binary> <args...>`, and sometimes as
    `<wrapper> <node> <cli.js> <args...>` when the extension falls back to the JS entry point.
    """
    if not argv:
        return [], []

    first = argv[0]
    if os.path.isfile(first) and os.access(first, os.X_OK):
        if len(argv) > 1 and argv[1].endswith('.js') and os.path.isfile(argv[1]):
            return [first, argv[1]], argv[2:]
        return [first], argv[1:]
    return [], argv


def new_inject_id() -> str:
    return INJECT_ID_PREFIX + uuid.uuid4().hex[:12]


# The request id the bridge puts in every envelope and asks the peer to end its answer with. A
# message that ends with it is the answer to that request, whatever else the shim's
# bookkeeping says.
REQUEST_TOKEN_PATTERN = re.compile(r'\breq_\d+_[0-9a-f]{6}\b')


def request_token_in(text: Optional[str]) -> Optional[str]:
    match = REQUEST_TOKEN_PATTERN.search(text or '')
    return match.group(0) if match else None


def answered_request_tokens(text: Optional[str]) -> List[str]:
    """The request ids a message answers: the ones on its last line that names any.

    The envelope asks for the id on its own final line, and an answer names other requests
    along the way - the one it follows up, one it reports on. Any mention used to count: a
    session answering one sender, which mentioned another sender's request in passing, had
    that turn relayed to the other sender as its answer. Only the closing line says which
    request a message answers; an older id quoted above it does not.
    """
    for line in reversed((text or '').splitlines()):
        found = REQUEST_TOKEN_PATTERN.findall(line)
        if found:
            return found
    return []


class SecureRotatingFileHandler(logging.handlers.RotatingFileHandler):
    """A rotating log whose every generation is owner-only, including after a rollover.

    Rotation opens the next file itself, so setting the mode once on the first one would
    leave every later generation at whatever the umask gives it.

    Every server, front and shim writes the same few logs, and the stock handler decides by
    the size of the file it holds open. Once one process had rotated, every other one still
    held the renamed file - past the limit - and rotated again with its next line. Dozens of
    servers released by one reload wrote a line each within a second, each line pushed the
    history one generation further out, and megabytes of log became four lines. So the size
    is that of the file at the path now, a process that finds the file was rotated under it
    reopens instead, and a rotation is made under a lock, by the one process that still finds
    it due once it holds the lock.
    """

    def _reopen_if_rotated(self) -> bool:
        """Point the stream at the file the path names now. True when it had to move."""
        try:
            on_disk = os.stat(self.baseFilename)
        except FileNotFoundError:
            on_disk = None
        if self.stream is not None and on_disk is not None:
            try:
                held = os.fstat(self.stream.fileno())
                if (held.st_ino, held.st_dev) == (on_disk.st_ino, on_disk.st_dev):
                    return False
            except (OSError, ValueError):
                pass
        if self.stream is not None:
            with contextlib.suppress(Exception):
                self.stream.close()
        self.stream = self._open()
        return True

    def shouldRollover(self, record: logging.LogRecord) -> bool:
        if self.maxBytes <= 0:
            return False
        self._reopen_if_rotated()
        try:
            size = os.fstat(self.stream.fileno()).st_size
        except (OSError, ValueError):
            return False
        return size + len(self.format(record)) + 1 >= self.maxBytes

    def doRollover(self) -> None:
        fd = os.open(self.baseFilename + '.lock', os.O_WRONLY | os.O_CREAT, config.FILE_MODE)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            # another process rotated while this one waited for the lock: nothing left to do
            if self._reopen_if_rotated():
                return
            super().doRollover()
        finally:
            with contextlib.suppress(OSError):
                fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)

    def _open(self):
        flags = os.O_WRONLY | os.O_CREAT | (os.O_TRUNC if 'w' in self.mode else os.O_APPEND)
        fd = os.open(self.baseFilename, flags, config.FILE_MODE)
        try:
            # open(2)'s mode argument applies only when it creates the file, so a log that
            # already exists keeps whatever it had - which is how a log written before any of
            # this stayed 0644 while being appended to through a handler that looks secure.
            os.fchmod(fd, config.FILE_MODE)
        except OSError:
            os.close(fd)
            raise
        return os.fdopen(fd, self.mode, encoding=self.encoding)


def shim_logger(agent: str) -> logging.Logger:
    """A per-process log for the shim, so a turn it lost track of can be reconstructed later.

    The shim runs inside the editor's process tree with no terminal; without this, "the shim
    never reported the turn over" is a dead end. Stdout is the extension's channel and must
    stay clean, so only a file is used.
    """
    log = logging.getLogger(f'cross_agent_mcp.shim.{agent}')
    if log.handlers:
        return log
    log.setLevel(logging.INFO)
    log.propagate = False
    try:
        # ensure_dirs rather than secure_makedirs: it also runs the once-per-process repair,
        # and a shim is a separate process that otherwise never calls it - which left the
        # shim logs as the one part of the state tree an upgrade never reached.
        config.ensure_dirs()
        handler = SecureRotatingFileHandler(
            config.LOG_DIR + f'shim-{agent}.log', maxBytes=1_000_000, backupCount=2,
            encoding='utf-8')
        handler.setFormatter(logging.Formatter(
            '%(asctime)s - pid %(process)d - %(levelname)s - %(message)s'))
        log.addHandler(handler)
    except Exception:
        log.addHandler(logging.NullHandler())
    return log


class Turn:
    """One bridged message and the turn it started, from hand-over to the peer's last word.

    The turn outlives the socket request that started it. A request used to wait for the whole
    turn and give up at a deadline, and giving up was final: the shim dropped its record while
    the peer kept working, so the answer, when it came, had nowhere to go but the transcript.
    Now the record stays until the bridge collects it, and the bridge may come back for it as
    often as it likes.

    Three moments matter to a caller and are kept apart:
      accepted - the peer's process took the message; it will be answered, or at least seen
      done     - the turn ended, with a reply or an error
      neither  - the message may not have landed at all
    """

    def __init__(self, session_id: Optional[str], is_created: bool,
                 token: Optional[str] = None) -> None:
        self.injection_id = new_inject_id()
        self.session_id = session_id
        self.is_created = is_created
        self.turn_id: Optional[str] = None
        self.messages: List[str] = []
        self.result: Optional[str] = None
        self.error: Optional[str] = None
        self.is_accepted = False
        # the request id inside the message, and the peer's message that echoed it back - the
        # one piece of evidence that does not depend on matching the app server's turn ids
        self.token = token
        self.echo: Optional[str] = None
        self.started_at = time.time()
        self.finished_at: Optional[float] = None
        # `progress` fires on acceptance and on completion; `done` only on completion
        self.progress = threading.Event()
        self.done = threading.Event()

    def accept(self) -> None:
        self.is_accepted = True
        self.progress.set()

    def finish(self, error: Optional[str] = None) -> None:
        if error:
            self.error = error
        self.finished_at = time.time()
        self.done.set()
        self.progress.set()

    def wait(self, timeout: float, until_accepted: bool = False) -> None:
        """Block until the turn ends - or, if asked, until it is merely accepted."""
        if until_accepted:
            self.progress.wait(timeout)
        else:
            self.done.wait(timeout)

    def describe(self, reply: str, waited: float) -> Dict[str, Any]:
        base: Dict[str, Any] = {
            'injectionId': self.injection_id,
            'sessionId': self.session_id,
            'threadId': self.session_id,
            'turnId': self.turn_id,
            'wasCreated': self.is_created,
            'accepted': self.is_accepted,
        }
        if self.error:
            return {**base, 'ok': False, 'error': self.error}
        if not self.done.is_set():
            return {**base, 'ok': False, 'pending': True,
                    'error': f'turn still running after {round(waited)}s',
                    'partial': '\n'.join(self.messages)}
        return {**base, 'ok': True, 'reply': reply}


def socket_directories() -> List[str]:
    """Where a listener may be bound, best first, each tried until one can be used.

    The configured directory, then the predictable one in /tmp - which another account can have
    created first, and which is then refused - then this user's own temporary directory (private
    on macOS, where no XDG runtime directory exists to fall back on), and last the directory the
    sockets lived in before they were moved off the state tree. A shim with no listener at all is
    one the bridge cannot reach, so a last resort that works beats a preference that does not.
    """
    candidates = (SOCKET_DIR, config.FALLBACK_RUNTIME_DIR,
                  os.path.join(tempfile.gettempdir(), f'cross-agent-{os.getuid()}'),
                  REGISTRY_DIR)
    return list(dict.fromkeys(d.rstrip('/') for d in candidates))


class PanelShim:
    """Base for a shim that wraps one live agent process."""

    agent: str = ''

    def __init__(self, command: List[str], argv: List[str]) -> None:
        self.command = command
        self.argv = argv
        self.process: Optional[subprocess.Popen] = None
        self.stdin_lock = threading.Lock()
        self.state_lock = threading.Lock()
        self.socket_path = os.path.join(SOCKET_DIR, f'{self.agent}-{os.getpid()}.sock')
        self.registry_path = REGISTRY_DIR + f'{self.agent}-{node_tag()}-{os.getpid()}.json'
        # turns the bridge has not collected yet, by injection id
        self.turns: Dict[str, Turn] = {}
        # Tells this shim's listener from anything else that might answer at its pathname, and
        # tells the bridge a shim that repairs its own listener from one that predates that.
        self.instance_id = uuid.uuid4().hex
        # Guards the listener, the registration and `_is_stopped` together, so that the
        # watchdog can never rebuild or re-register after `unregister` has taken them away.
        self._lifecycle_lock = threading.RLock()
        self._listener: Optional[socket.socket] = None
        self._is_stopped = False
        self._ancestors: Optional[List[int]] = None
        self._started_at: Optional[float] = None
        self._published_sessions: Optional[List[str]] = None
        self._published_socket: Optional[str] = None
        self._acceptor: Optional[threading.Thread] = None
        self._last_repair_failure: Optional[str] = None
        # set to make the watchdog look now instead of at its next turn
        self._check_now = threading.Event()

    # ------------------------------------------------------------- subclasses

    def status(self) -> Dict[str, Any]:
        raise NotImplementedError

    def inject(self, text: str, session_id: Optional[str], timeout: int,
               cwd: Optional[str] = None, title: Optional[str] = None,
               accept_timeout: Optional[int] = None,
               create_new: bool = False) -> Dict[str, Any]:
        """Deliver a message into the panel, opening a conversation if none is running.

        With `accept_timeout` the call returns as soon as the peer has taken the message, and
        the turn is left for `await_turn` to collect. Without it the call waits `timeout` for
        the turn to end, as it always did.

        `create_new` is the caller saying the message must start a *new* conversation. A shim
        that cannot open one refuses the request outright rather than writing the message into
        whatever conversation it happens to be driving: the caller asked for a conversation
        with no context in it, and delivering into an existing one gives it the opposite.
        """
        raise NotImplementedError

    def reply_of(self, turn: Turn) -> str:
        """The text a finished turn is answered with."""
        raise NotImplementedError

    # ------------------------------------------------------------ turn ledger

    def _keep(self, turn: Turn) -> None:
        with self.state_lock:
            self.turns[turn.injection_id] = turn

    def _forget_turn(self, injection_id: str) -> None:
        with self.state_lock:
            self.turns.pop(injection_id, None)

    def _prune_turns(self) -> None:
        cutoff = time.time() - RETAIN_FINISHED_SECONDS
        with self.state_lock:
            for injection_id in [i for i, t in self.turns.items()
                                 if t.finished_at is not None and t.finished_at < cutoff]:
                self.turns.pop(injection_id, None)

    def settle(self, turn: Turn) -> Dict[str, Any]:
        """Report a turn as it stands, keeping it collectable while it is still running."""
        result = turn.describe(self.reply_of(turn) if turn.done.is_set() else '',
                               time.time() - turn.started_at)
        if result.get('pending'):
            self._keep(turn)
        else:
            self._forget_turn(turn.injection_id)
        return result

    def await_turn(self, injection_id: Optional[str], timeout: int) -> Dict[str, Any]:
        """Wait for a turn a previous `send` left running, and hand back what it produced."""
        with self.state_lock:
            turn = self.turns.get(injection_id or '')
        if turn is None:
            return {'ok': False, 'accepted': None,
                    'error': f'no turn {injection_id} is pending in this panel process: it was '
                             'never started here, was already collected, or this panel process '
                             'restarted since'}
        turn.wait(timeout)
        return self.settle(turn)

    # --------------------------------------------------------------- registry

    def hosted_session_ids(self) -> Optional[List[str]]:
        """The sessions this shim hosts right now, as the registration should list them.

        None when they cannot be read at the moment, so that a failed read is never published
        as "hosts nothing".
        """
        try:
            status = self.status()
        except Exception:
            return None
        found = set()
        for entry in (status.get('sessions') or status.get('threads') or []):
            session_id = entry.get('session_id') or entry.get('thread_id')
            if session_id:
                found.add(str(session_id))
        return sorted(found)

    def register(self) -> None:
        """Publish where this shim can be reached and which sessions it hosts.

        The sessions are what lets the bridge say, when the socket cannot be reached, that a
        conversation is held open by a process that is still alive - and so must not be
        resumed from a second process, which the first would refuse as a second writer.
        Written to a temporary and renamed, so a reader never sees half a record.
        """
        with self._lifecycle_lock:
            if self._is_stopped:
                return
            config.secure_makedirs(REGISTRY_DIR)
            if self._ancestors is None:
                self._ancestors = process_ancestry(os.getpid())
                self._started_at = time.time()
            sessions = self.hosted_session_ids()
            if sessions is None:
                sessions = self._published_sessions or []
            record = {
                'agent': self.agent,
                'pid': os.getpid(),
                'host': NODE_NAME,
                'boot': boot_session(),
                'process': process_start_marker(os.getpid()),
                'instance': self.instance_id,
                'socket': self.socket_path,
                'ancestors': self._ancestors,
                'started_at': self._started_at,
                'argv': self.argv,
                'sessions': sessions,
            }
            temporary = self.registry_path + '.tmp'
            with config.secure_open(temporary) as f:
                json.dump(record, f)
            os.replace(temporary, self.registry_path)
            self._published_sessions = sessions
            self._published_socket = self.socket_path

    def unregister(self) -> None:
        with self._lifecycle_lock:
            self._is_stopped = True
            listener, self._listener = self._listener, None
        if listener is not None:
            with contextlib.suppress(Exception):
                listener.close()
        for path in (self.registry_path, self.registry_path + '.tmp', self.socket_path):
            with contextlib.suppress(OSError):
                os.remove(path)

    # ----------------------------------------------------------- side channel

    def write_to_child(self, payload: str) -> None:
        with self.stdin_lock:
            assert self.process and self.process.stdin
            self.process.stdin.write(payload)
            self.process.stdin.flush()

    def _handle_request(self, request: Dict[str, Any]) -> Dict[str, Any]:
        operation = request.get('op')
        if operation == 'ping':
            # the shim's own check that a connect to its pathname reaches it - and not a
            # stranger, or a socket nobody is listening on any more
            return {'ok': True, 'instance': self.instance_id, 'pid': os.getpid()}
        self._prune_turns()
        if operation == 'status':
            return self.status()
        if operation == 'send':
            accept_timeout = request.get('acceptTimeout')
            return self.inject(
                str(request.get('text') or ''),
                request.get('sessionId') or request.get('threadId'),
                int(request.get('timeout') or DEFAULT_INJECT_TIMEOUT),
                request.get('cwd'),
                request.get('title'),
                int(accept_timeout) if accept_timeout is not None else None,
                bool(request.get('createNew')),
            )
        if operation == 'await':
            return self.await_turn(
                request.get('injectionId'),
                int(request.get('timeout') or DEFAULT_INJECT_TIMEOUT),
            )
        return {'ok': False, 'error': f'unknown op: {operation}'}

    def _serve_client(self, connection: socket.socket) -> None:
        # closed on every way out, an empty health-check connection or an oversized request included
        try:
            try:
                buffer = b''
                while b'\n' not in buffer:
                    chunk = connection.recv(65536)
                    if not chunk:
                        return
                    buffer += chunk
                    if len(buffer) > MAX_REQUEST_BYTES:
                        return
                response = self._handle_request(
                    json.loads(buffer.split(b'\n', 1)[0].decode('utf-8')))
            except Exception as e:
                response = {'ok': False, 'error': f'{type(e).__name__}: {e}'}

            with contextlib.suppress(Exception):
                connection.sendall(
                    (json.dumps(response, ensure_ascii=False) + '\n').encode('utf-8'))
        finally:
            with contextlib.suppress(Exception):
                connection.close()

    def _log(self) -> logging.Logger:
        return getattr(self, 'log', None) or shim_logger(self.agent)

    def _listen_at(self, path: str) -> socket.socket:
        """A listening socket bound at `path`, replacing whatever socket was left there.

        A leftover that is not a socket is not ours to remove.
        """
        try:
            leftover: Optional[os.stat_result] = os.lstat(path)
        except FileNotFoundError:
            leftover = None
        if leftover is not None:
            if not stat.S_ISSOCK(leftover.st_mode):
                raise OSError(f'{path} exists and is not a socket')
            os.unlink(path)

        server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            server.bind(path)
            os.chmod(path, 0o600)
            server.listen(SOCKET_BACKLOG)
            server.settimeout(ACCEPT_POLL_SECONDS)
        except BaseException:
            server.close()
            raise
        return server

    def _open_listener(self) -> None:
        """Bind a new listener on node-local storage and make it the live one.

        The directories of `socket_directories` are tried in order; one that has vanished is
        created again. The listener being replaced is closed only once the new one
        is in place, and nothing else is touched: connections it already accepted belong to
        their own threads, and the turns, the agent and its conversations do not depend on the
        socket at all.
        """
        errors = []
        for directory in socket_directories():
            path = os.path.join(directory, f'{self.agent}-{os.getpid()}.sock')
            try:
                config.secure_runtime_dir(directory)
                listener = self._listen_at(path)
            except (OSError, ValueError) as e:
                errors.append(f'{path}: {e}')
                continue

            with self._lifecycle_lock:
                if self._is_stopped:
                    listener.close()
                    with contextlib.suppress(OSError):
                        os.unlink(path)
                    return
                previous, self._listener = self._listener, listener
                moved_from, self.socket_path = self.socket_path, path
            if previous is not None:
                with contextlib.suppress(Exception):
                    previous.close()
            if moved_from != path:
                with contextlib.suppress(OSError):
                    if stat.S_ISSOCK(os.lstat(moved_from).st_mode):
                        os.unlink(moved_from)
            return
        raise OSError('; '.join(errors))

    def _probe_own_socket(self) -> Optional[str]:
        """None when a connect to this shim's own pathname is answered by this shim, else why not.

        Neither the file nor the pid says whether the transport works: one listener stayed
        blocked in accept() with SO_ACCEPTCONN set while every connect to its pathname was
        refused. Only a connect that gets an answer back is evidence.
        """
        probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        probe.settimeout(LISTENER_PROBE_SECONDS)
        try:
            probe.connect(self.socket_path)
            probe.sendall(b'{"op": "ping"}\n')
            buffer = b''
            while b'\n' not in buffer:
                chunk = probe.recv(4096)
                if not chunk:
                    return 'the connection was closed without an answer'
                buffer += chunk
            answer = json.loads(buffer.split(b'\n', 1)[0].decode('utf-8'))
            if answer.get('instance') != self.instance_id:
                return 'the pathname is answered by something other than this shim'
            return None
        except Exception as e:
            return f'{type(e).__name__}: {e}'
        finally:
            with contextlib.suppress(Exception):
                probe.close()

    def _has_clients_waiting(self) -> bool:
        """Whether the live listener has connections queued that nothing has accepted yet.

        A dead pathname never has any: nobody can connect through it. Whoever is queued got to
        this listener, so it is working - merely busy or briefly not accepted from.
        """
        listener = self._listener
        if listener is None:
            return False
        try:
            return bool(select.select([listener], [], [], 0)[0])
        except (OSError, ValueError):
            return False

    def _mend_listener(self) -> None:
        if self._listener is None:
            reason: Optional[str] = 'there is no listener'
        else:
            reason = self._probe_own_socket()
            if reason is not None:
                # one more look before blaming the listener for a slow moment
                time.sleep(LISTENER_RECHECK_SECONDS)
                reason = self._probe_own_socket()
            if reason is not None and self._has_clients_waiting():
                # A full accept queue refuses a connect (macOS) or stalls it (Linux) exactly as a
                # dead binding does. Replacing the listener would reset every request waiting in
                # it, so the queue is left to drain, and looked at again on the next pass.
                return
        if reason is not None:
            self._open_listener()
            self._last_repair_failure = None
            self._log().warning(f'listener rebuilt at {self.socket_path}: {reason}')

    def _keep_registration_current(self) -> None:
        """Publish the registration again if it was lost, or no longer says what is true.

        Independent of whether the listener could be repaired: a shim that cannot bind anywhere
        still has to be known to hold its sessions, or the bridge would take it for a closed
        panel and resume them from a second process.
        """
        sessions = self.hosted_session_ids()
        if (not os.path.exists(self.registry_path)
                or self._published_socket != self.socket_path
                or (sessions is not None and sessions != self._published_sessions)):
            self.register()

    def _tend_side_channel(self) -> None:
        """One pass of the watchdog: confirm the listener answers, and mend what does not."""
        if (self._acceptor is not None and not self._acceptor.is_alive()
                and not self._is_stopped):
            self._acceptor = self._start_thread(self.serve_socket)
        try:
            self._mend_listener()
        finally:
            self._keep_registration_current()

    def watch_listener(self) -> None:
        """Keep the side channel reachable for as long as the shim lives.

        Only the listener is rebuilt. The agent, the conversations and every turn already
        accepted live in this process and are untouched, so a bridge that comes back finds
        them where it left them - which is what a window reload used to be needed for.
        """
        while not self._is_stopped:
            self._check_now.wait(LISTENER_CHECK_SECONDS)
            self._check_now.clear()
            if self._is_stopped:
                return
            try:
                self._tend_side_channel()
            except Exception as e:
                # said once per distinct failure, not every few seconds
                failure = f'{type(e).__name__}: {e}'
                if failure != self._last_repair_failure:
                    self._last_repair_failure = failure
                    self._log().error(f'side channel could not be repaired: {failure}')

    def serve_socket(self) -> None:
        """Accept clients, one thread each, for as long as the shim lives.

        The listener underneath can be replaced at any moment, so each pass takes the current
        one. A failed accept used to end this loop for good, leaving a registered shim with
        nothing listening; now it only asks the watchdog to look.
        """
        while not self._is_stopped:
            listener = self._listener
            if listener is None:
                time.sleep(ACCEPT_POLL_SECONDS)
                continue
            try:
                connection, _ = listener.accept()
            except socket.timeout:
                continue
            except OSError:
                if listener is self._listener:
                    self._check_now.set()
                time.sleep(0.2)
                continue
            try:
                threading.Thread(target=self._serve_client, args=(connection,),
                                 daemon=True).start()
            except Exception:
                # no thread to be had - a process limit, say. This one client is dropped and
                # the bridge asks again; the loop is not, or nothing would ever accept again
                with contextlib.suppress(Exception):
                    connection.close()
                time.sleep(0.2)

    @staticmethod
    def _start_thread(target) -> threading.Thread:
        thread = threading.Thread(target=target, daemon=True)
        thread.start()
        return thread

    def start_side_channel(self) -> None:
        """The side channel must never be able to take the passthrough down with it."""
        # each step on its own: a shim that cannot bind still has to be registered, and one
        # that cannot register still has to listen. The watchdog keeps trying both.
        for step in (self._open_listener, self.register):
            try:
                step()
            except Exception as e:
                print(f'cross-agent shim: side channel unavailable for now ({e})',
                      file=sys.stderr)
        self._acceptor = self._start_thread(self.serve_socket)
        self._start_thread(self.watch_listener)
