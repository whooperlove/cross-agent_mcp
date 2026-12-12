"""Discover the currently active Claude Code, Codex, Grok Build and OpenCode sessions.

Every product persists each session as a JSONL transcript, so "which session is the
user talking to right now" reduces to "which transcript was written to most recently".

  Claude Code : ~/.claude/projects/<slugified-cwd>/<session-uuid>.jsonl
  Codex       : ~/.codex/sessions/<YYYY>/<MM>/<DD>/rollout-<ts>-<uuid>.jsonl
  Grok Build  : ~/.grok/sessions/<percent-encoded-cwd>/<session-uuid>/{summary,updates}.json[l]

OpenCode is the exception: one SQLite database holds every session, and it is read rather
than tailed - see the OpenCode section below.
"""

import datetime
import glob
import json
import logging
import os
import pathlib
import re
import sqlite3
import time
import urllib.parse
from typing import Any, Dict, Iterator, List, Optional, Tuple

from . import config, panel, registry


logger = logging.getLogger('cross_agent_mcp.discovery')

# how many leading transcript lines are inspected to recover session metadata
CLAUDE_HEAD_LINES = 120

SCOPE_CWD = 'cwd'
SCOPE_TREE = 'tree'
SCOPE_ANY = 'any'

# how a session's working directory relates to the one being searched; lower sorts first
CWD_EXACT = 0
CWD_DESCENDANT = 1
CWD_ANCESTOR = 2
CWD_UNRELATED = 3

# Which relations each scope accepts. Ancestors are opt-in: every directory sits under the
# home directory, so accepting them by default would let a session opened at ~ answer for
# every project on the machine.
SCOPE_RELATIONS: Dict[str, Any] = {
    SCOPE_CWD: (CWD_EXACT, CWD_DESCENDANT),
    SCOPE_TREE: (CWD_EXACT, CWD_DESCENDANT, CWD_ANCESTOR),
}
SCOPES = (SCOPE_CWD, SCOPE_TREE, SCOPE_ANY)


def slugify_project_dir(cwd: str) -> str:
    """Reproduce Claude Code's project directory name for a working directory."""
    return re.sub(r'[^a-zA-Z0-9]', '-', os.path.realpath(os.path.expanduser(cwd)))


def _safe_mtime(path: Optional[str]) -> float:
    """A transcript can be rotated away mid-scan; treat that as infinitely old.

    `None` is not a missing file but a session with no transcript file of its own -
    OpenCode keeps every session in one database - and reports as 0: a shared file's mtime
    would say "this session moved" whenever any other one did.
    """
    if not path:
        return 0.0
    try:
        return os.path.getmtime(path)
    except OSError:
        return 0.0


def _cwd_relation(session_cwd: Optional[str], target_cwd: str) -> Optional[int]:
    """Classify a session's directory against the directory being searched."""
    if not session_cwd:
        return None

    left = os.path.realpath(session_cwd)
    right = os.path.realpath(target_cwd)
    if left == right:
        return CWD_EXACT
    if left.startswith(right + '/'):
        return CWD_DESCENDANT
    if right.startswith(left + '/'):
        return CWD_ANCESTOR
    return None


def _is_in_scope(relation: Optional[int], scope: str) -> bool:
    if scope == SCOPE_ANY:
        return True
    return relation is not None and relation in SCOPE_RELATIONS[scope]


def _sort_key(session: Dict[str, Any]):
    """Closest directory relation first, then most recently written."""
    relation = session.get('cwd_relation')
    return (CWD_UNRELATED if relation is None else relation, -session['mtime'])


def _describe_age(mtime: float) -> Dict[str, Any]:
    age_minutes = (time.time() - mtime) / 60.0
    return {
        'mtime': mtime,
        'updated_at': time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(mtime)),
        'age_minutes': round(age_minutes, 1),
        'is_active': age_minutes <= config.ACTIVE_WINDOW_MINUTES,
    }


def _shorten(text: str, limit: int = 90) -> str:
    flat = ' '.join(str(text).split())
    return flat[:limit] + ('…' if len(flat) > limit else '')


# ------------------------------------------------------------- Claude Code

def _extract_text(message: Any) -> str:
    if isinstance(message, str):
        return message
    if isinstance(message, dict):
        content = message.get('content')
        if isinstance(content, str):
            return content
        if isinstance(content, list):
            parts = [b.get('text', '') for b in content
                     if isinstance(b, dict) and b.get('type') == 'text']
            return ' '.join(p for p in parts if p)
    return ''


def _latest_custom_title(path: str) -> Optional[str]:
    """The name a conversation carries *now*.

    A rename is appended wherever the transcript currently ends, so a session named after its
    first CLAUDE_HEAD_LINES lines has nothing in its head to find: a 5391-line transcript
    renamed at line 5388 kept answering to its generated title and could not be reached by the
    name on its own panel. Every session therefore pays a read of the end, not only the ones
    that already showed a name.

    The end is read backwards a chunk at a time and stopped at the first name found, so a
    session renamed recently - the ordinary case - costs one chunk rather than the whole bound.
    A fixed byte window cannot do this: a single record here has been measured at 481,799
    bytes, so a window sized for "the last few hundred lines" can be spent entirely on one of
    them and miss a name written just before it.
    """
    for line in _reversed_records(path, TAIL_BYTES):
        if '"custom-title"' not in line:
            continue
        try:
            entry = json.loads(line)
        except Exception:
            continue
        if entry.get('type') == 'custom-title' and entry.get('customTitle'):
            return str(entry['customTitle'])
    return None


def _parse_claude_session(path: str) -> Optional[Dict[str, Any]]:
    session_id = os.path.basename(path)[:-len('.jsonl')]
    session_cwd: Optional[str] = None
    origin: Optional[str] = None
    title = ''
    custom_title = ''
    has_user_message = False
    is_sidechain_only = True

    try:
        with open(path, 'r', encoding='utf-8', errors='replace') as f:
            for index, line in enumerate(f):
                if index >= CLAUDE_HEAD_LINES:
                    break
                try:
                    entry = json.loads(line)
                except Exception:
                    continue

                if entry.get('type') == 'custom-title' and entry.get('customTitle'):
                    custom_title = str(entry['customTitle'])

                if entry.get('type') == 'ai-title' and entry.get('aiTitle'):
                    title = str(entry['aiTitle'])

                if entry.get('type') not in ('user', 'assistant'):
                    continue

                if not entry.get('isSidechain'):
                    is_sidechain_only = False
                if session_cwd is None:
                    session_cwd = entry.get('cwd')
                    origin = entry.get('entrypoint')
                if entry.get('type') == 'user' and not has_user_message:
                    has_user_message = True
                    if not title:
                        title = _shorten(_extract_text(entry.get('message')))
    except Exception as e:
        logger.debug(f'_parse_claude_session [exception]: {path} {e}')
        return None

    if not has_user_message or is_sidechain_only:
        return None

    # A name the human gave the conversation, shown at the top of its panel. It outranks the
    # generated title and the first message, because it is the only one they can be expected
    # to say back to us - "the koppa_studio session" means this, not the words it opened with.
    custom_title = _latest_custom_title(path) or custom_title

    info: Dict[str, Any] = {
        'agent': config.AGENT_CLAUDE,
        'session_id': session_id,
        'cwd': session_cwd,
        'path': path,
        'origin': origin,
        'title': custom_title or title,
        'is_named': bool(custom_title),
    }
    info.update(_describe_age(_safe_mtime(path)))
    return info


def _claude_project_dirs(scope: str, cwd: str) -> List[str]:
    """Project directories worth opening for this search.

    The directory name is a pure character substitution of the path, so containment survives
    as a prefix relation on the slug. That narrows the scan cheaply; the per-session `cwd`
    recorded in the transcript then rejects the false positives the lossy slug lets through.
    """
    entries = [p for p in glob.glob(config.CLAUDE_PROJECTS_DIR + '*') if os.path.isdir(p)]
    if scope == SCOPE_ANY:
        return entries

    target = slugify_project_dir(cwd)
    accepts_ancestor = CWD_ANCESTOR in SCOPE_RELATIONS[scope]
    keep: List[str] = []
    for path in entries:
        name = os.path.basename(path)
        if name == target or name.startswith(target + '-'):
            keep.append(path)
        elif accepts_ancestor and target.startswith(name + '-'):
            keep.append(path)
    return keep


def list_claude_sessions(scope: str, cwd: str, limit: int = 20) -> List[Dict[str, Any]]:
    paths: List[str] = []
    for project_dir in _claude_project_dirs(scope, cwd):
        paths.extend(glob.glob(project_dir + '/*.jsonl'))

    paths = sorted(paths, key=_safe_mtime, reverse=True)

    sessions: List[Dict[str, Any]] = []
    for path in paths:
        if len(sessions) >= limit:
            break

        info = _parse_claude_session(path)
        if not info:
            continue

        relation = _cwd_relation(info.get('cwd'), cwd)
        if not _is_in_scope(relation, scope):
            continue
        info['cwd_relation'] = relation
        sessions.append(info)

    return sorted(sessions, key=_sort_key)


# ------------------------------------------------------------------- Codex

def _load_codex_thread_names() -> Dict[str, str]:
    names: Dict[str, str] = {}
    try:
        with open(config.CODEX_SESSION_INDEX_PATH, 'r', encoding='utf-8', errors='replace') as f:
            for line in f:
                try:
                    entry = json.loads(line)
                except Exception:
                    continue
                if entry.get('id'):
                    names[entry['id']] = entry.get('thread_name') or ''
    except FileNotFoundError:
        pass
    except Exception as e:
        logger.debug(f'_load_codex_thread_names [exception]: {e}')
    return names


def _parse_codex_session(path: str) -> Optional[Dict[str, Any]]:
    try:
        with open(path, 'r', encoding='utf-8', errors='replace') as f:
            entry = json.loads(f.readline())
    except Exception:
        return None

    if entry.get('type') != 'session_meta':
        return None

    payload = entry.get('payload', {})
    session_id = payload.get('session_id') or payload.get('id')
    if not session_id:
        return None

    # sub-thread rollouts belong to a Codex subagent, never to the user's chat
    if payload.get('thread_source') != 'user':
        return None

    info: Dict[str, Any] = {
        'agent': config.AGENT_CODEX,
        'session_id': session_id,
        'cwd': payload.get('cwd'),
        'path': path,
        'origin': payload.get('originator'),
        'title': '',
    }
    info.update(_describe_age(_safe_mtime(path)))
    return info


def list_codex_sessions(scope: str, cwd: str, limit: int = 20,
                        since_mtime: Optional[float] = None,
                        stats: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
    """Scan the Codex rollout store, newest first.

    Codex keeps every project's rollouts in one date-partitioned store, so a directory filter
    can only be applied by opening each file. Two bounds keep that honest:

      - `since_mtime` stops the walk at a point in time. Session discovery uses the active
        window, because a transcript older than that cannot be the live session anyway.
      - the count cap only applies when nothing is being filtered out. Truncating a filtered
        scan by file count would silently discard the one session being looked for.
    """
    paths = glob.glob(config.CODEX_SESSIONS_DIR + '**/rollout-*.jsonl', recursive=True)
    paths = sorted(paths, key=_safe_mtime, reverse=True)

    thread_names = _load_codex_thread_names()
    by_session: Dict[str, Dict[str, Any]] = {}
    is_filtering = scope != SCOPE_ANY
    examined = 0

    for path in paths:
        if len(by_session) >= limit:
            break
        if since_mtime is not None and _safe_mtime(path) < since_mtime:
            break
        if not is_filtering and examined >= config.CODEX_SCAN_LIMIT:
            logger.info(f'list_codex_sessions [truncated]: stopped after {examined} of '
                        f'{len(paths)} rollout files')
            if stats is not None:
                stats['is_truncated'] = True
            break
        examined += 1

        info = _parse_codex_session(path)
        if not info:
            continue

        relation = _cwd_relation(info.get('cwd'), cwd)
        if not _is_in_scope(relation, scope):
            continue

        # a resumed thread produces several rollout files: keep the freshest one
        previous = by_session.get(info['session_id'])
        if previous and previous['mtime'] >= info['mtime']:
            continue
        info['title'] = thread_names.get(info['session_id'], '')
        info['is_named'] = bool(info['title'])
        info['cwd_relation'] = relation
        by_session[info['session_id']] = info

    return sorted(by_session.values(), key=_sort_key)[:limit]


# -------------------------------------------------------------------- Grok

# the key the Grok VS Code extension keeps its state under in the editor's database
GROK_EXTENSION_STATE_KEY = 'sahilrakhaiya.grok-build-gui'


def _load_grok_custom_names() -> Dict[str, str]:
    """Names a human gave Grok conversations in the editor, by session id.

    Grok's own summary.json holds a generated title and, after `/rename`, that one - but the
    editor extension names a conversation in its own state, and that is the name on the tab the
    human is looking at. Read straight from the editor's database, read-only, and given up on
    quietly: this is a convenience over the session id, and a store that moved or a key that
    was renamed must cost the names and nothing else.
    """
    names: Dict[str, str] = {}
    for path in config.GROK_NAMES_DBS:
        if not os.path.isfile(path):
            continue
        try:
            connection = sqlite3.connect(pathlib.Path(path).as_uri() + '?mode=ro', uri=True,
                                         timeout=1)
            try:
                row = connection.execute('SELECT value FROM ItemTable WHERE key = ?',
                                         (GROK_EXTENSION_STATE_KEY,)).fetchone()
            finally:
                connection.close()
            meta = (json.loads(row[0]) or {}).get('grok.sessionMeta') if row else None
        except Exception as e:
            logger.debug(f'_load_grok_custom_names [exception]: {path} {e}')
            continue
        if not isinstance(meta, dict):
            continue
        for session_id, entry in meta.items():
            name = entry.get('customName') if isinstance(entry, dict) else None
            if isinstance(name, str) and name.strip():
                names.setdefault(str(session_id).lower(), name.strip())
    return names


def _grok_group_cwd(group_dir: str) -> Optional[str]:
    """The directory a folder of Grok sessions was recorded for, from the folder itself.

    The name is the working directory percent-encoded. Past 255 bytes Grok cannot name a folder
    that way, so it names it by a slug and a hash and writes the real path to `.cwd` inside.
    """
    try:
        with open(os.path.join(group_dir, '.cwd'), 'r', encoding='utf-8') as f:
            recorded = f.read().strip()
        if recorded:
            return recorded
    except OSError:
        pass
    decoded = urllib.parse.unquote(os.path.basename(group_dir))
    return decoded if decoded.startswith('/') else None


def _parse_grok_session(summary_path: str,
                        custom_names: Dict[str, str]) -> Optional[Dict[str, Any]]:
    try:
        with open(summary_path, 'r', encoding='utf-8', errors='replace') as f:
            summary = json.load(f)
    except Exception:
        return None
    if not isinstance(summary, dict):
        return None

    # A subagent's conversation is filed in the same store as the user's. It is the parent's to
    # resume, never something to deliver into.
    if summary.get('session_kind') == 'subagent':
        return None

    block = summary.get('info') if isinstance(summary.get('info'), dict) else {}
    session_id = block.get('id')
    session_dir = os.path.dirname(summary_path)
    # The record inside says whose it is, and a folder whose name and record disagree answers for
    # a conversation nobody asked about - the same rule as a Codex rollout.
    if not is_uuid_session_id(session_id) or os.path.basename(session_dir) != str(session_id).lower():
        return None

    transcript = os.path.join(session_dir, 'updates.jsonl')
    custom = custom_names.get(str(session_id).lower(), '')
    generated = str(summary.get('generated_title') or summary.get('session_summary') or '')
    info: Dict[str, Any] = {
        'agent': config.AGENT_GROK,
        'session_id': str(session_id).lower(),
        'cwd': block.get('cwd'),
        'path': transcript,
        'origin': summary.get('session_kind'),
        # the tab's name outranks the generated one, for the reason a Claude custom title does
        'title': custom or generated,
        'is_named': bool(custom) or bool(summary.get('title_is_manual')),
    }
    info.update(_describe_age(max(_safe_mtime(transcript), _safe_mtime(summary_path))))
    return info


def list_grok_sessions(scope: str, cwd: str, limit: int = 20,
                       since_mtime: Optional[float] = None) -> List[Dict[str, Any]]:
    """Grok sessions, newest first.

    A folder of sessions is named for its working directory, so a scope narrower than `any` is
    decided per folder without opening any of its sessions; the record inside each one then
    confirms it.
    """
    candidates: List[Tuple[float, str]] = []
    for group in glob.glob(config.GROK_SESSIONS_DIR + '*'):
        if not os.path.isdir(group):
            continue
        if scope != SCOPE_ANY and not _is_in_scope(
                _cwd_relation(_grok_group_cwd(group), cwd), scope):
            continue
        for summary_path in glob.glob(group + '/*/summary.json'):
            transcript = os.path.join(os.path.dirname(summary_path), 'updates.jsonl')
            candidates.append((max(_safe_mtime(summary_path), _safe_mtime(transcript)),
                               summary_path))
    candidates.sort(reverse=True)

    custom_names = _load_grok_custom_names()
    sessions: List[Dict[str, Any]] = []
    for mtime, summary_path in candidates:
        if len(sessions) >= limit or (since_mtime is not None and mtime < since_mtime):
            break

        info = _parse_grok_session(summary_path, custom_names)
        if not info:
            continue

        relation = _cwd_relation(info.get('cwd'), cwd)
        if not _is_in_scope(relation, scope):
            continue
        info['cwd_relation'] = relation
        sessions.append(info)

    return sorted(sessions, key=_sort_key)


# ----------------------------------------------------------------- OpenCode

# OpenCode ids are `ses_` followed by base62-ish characters, and are case-sensitive where a
# uuid is not: `ses_...jKsZ...` and its lowercase are different sessions to the store. Lookups
# keep the case exactly as recorded; nothing lowercases an OpenCode id.
OPENCODE_SESSION_ID_PATTERN = re.compile(r'ses_[A-Za-z0-9_-]+', re.ASCII)

# how many messages of an OpenCode session the turn reader looks at, newest first
OPENCODE_TURN_MESSAGES = 100


def is_opencode_session_id(value: Any) -> bool:
    """Whether `value` is shaped like an OpenCode session id (`ses_...`)."""
    return isinstance(value, str) and OPENCODE_SESSION_ID_PATTERN.fullmatch(value) is not None


def is_uuid_session_id(value: Any) -> bool:
    """Whether `value` is shaped like the uuid the four transcript agents name sessions by.

    For those agents this - not the permissive `is_session_id`, which must also accept
    OpenCode's `ses_...` ids for the dispatch above - is what a validation wants: a Copilot
    caller binding or a Grok host variable is none of OpenCode's business, and a `ses_...`
    value must not pass for one.
    """
    return isinstance(value, str) and SESSION_ID_PATTERN.fullmatch(value) is not None


def _opencode_connect() -> Optional[sqlite3.Connection]:
    """A read-only connection to the session database, or None when there is nothing to read.

    OpenCode owns this database and keeps it in WAL mode; a read-only connection of ours can
    read it because the -shm sidecar is ours too. A database being checkpointed or a file that
    does not exist yields None rather than an error: no OpenCode installation means no
    OpenCode sessions, which is an answer, not a failure.
    """
    path = os.path.expanduser(config.OPENCODE_DB_PATH)
    if not os.path.isfile(path):
        return None
    try:
        return sqlite3.connect(pathlib.Path(path).as_uri() + '?mode=ro', uri=True, timeout=2)
    except sqlite3.Error as e:
        logger.debug(f'_opencode_connect [exception]: {path} {e}')
        return None


def _opencode_row_to_session(row: Any) -> Dict[str, Any]:
    """A `session_v2` row (id, directory, title, time_updated-ms) as a session dict."""
    session_id, directory, title, updated_ms = row
    info: Dict[str, Any] = {
        'agent': config.AGENT_OPENCODE,
        'session_id': session_id,
        'cwd': directory,
        # no transcript file of its own to name: every session lives in the one database,
        # and a shared file as `path` would stand in as this session's mtime in reports
        'path': None,
        'origin': None,
        # OpenCode titles its sessions itself, from the first message, unless a human or the
        # bridge set one; nothing on disk tells the two apart. The title is still the name a
        # human knows the session by - `opencode session list` shows it - so it is offered as
        # the name, and the rule that refuses a name two sessions answer to covers the rest.
        'title': str(title or ''),
        'is_named': bool(title),
    }
    info.update(_describe_age(float(updated_ms) / 1000.0))
    return info


def list_opencode_sessions(scope: str, cwd: str, limit: int = 20,
                           since_mtime: Optional[float] = None) -> List[Dict[str, Any]]:
    """OpenCode sessions, newest first.

    Subagent sessions (a `parent_id`) and archived ones are not listed: the parent's
    conversation is the one to deliver into, and an archived session is retired. A scope
    narrower than `any` is decided per row, so the query reads a wider window than `limit`
    before filtering - otherwise sessions from other directories would consume the limit.
    """
    connection = _opencode_connect()
    if connection is None:
        return []
    try:
        since_ms = int(since_mtime * 1000) if since_mtime is not None else None
        window = limit if scope == SCOPE_ANY else max(limit * 10, 200)
        rows = connection.execute(
            'SELECT id, directory, title, time_updated FROM session_v2 '
            'WHERE parent_id IS NULL AND time_archived IS NULL '
            'AND (? IS NULL OR time_updated >= ?) '
            'ORDER BY time_updated DESC LIMIT ?',
            (since_ms, since_ms, max(window, 1)),
        ).fetchall()
    except sqlite3.Error as e:
        logger.debug(f'list_opencode_sessions [exception]: {e}')
        return []
    finally:
        connection.close()

    sessions: List[Dict[str, Any]] = []
    for row in rows:
        if len(sessions) >= limit:
            break
        info = _opencode_row_to_session(row)
        relation = _cwd_relation(info.get('cwd'), cwd)
        if not _is_in_scope(relation, scope):
            continue
        info['cwd_relation'] = relation
        sessions.append(info)
    return sorted(sessions, key=_sort_key)


def session_activity(agent: str, session_id: Optional[str]) -> Optional[Tuple[Any, ...]]:
    """A signature of how far one OpenCode session's own history has moved, or None.

    An inactivity watch resets on this, so it has to answer for this session alone - the
    database's shared write-ahead log would answer for every session at once, and an
    unrelated one would keep a stuck turn alive. Subagent children count as this
    session's own: their work moves their rows, not the parent's.

    The transcript-file agents are not answered here at all. Their watch keeps the found
    session's path for the whole run and stats it each round - microseconds - where
    re-finding it per round would be a glob over the whole store.
    """
    if agent != config.AGENT_OPENCODE or not session_id:
        return None
    try:
        return _opencode_session_activity(session_id)
    except Exception as e:
        logger.debug(f'session_activity [exception]: {agent} {session_id} {e}')
        return None


def _opencode_session_activity(session_id: str) -> Optional[Tuple[Any, ...]]:
    """(session row updated, highest message seq, newest message time, newest part time,
    newest direct child row).

    Every message and part a turn writes moves one of these, and nothing another session
    writes does. The last entry is the session's own direct subagent children - a long
    task handed to one moves its row, not the parent's, while the parent sits quiet
    between events; the review asked exactly that, and the quiet stretches measured in
    this repository's own subagent runs run about a minute: far under the inactivity
    timeout, but a longer task would have tripped it without the children in the
    signature. (Subagent depth is 1 by default; a nested chain would only move its own
    parent's row, which a top-level turn reads only through its own children.)
    """
    connection = _opencode_connect()
    if connection is None:
        return None
    try:
        row = connection.execute(
            'SELECT s.time_updated, '
            '(SELECT COALESCE(MAX(m.seq), 0) FROM session_message m WHERE m.session_id = s.id), '
            '(SELECT COALESCE(MAX(m.time_updated), 0) FROM session_message m WHERE m.session_id = s.id), '
            '(SELECT COALESCE(MAX(p.time_updated), 0) FROM session_part p WHERE p.session_id = s.id), '
            '(SELECT COALESCE(MAX(c.time_updated), 0) FROM session_v2 c WHERE c.parent_id = s.id) '
            'FROM session_v2 s WHERE s.id = ?',
            (session_id,),
        ).fetchone()
    except sqlite3.Error as e:
        logger.debug(f'_opencode_session_activity [exception]: {session_id} {e}')
        return None
    finally:
        connection.close()
    return tuple(row) if row else None


def _find_opencode_session(session_id: str) -> Optional[Dict[str, Any]]:
    """Look up one OpenCode session by its exact id - including an archived one.

    An exact id is an address someone chose deliberately, so retirement does not hide it; the
    listing keeps excluding archived sessions, and activity checks say when one is stale.
    """
    connection = _opencode_connect()
    if connection is None:
        return None
    try:
        row = connection.execute(
            'SELECT id, directory, title, time_updated FROM session_v2 WHERE id = ?',
            (session_id,),
        ).fetchone()
    except sqlite3.Error as e:
        logger.debug(f'_find_opencode_session [exception]: {e}')
        return None
    finally:
        connection.close()
    return _opencode_row_to_session(row) if row else None


def _opencode_turns(session_id: str) -> Tuple[List[Dict[str, Any]], bool]:
    """Completed turns of an OpenCode session, newest first, and whether one is still open.

    An assistant message is finished when its record carries `time.completed`; the text is the
    session's own text parts, joined in order. A turn in progress is the newest message being
    an assistant without a completion time, or a user message nothing has answered yet.
    """
    connection = _opencode_connect()
    if connection is None:
        return [], False
    try:
        rows = connection.execute(
            'SELECT id, type, data FROM session_message WHERE session_id = ? '
            'ORDER BY seq DESC LIMIT ?',
            (session_id, OPENCODE_TURN_MESSAGES),
        ).fetchall()
        if not rows:
            return [], False
        parts = connection.execute(
            "SELECT message_id, ordinal, data FROM session_part WHERE session_id = ? "
            "AND type = 'text' AND message_id IN "
            '(SELECT id FROM session_message WHERE session_id = ? ORDER BY seq DESC LIMIT ?) '
            'ORDER BY message_id, ordinal',
            (session_id, session_id, OPENCODE_TURN_MESSAGES),
        ).fetchall()
    except sqlite3.Error as e:
        logger.debug(f'_opencode_turns [exception]: {e}')
        return [], False
    finally:
        connection.close()

    texts: Dict[str, str] = {}
    for message_id, _ordinal, data in parts:
        try:
            text = (json.loads(data) or {}).get('text') or ''
        except ValueError:
            text = ''
        texts[message_id] = texts.get(message_id, '') + str(text)

    turns: List[Dict[str, Any]] = []
    is_working = False
    for message_id, kind, data in rows:  # newest first
        try:
            record = json.loads(data) if data else {}
        except ValueError:
            record = {}
        record = record if isinstance(record, dict) else {}

        if kind == 'user':
            # a prompt nothing has answered yet is a turn in progress - but only the newest
            # message can be that, and everything below has an answer above it
            if not turns and not is_working:
                is_working = True
            continue
        if kind != 'assistant':
            continue

        completed = ((record.get('time') or {}).get('completed'))
        if completed is None:
            if not turns and not is_working:
                is_working = True
            continue
        text = texts.get(message_id, '').strip()
        if text:
            turns.append({'text': text, 'written_at': float(completed) / 1000.0})
    return turns, is_working


# ------------------------------------------------------------------ shared

def list_sessions(agent: str, scope: str, cwd: str, limit: int = 20,
                  since_mtime: Optional[float] = None,
                  stats: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
    """`stats` collects what the listing itself knows and the returned list cannot show -
    at present only whether the scan stopped at a cap rather than at the end of the store."""
    if agent == config.AGENT_CLAUDE:
        return list_claude_sessions(scope, cwd, limit)
    if agent == config.AGENT_CODEX:
        return list_codex_sessions(scope, cwd, limit, since_mtime, stats=stats)
    if agent == config.AGENT_GROK:
        return list_grok_sessions(scope, cwd, limit, since_mtime)
    if agent == config.AGENT_COPILOT:
        from .copilot import list_copilot_sessions
        return list_copilot_sessions(scope, cwd, limit, since_mtime)
    if agent == config.AGENT_OPENCODE:
        return list_opencode_sessions(scope, cwd, limit, since_mtime)
    raise ValueError(f'unknown agent: {agent}')


# Every agent names a session with a uuid, in the file name and everywhere else the id appears.
# The id is spliced into a glob below, so what counts as one is decided by its shape rather than
# by whether a lookup happens to succeed: a `*` would otherwise match some other session's file
# and be answered with that session, reported to the caller as the one they named.
# OpenCode ids (`ses_...`) are a second shape, spliced into an API path instead of a glob, and
# carry none of the characters a glob or a path would read specially.
SESSION_ID_PATTERN = re.compile(
    r'[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}', re.IGNORECASE | re.ASCII)


def is_session_id(value: Any) -> bool:
    """Whether `value` is shaped like a session id: a uuid or an OpenCode `ses_...` id."""
    return (isinstance(value, str)
            and (SESSION_ID_PATTERN.fullmatch(value) is not None
                 or OPENCODE_SESSION_ID_PATTERN.fullmatch(value) is not None))


def is_inside(path: str, root: str) -> bool:
    """Whether a path really sits under a root once every link in it is resolved.

    A store entry is found by its name, and a name is not a location: a transcript in the
    store can be a symlink to a file outside it, and reading it would answer for a
    conversation the store does not hold, with whatever that file contains.
    """
    try:
        real_root = os.path.realpath(root)
        real_path = os.path.realpath(path)
    except OSError:
        return False
    return real_path == real_root or real_path.startswith(real_root.rstrip(os.sep) + os.sep)


def find_session(agent: str, session_id: str) -> Optional[Dict[str, Any]]:
    """Look up one session by id. Every store encodes the id in a file or folder name.

    Only something shaped like an id is looked up. Anything else - a conversation name, a
    wildcard, a path - is not an id and finds nothing here; naming a session is
    `find_session_by_name`'s job.
    """
    if agent not in config.AGENTS:
        raise ValueError(f'unknown agent: {agent}')
    if agent == config.AGENT_COPILOT:
        from .copilot import find_copilot_session
        return find_copilot_session(session_id)
    if agent == config.AGENT_OPENCODE:
        # before the lowercase below: an OpenCode id is case-sensitive, and it is looked up in
        # the database rather than through a glob
        return _find_opencode_session(session_id) if is_opencode_session_id(session_id) else None
    if not is_uuid_session_id(session_id):
        # the shape decides what is even looked up, and the four transcript agents name
        # sessions by uuid; an OpenCode `ses_...` is not one of theirs to find
        return None
    session_id = session_id.lower()

    if agent == config.AGENT_GROK:
        custom_names = _load_grok_custom_names()
        for path in glob.glob(config.GROK_SESSIONS_DIR + f'*/{session_id}/summary.json'):
            if not is_inside(path, config.GROK_SESSIONS_DIR):
                continue
            info = _parse_grok_session(path, custom_names)
            if info:
                return info
        return None

    if agent == config.AGENT_CLAUDE:
        for path in glob.glob(config.CLAUDE_PROJECTS_DIR + f'*/{session_id}.jsonl'):
            if not is_inside(path, config.CLAUDE_PROJECTS_DIR):
                continue
            info = _parse_claude_session(path)
            if info:
                return info
        return None

    paths = glob.glob(config.CODEX_SESSIONS_DIR + f'**/rollout-*-{session_id}.jsonl',
                      recursive=True)
    for path in sorted(paths, key=_safe_mtime, reverse=True):
        if not is_inside(path, config.CODEX_SESSIONS_DIR):
            continue
        info = _parse_codex_session(path)
        # The name of a rollout is not what makes it that session's: the record inside says
        # whose it is, and a file whose two disagree answers for a conversation nobody asked
        # about. Same mistake as reading an id out of a glob, one layer further in.
        if info and str(info.get('session_id', '')).lower() == session_id:
            info['title'] = _load_codex_thread_names().get(session_id, '')
            info['is_named'] = bool(info['title'])
            return info
    return None


# how many sessions a lookup by name will look through before it gives up on proving the
# name unique
TITLE_SEARCH_LIMIT = 500

# how many candidates an error spells out before it starts counting instead
DESCRIBED_SESSION_LIMIT = 5


def _normalised(value: Any) -> str:
    return ' '.join(str(value or '').split()).casefold()


def find_exact_title_matches(
        agent: str, name: str,
        limit: Optional[int] = None) -> Tuple[List[Dict[str, Any]], bool, int]:
    """Every session answering exactly to a name, whether the search saw all there are, and
    how many it actually looked at.

    The second value is the one that matters. A scan that stopped at its cap cannot say a
    name is unique - only that it did not meet a second holder before it ran out - and a
    caller told "found it" on that basis has been guessed at. The third is what the caller
    was really told about, which is not the cap it asked for: Codex stops at its own rollout
    bound, so a search asked for 500 can have looked at four.
    """
    wanted = _normalised(name)
    if not wanted:
        return [], True, 0

    cap = TITLE_SEARCH_LIMIT if limit is None else limit
    stats: Dict[str, Any] = {}
    seen = list_sessions(agent, SCOPE_ANY, os.getcwd(), limit=cap + 1, stats=stats)
    # Fewer sessions than the cap does not settle it on its own: the Codex scan stops after
    # CODEX_SCAN_LIMIT rollout files whatever the cap is, and a short list produced that way
    # is a scan that ran out, not a store that did.
    is_exhaustive = len(seen) <= cap and not stats.get('is_truncated')
    examined = seen[:cap]
    matches = [candidate for candidate in examined
               if _normalised(candidate.get('title')) == wanted]
    return sorted(matches, key=lambda s: -s['mtime']), is_exhaustive, len(examined)


def describe_sessions(sessions: List[Dict[str, Any]],
                      limit: int = DESCRIBED_SESSION_LIMIT) -> str:
    """One line per candidate: which session, when it was last used, and where its name
    came from.

    Whether the title was assigned or generated from a first message is the fastest way to
    tell a retired conversation from its replacement - the replacement was usually named on
    purpose - and a generated title is shared by every session that opened the same way,
    which is how a name comes to mean several conversations in the first place.

    Only the first few are spelled out. A name twenty conversations answer to is a name to
    stop using, not a list to read.
    """
    shown = '; '.join(
        f'{s["session_id"]} (last active {s.get("updated_at")}, {s.get("age_minutes")} min ago'
        f'{"" if s.get("is_active") else ", idle"}, '
        f'{"name assigned" if s.get("is_named") else "title generated from its first message"}'
        f', cwd={s.get("cwd") or "unknown"})'
        for s in sessions[:limit])
    if len(sessions) > limit:
        shown += f'; and {len(sessions) - limit} more'
    return shown


RENAME_ADVICE = ('If one of them is retired or replaced, renaming it - and leaving the name '
                 'to the conversation still in use - makes the name mean one conversation '
                 'again.')


class AmbiguousSessionName(LookupError):
    """More than one conversation answers to a name, so none of them can be delivered to.

    Carries the candidates rather than only the count: the caller's way out is to name one by
    id, and it can only do that if it is told which ones there are.
    """

    def __init__(self, agent: str, name: str, matches: List[Dict[str, Any]],
                 is_count_exact: bool = True) -> None:
        self.agent = agent
        self.name = name
        self.matches = matches
        self.is_count_exact = is_count_exact
        super().__init__(
            f'{"" if is_count_exact else "at least "}{len(matches)} {agent} sessions answer to '
            f'{name!r}, so it does not name one conversation: {describe_sessions(matches)}. '
            f'Address one of them by its id. {RENAME_ADVICE}')


class UnprovenSessionName(LookupError):
    """One session carries this name, out of the ones the scan got to.

    Kept apart from "no match" and from "several matches" because it is neither: the name may
    well identify exactly this conversation, and the search simply cannot say so. Delivering
    on it would be choosing the first match found under a cap, which is the same guess
    AmbiguousSessionName exists to refuse - only harder to notice, because from the outside it
    looks like an ordinary successful lookup.
    """

    def __init__(self, agent: str, name: str, match: Dict[str, Any], scanned: int) -> None:
        self.agent = agent
        self.name = name
        self.match = match
        self.scanned = scanned
        super().__init__(
            f'one {agent} session answering to {name!r} was found among the {scanned} '
            f'session(s) the search reached, but it stopped there, so nothing rules out '
            f'another one '
            f'further back: {describe_sessions([match])}. Its id addresses it exactly, whatever '
            f'else carries the name.')


def find_session_by_name(agent: str, name: str,
                         limit: Optional[int] = None) -> Optional[Dict[str, Any]]:
    """Look one session up by the title the user sees, not by its uuid.

    A conversation the human named answers to that name; one they did not falls back to a
    title made from its first message, which is a description and not something to be called
    by. Either way the match is exact, case- and whitespace-insensitive, and nothing else.

    Substring matching used to be allowed and it picked the wrong conversation: "koppa_studio"
    found a path quoted in a months-old session's opening prompt and resumed it headlessly,
    while the session actually named koppa_studio went unseen.

    A name the caller half-remembers must fail loudly. Guessing is how a message ends up in a
    conversation nobody is watching. A name several conversations answer to is the same
    problem wearing a better disguise: taking the most recently active one is a guess about
    which conversation the human meant, made at the moment the message is about to be written
    into it, and a retired session keeps its name until somebody changes it.
    """
    matches, is_exhaustive, examined = find_exact_title_matches(agent, name, limit=limit)
    if len(matches) > 1:
        raise AmbiguousSessionName(agent, name, matches, is_count_exact=is_exhaustive)
    if not matches:
        return None
    if not is_exhaustive:
        raise UnprovenSessionName(agent, name, matches[0], examined)

    best = matches[0]
    best['source'] = 'name'
    best['matched_name'] = name
    return best


def suggest_session_names(agent: str, name: str, limit: int = 500,
                          suggestions: int = 5) -> List[str]:
    """Titles that merely contain what was asked for - shown when nothing matched exactly.

    These are suggestions for a human to read, never something to deliver into.
    """
    wanted = ' '.join(name.split()).casefold()
    if not wanted:
        return []

    seen: List[str] = []
    for candidate in list_sessions(agent, SCOPE_ANY, os.getcwd(), limit=limit):
        title = str(candidate.get('title') or '').strip()
        if title and wanted in ' '.join(title.split()).casefold():
            seen.append(_shorten(title))
        if len(seen) >= suggestions:
            break
    return seen


# how much of a transcript's tail is read when recovering an answer from it
TAIL_BYTES = 2_000_000


def _reversed_records(path: str, limit_bytes: int) -> Iterator[str]:
    """Whole records from the end of a transcript, newest first, within `limit_bytes`.

    Reading backwards lets a caller stop as soon as it has what it wants. The chunk boundary
    is not a record boundary, so the leading fragment of each chunk is carried over and joined
    to the tail of the chunk before it; a record longer than a chunk simply accumulates across
    several. Only the final, incomplete-by-definition fragment at the start of the bound is
    dropped, and only once the bound is reached.

    The caller parses what it gets: a raw substring search would match a record that merely
    quotes the text, and message and tool content routinely does.
    """
    chunk_size = 65_536
    try:
        size = os.path.getsize(path)
        with open(path, 'rb') as f:
            position = size
            carry = b''
            while position > 0 and size - position < limit_bytes:
                step = min(chunk_size, position, limit_bytes - (size - position))
                position -= step
                f.seek(position)
                block = f.read(step) + carry
                lines = block.split(b'\n')
                carry = lines[0]
                for raw in reversed(lines[1:]):
                    text = raw.decode('utf-8', 'replace').strip()
                    if text:
                        yield text
            if position == 0 and carry.strip():
                yield carry.decode('utf-8', 'replace').strip()
    except OSError:
        return


def _tail_lines(path: str, limit_bytes: int = TAIL_BYTES) -> List[str]:
    """The end of a transcript. A rollout runs to thousands of lines; the answer is at the end."""
    try:
        size = os.path.getsize(path)
        with open(path, 'rb') as f:
            if size > limit_bytes:
                f.seek(size - limit_bytes)
                f.readline()  # the seek lands mid-line; drop the fragment
            data = f.read()
    except OSError:
        return []
    return data.decode('utf-8', errors='replace').splitlines()


def _entry_epoch(entry: Dict[str, Any]) -> Optional[float]:
    """Both agents stamp every transcript entry with an ISO 8601 instant."""
    raw = entry.get('timestamp')
    if not isinstance(raw, str):
        return None
    try:
        return datetime.datetime.fromisoformat(raw.replace('Z', '+00:00')).timestamp()
    except ValueError:
        return None


REQUEST_TOKEN_PATTERN = re.compile(r'\breq_\d+_[0-9a-f]{6}\b')


def request_token_in(text: str) -> Optional[str]:
    """The FIRST request id in a message. Use `request_tokens_in` to ask whether one is there."""
    match = REQUEST_TOKEN_PATTERN.search(text)
    return match.group(0) if match else None


def request_tokens_in(text: str) -> List[str]:
    """Every request id a message mentions.

    An answer often names more than one: agents quote the request they are answering, refer
    back to an earlier one, or paste a delivery id out of a status report. Comparing only the
    first meant an answer that mentioned an older request and then ended with the right token
    - exactly the shape the envelope asks for, the id on its own final line - was read as
    answering something else. Which request a message *answers* is `answered_request_tokens`.
    """
    return REQUEST_TOKEN_PATTERN.findall(text)


# the ids on a message's closing line: the request it answers, not every one it mentions
answered_request_tokens = panel.answered_request_tokens


def _parsed(lines: List[str]) -> Iterator[Dict[str, Any]]:
    """Transcript entries newest first; lines that are not JSON objects are skipped."""
    for line in reversed(lines):
        try:
            entry = json.loads(line)
        except Exception:
            continue
        if isinstance(entry, dict):
            yield entry


def _claude_turns(lines: List[str]) -> Tuple[List[Dict[str, Any]], bool]:
    """Completed turns in a Claude transcript tail, newest first, and whether one is still open.

    Every API response is stored as one entry per content block, all sharing a requestId and a
    stop_reason. `tool_use` means the model paused to run a tool and will speak again; anything
    else ends the turn. The text a model writes between tool calls is real narration - "reverting
    provenance now" - and it is exactly what reading "the last message" used to hand back as
    the answer.
    """
    turns: List[Dict[str, Any]] = []
    is_working = False
    is_newest_group = True
    group_id: Any = None
    group_texts: List[str] = []
    group_stop: Optional[str] = None
    group_at: Optional[float] = None

    def flush() -> None:
        nonlocal is_newest_group, is_working
        if group_id is None:
            return
        if group_stop == 'tool_use':
            if is_newest_group:
                is_working = True
        else:
            text = ' '.join(t for t in reversed(group_texts) if t).strip()
            turns.append({'text': text, 'written_at': group_at})
        is_newest_group = False

    saw_speech = False
    for entry in _parsed(lines):
        kind = entry.get('type')
        if kind not in ('user', 'assistant') or entry.get('isSidechain'):
            continue

        if kind == 'user':
            # A question the human just asked, still unanswered, is also a turn in progress.
            content = (entry.get('message') or {}).get('content')
            is_tool_result = isinstance(content, list) and any(
                isinstance(b, dict) and b.get('type') == 'tool_result' for b in content)
            if not saw_speech and not is_tool_result:
                is_working = True
            continue

        saw_speech = True
        message = entry.get('message') if isinstance(entry.get('message'), dict) else {}
        this_id = entry.get('requestId') or entry.get('uuid') or id(entry)
        if this_id != group_id:
            flush()
            group_id, group_texts, group_stop, group_at = this_id, [], message.get('stop_reason'), None
        group_texts.append(_extract_text(message))
        written = _entry_epoch(entry)
        if written is not None and (group_at is None or written > group_at):
            group_at = written
    flush()
    return turns, is_working


def _codex_turns(lines: List[str]) -> Tuple[List[Dict[str, Any]], bool]:
    """Completed turns in a Codex rollout tail, newest first, and whether one is still open.

    The rollout brackets every turn with `task_started` and `task_complete` events, and the
    completion carries `last_agent_message` - the app-server's own idea of the answer. The
    assistant messages in between are narration between tool calls, the same trap as Claude's.
    A rollout old enough to have no task events falls back to its last message.
    """
    turns: List[Dict[str, Any]] = []
    is_working = False
    saw_boundary = False
    unfinished_turn_id: Optional[str] = None
    latest_messages: List[Dict[str, Any]] = []

    for entry in _parsed(lines):
        payload = entry.get('payload') if isinstance(entry.get('payload'), dict) else {}
        kind = entry.get('type')

        if kind == 'event_msg':
            event = payload.get('type')
            if event == 'task_complete':
                saw_boundary = True
                text = str(payload.get('last_agent_message') or '').strip()
                turns.append({'text': text, 'written_at': _entry_epoch(entry)})
                unfinished_turn_id = None if text else payload.get('turn_id')
            elif event == 'task_started' and not turns:
                saw_boundary = True
                is_working = True
            elif (event == 'item_completed' and unfinished_turn_id
                  and payload.get('turn_id') == unfinished_turn_id):
                # a completion that named no message: take the turn's last spoken item
                item = payload.get('item') if isinstance(payload.get('item'), dict) else {}
                if item.get('type') == 'AgentMessage' and item.get('text'):
                    turns[-1]['text'] = str(item['text']).strip()
                    unfinished_turn_id = None
            continue

        if kind != 'response_item' or payload.get('role') != 'assistant':
            continue
        if payload.get('type') not in ('message', 'agent_message'):
            continue
        text = ' '.join(block.get('text', '') for block in (payload.get('content') or [])
                        if isinstance(block, dict)).strip()
        if text and not turns:
            latest_messages.append({'text': text, 'written_at': _entry_epoch(entry)})

    if not saw_boundary and latest_messages:
        turns = latest_messages[:1]
    return turns, is_working


# Grok writes every streamed chunk of a turn as its own line, so a long answer is thousands of
# lines and a tail sized for the other two holds little more than the turn just finished.
GROK_TAIL_BYTES = 8_000_000

GROK_TOOL_UPDATES = ('tool_call', 'tool_call_update')


def _grok_turns(lines: List[str]) -> Tuple[List[Dict[str, Any]], bool]:
    """Completed turns in a Grok updates.jsonl tail, newest first, and whether one is still open.

    The file is the ACP update stream: the prompt arrives as `user_message_chunk`, the model
    speaks in `agent_message_chunk`s, and `turn_completed` says the turn is over. The chunks
    between two tool calls are narration - "I'll run the tests" - and the answer is what is
    said after the last tool call, so the text is cut there, as `_claude_turns` does with a
    stop_reason of tool_use. A turn that never spoke after its tools falls back to everything
    it said, because nothing is better than a fragment but something is better than nothing.

    Read forwards, because a chunk means nothing until the turn it belongs to is known; the
    tail may begin inside a turn, and that turn is kept when its end is in view.
    """
    turns: List[Dict[str, Any]] = []
    turn: Optional[Dict[str, Any]] = None

    for line in lines:
        try:
            entry = json.loads(line)
        except Exception:
            continue
        params = entry.get('params') if isinstance(entry, dict) else None
        update = params.get('update') if isinstance(params, dict) else None
        if not isinstance(update, dict):
            continue

        kind = update.get('sessionUpdate')
        if kind == 'user_message_chunk':
            # a new prompt while one was open: the earlier turn never finished, and its
            # fragments are not an answer to anything
            turn = {'said': '', 'after_tools': ''}
        elif kind == 'agent_message_chunk':
            content = update.get('content')
            piece = content.get('text') if isinstance(content, dict) else None
            if isinstance(piece, str):
                turn = turn or {'said': '', 'after_tools': ''}
                turn['said'] += piece
                turn['after_tools'] += piece
        elif kind in GROK_TOOL_UPDATES:
            turn = turn or {'said': '', 'after_tools': ''}
            turn['after_tools'] = ''
        elif kind == 'turn_completed' and turn is not None:
            turns.append({'text': (turn['after_tools'] or turn['said']).strip(),
                          'written_at': _grok_entry_epoch(entry)})
            turn = None

    turns.reverse()
    return turns, turn is not None


def _grok_entry_epoch(entry: Dict[str, Any]) -> Optional[float]:
    """When Grok wrote an update: milliseconds where it says so, else the whole second.

    A whole second is the end of that second, not its start - read as its start, an answer
    written a moment after a request could sort before it, and be taken for one that was
    already there.
    """
    meta = (entry.get('params') or {}).get('_meta')
    millis = meta.get('agentTimestampMs') if isinstance(meta, dict) else None
    if isinstance(millis, (int, float)):
        return millis / 1000.0
    seconds = entry.get('timestamp')
    return float(seconds) + 0.999 if isinstance(seconds, (int, float)) else None


def _pick_answer(turns: List[Dict[str, Any]], after: Optional[float], token: Optional[str],
                 label: str) -> Tuple[Optional[Dict[str, Any]], Optional[Dict[str, Any]]]:
    """The turn that answers the request, and the one that merely came after it.

    A request carries a token and asks the peer to end its answer with it, so when there is a
    token an echo of it is the only thing that makes a turn this request's answer. Nothing
    else is evidence. A turn that finished after the message was delivered may be an answer to
    a question the human asked in the same session a minute later, or the peer's reply to
    somebody else entirely - both were written after the request, both look fresh, and neither
    answers it. That turn comes back as context, for a human reading the delivery report, and
    never as the answer.

    Without a token - a reply, which asks nothing and expects no answer - timing is all there
    is, and a turn written before the request still cannot be its answer.
    """
    spoken = [t for t in turns if t.get('text')]
    fresh = [t for t in spoken
             if after is None or (t['written_at'] is not None and t['written_at'] > after)]

    if token is not None:
        # the id on the closing line decides; one quoted in passing belongs to another request
        for turn in spoken:
            if token in panel.answered_request_tokens(turn['text']):
                return turn, None
        if fresh:
            echoed = sorted({e for t in fresh for e in panel.answered_request_tokens(t['text'])})
            logger.info(f'_pick_answer [unmatched]: {label} finished a turn after the request '
                        f'but it does not echo {token}'
                        + (f' (it answers {echoed})' if echoed else '')
                        + '; keeping it as context, not as the answer')
            return None, fresh[0]
        return None, None

    if not fresh:
        if spoken:
            logger.info(f'_pick_answer [stale]: {label} last finished a turn before the request '
                        'was delivered, so there is no answer to recover yet')
        return None, None
    return fresh[0], None


def codex_unpicked_up_message(session_id: str, after: float,
                              token: Optional[str]) -> Optional[float]:
    """When a Codex rollout shows this bridge's queued message recorded but never answered.

    A message `codex queue` admits is run by the daemon, or taken by a TUI, within moments
    of being recorded. A thread whose writer is neither - a `codex exec` the bridge did
    not start, an editor panel it has no shim for - never answers it, and what the rollout
    is left with (0.177.4 and 0.159.2 alike) is a turn built around the message that
    aborts with no answer after it:

        task_started / message(user, the bridge's token) / item_completed(UserMessage)
        / message(user) / turn_aborted

    Reading only the newest record misses that - `turn_aborted` is an event like the ones
    a taken message produces. So this reads the turn: walking newest-first, it returns the
    `turn_aborted` that closed a turn carrying the token-bearing user message with no
    answer content newer than it - no `task_complete`, no completed `AgentMessage` item,
    no assistant `response_item`. Nothing else settles it. An open turn looks exactly like
    the settled one until its first output is written, and a reasoning-heavy model on a
    slow provider can take past the grace to write it, so a turn that has not closed
    keeps the watch going to the deadline - the review measured a 120 s first output
    orphaned by the earlier probe at 61 s, with a failure text inviting the very re-send
    that would have run the request twice. A turn a human interrupts is the same state
    and ends the same way: an interrupted turn will not answer the message either.
    """
    if not token:
        return None
    session = find_session(config.AGENT_CODEX, session_id)
    path = (session or {}).get('path')
    if not path:
        return None

    settled_at: Optional[float] = None  # the turn_aborted, when one closed the turn
    for entry in _parsed(_tail_lines(path)):
        epoch = _entry_epoch(entry)
        if epoch is None or epoch <= after:
            return None  # nothing newer than the send: nothing was recorded at all
        payload = entry.get('payload') if isinstance(entry.get('payload'), dict) else {}
        item_type = payload.get('type')
        if entry.get('type') == 'event_msg':
            if item_type == 'task_complete':
                return None  # a turn finished after the send: it is the answer's business
            if item_type == 'item_completed':
                completed = payload.get('item') if isinstance(payload.get('item'), dict) else {}
                if completed.get('type') in ('agent_message', 'AgentMessage'):
                    return None  # answer content newer than the message
                continue  # a UserMessage completion, a tool result: the turn is moving
            if item_type == 'turn_aborted':
                settled_at = epoch
                continue
            continue  # task_started and the rest: keep walking to the message
        if payload.get('role') == 'assistant':
            return None  # narration or an answer newer than the message: it was taken
        if payload.get('role') == 'user':
            # the token is looked for in the serialised payload: a Codex user item carries
            # its text in `input_text` content blocks that _extract_text does not read,
            # and the token is plain ASCII that no escaping rearranges
            if token in json.dumps(payload):
                # only a closed turn settles it: an open one over the message looks the
                # same until its first output, and that output may take past the grace
                return settled_at
            continue
        # a record the probe does not read - a tool call, reasoning, a function output -
        # is still activity newer than the send, and only a turn that was never going to
        # answer the message leaves none
        return None
    return None


def peer_progress(agent: str, session_id: str, after: Optional[float] = None,
                  token: Optional[str] = None) -> Optional[Dict[str, Any]]:
    """What a session's transcript says about a request: the answer, or that it is still working.

    The bridge normally carries an answer back from the process it started. When that process
    dies first - the editor window reloaded, the machine slept - the answer is not gone, it is
    just unread: the peer already wrote it to disk. This reads it from there, so an answer is
    lost only when the peer never produced one.

    `after` is the instant the request was delivered, and without it this reads the peer's last
    answer whether or not it has anything to do with the question. That is not a hypothetical:
    the same paragraph, written nine minutes before the request existed, came back as the
    answer to two different questions. A message that predates its own question is not an
    answer, and saying nothing is the honest result.

    Only *finished* turns count. A peer mid-task also has a last message - a line about what it
    is doing next - and a delivery that timed out at 600s used to come back with that line as
    its answer. Here that peer is reported as working, and the answer is read once it ends.

    `unmatched_turn` is the other half of that honesty. When the request carried a token and
    the peer finished a turn without it, there *is* something to show a human reading the
    delivery report - it just is not the answer, and is reported under its own name so nothing
    downstream can mistake it for one.
    """
    if agent == config.AGENT_COPILOT:
        from .copilot import peer_progress as copilot_progress
        return copilot_progress(session_id, after=after, token=token)
    session = find_session(agent, session_id)
    if not session:
        return None

    if agent == config.AGENT_OPENCODE:
        turns, is_working = _opencode_turns(session_id)
    elif agent == config.AGENT_GROK:
        turns, is_working = _grok_turns(_tail_lines(session['path'], GROK_TAIL_BYTES))
    else:
        lines = _tail_lines(session['path'])
        turns, is_working = (_claude_turns(lines) if agent == config.AGENT_CLAUDE
                             else _codex_turns(lines))
    answer, unmatched = _pick_answer(turns, after, token, f'{agent} {session_id}')
    return {
        'answer': answer['text'] if answer else None,
        'answered_at': answer['written_at'] if answer else None,
        'unmatched_turn': unmatched['text'] if unmatched else None,
        'unmatched_turn_at': unmatched['written_at'] if unmatched else None,
        'is_working': is_working,
        'last_turn_finished_at': turns[0]['written_at'] if turns else None,
        # an OpenCode session has no transcript file of its own; its row's time_updated
        # says when it last moved, where the epoch would say nothing
        'transcript_mtime': (_safe_mtime(session.get('path')) if session.get('path')
                             else float(session.get('mtime') or 0.0)),
    }


def last_agent_message(agent: str, session_id: str,
                       after: Optional[float] = None,
                       token: Optional[str] = None) -> Optional[str]:
    """The answer a session's finished turn produced, or None while there is none to read."""
    progress = peer_progress(agent, session_id, after, token)
    return progress['answer'] if progress else None


def find_active_session(agent: str, scope: str, cwd: str,
                        exclude_ids: Optional[List[str]] = None,
                        use_pin: bool = True) -> Optional[Dict[str, Any]]:
    """Resolve the session the user is currently talking to.

    Order of preference:
      1. a pin recorded in the registry (sticky pins never expire)
      2. the most recently written transcript inside the active window

    `use_pin=False` skips step 1. A pin records where to *send*, so it must not answer a
    question about who the caller itself is - see uihook.find_own_session.
    """
    blocked = set(exclude_ids or [])

    pin = registry.get_pin(agent, cwd) if use_pin else None
    if pin and pin.get('session_id') not in blocked:
        pinned = find_session(agent, pin['session_id'])
        if pinned and (pin.get('is_sticky') or pinned['is_active']):
            pinned['source'] = 'pin'
            return pinned

    # candidates are ordered by directory closeness first, so an inactive exact-cwd session
    # must be skipped rather than ending the search on a fresher, more distant one
    active_since = time.time() - config.ACTIVE_WINDOW_MINUTES * 60
    for candidate in list_sessions(agent, scope, cwd, limit=50, since_mtime=active_since):
        if candidate['session_id'] in blocked or not candidate['is_active']:
            continue
        candidate['source'] = 'discovery'
        return candidate

    return None
