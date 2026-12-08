"""What an independent reviewer ran: the commands its tools executed, and which of them run code.

The review is static: it reads the candidate and runs nothing. Its sandbox has no project environment, but its shell
can still start an interpreter, so the rule needs a record that can be checked. Every command the reviewer's tools run
(the ``rawInput.command`` or ``command`` of a normalized tool event) is kept with the review, within bounds, and the
commands that start an interpreter, a test runner, a package or build tool, or a script are named as code runs. The
read-only ``demiflow forge context`` and ``demiflow forge input`` queries the review is told to use are not code runs.
"""
from __future__ import annotations

from pathlib import PurePosixPath
import re
import shlex
from typing import Any, Mapping

from demiflow.forge.runtime.env import redact_dependency_urls

KEPT_COMMANDS = 100
KEPT_CODE_RUNS = 20
COMMAND_TEXT = 200
_SEEN_LIMIT = 8192
_TOOL_EVENTS = frozenset({'tool.started', 'tool.completed', 'item.updated'})
# Programs that run code: interpreters, test runners, package and build tools, launchers.
_RUNNERS = frozenset({
    'pytest', 'py.test', 'ipython', 'jupyter', 'pipx', 'uv', 'uvx', 'poetry', 'pdm', 'hatch', 'conda', 'mamba',
    'micromamba', 'tox', 'nox', 'node', 'nodejs', 'npm', 'npx', 'pnpm', 'yarn', 'deno', 'bun', 'ruby', 'perl',
    'php', 'java', 'javac', 'go', 'cargo', 'rustc', 'make', 'cmake', 'ninja', 'gcc', 'g++', 'cc', 'clang', 'Rscript',
    'julia', 'lua', 'torchrun', 'accelerate', 'deepspeed',
})
_VERSIONED = re.compile(r'(python|pypy|pip)\d*(\.\d+)*[mw]?')
_SHELLS = frozenset({'bash', 'sh', 'zsh', 'dash', 'ksh', 'fish'})
# Commands that start the command after them; the options listed here take a separate value.
_WRAPPERS = {
    'env': {'-u', '-C', '-S'}, 'command': set(), 'exec': set(), 'time': set(), 'nice': {'-n'}, 'nohup': set(),
    'stdbuf': set(), 'timeout': {'-s', '-k'}, 'xargs': {'-I', '-n', '-P', '-L', '-d', '-E', '-s', '-a'},
    'sudo': {'-u', '-g'}, 'doas': {'-u'},
}
_QUERIES = (['forge', 'context'], ['forge', 'input'])
_SCRIPT_SUFFIXES = ('.py', '.sh', '.bash', '.js', '.mjs', '.cjs', '.ts', '.rb', '.pl', '.php', '.R', '.jl', '.lua')


def tool_command(kind: str, payload: Any) -> str | None:
    """The shell command one provider tool event carries, on one line, or None."""
    if kind not in _TOOL_EVENTS or not isinstance(payload, Mapping):
        return None
    raw = payload.get('rawInput')
    value = raw.get('command') if isinstance(raw, Mapping) else None
    if value is None:
        value = payload.get('command')
    if isinstance(value, (list, tuple)):
        value = ' '.join(str(part) for part in value)
    if not isinstance(value, str):
        return None
    return ' '.join(value.split()) or None


def _simple_commands(command: str):
    """The word lists of the simple commands in a shell command line (pipelines, lists, subshells)."""
    try:
        lexer = shlex.shlex(command, posix=True, punctuation_chars=True)
        lexer.whitespace_split = True
        tokens = list(lexer)
    except ValueError:  # unbalanced quotes: fall back to words
        tokens = command.split()
    words: list[str] = []
    for token in tokens:
        if token and set(token) <= set('|&;()'):
            if words:
                yield words
            words = []
        elif token.startswith('$(') or token.startswith('`'):
            if words:
                yield words
            words = [token.lstrip('$(`')] if token.lstrip('$(`') else []
        else:
            words.append(token.rstrip('`'))
    if words:
        yield words


def _program(words: list[str]) -> tuple[str | None, list[str]]:
    """The program a simple command starts, past variable assignments and wrapper commands, with its arguments."""
    index = 0
    while index < len(words):
        word = words[index]
        name, _, _ = word.partition('=')
        if '=' in word and name.isidentifier():
            index += 1
            continue
        wrapper = PurePosixPath(word).name
        if wrapper in _WRAPPERS:
            index += 1
            while index < len(words) and words[index].startswith('-') and words[index] != '-':
                index += 2 if words[index] in _WRAPPERS[wrapper] else 1
            if wrapper == 'timeout' and index < len(words) and words[index][:1].isdigit():
                index += 1
            continue
        return word, words[index + 1:]
    return None, []


def _runs_code(words: list[str], depth: int) -> bool:
    program, args = _program(words)
    if program is None:
        return False
    name = PurePosixPath(program).name
    if name in _SHELLS:
        for position, arg in enumerate(args):
            if arg.startswith('-') and not arg.startswith('--') and 'c' in arg[1:]:
                return position + 1 < len(args) and depth < 4 and runs_code(args[position + 1], depth + 1)
            if not arg.startswith('-'):
                return True  # a script file
        return False
    if name in ('source', '.'):
        return bool(args)
    if name == 'demiflow':
        return args[:2] not in _QUERIES
    if name in _RUNNERS or _VERSIONED.fullmatch(name):
        return True
    if name == 'find':
        for position, arg in enumerate(args):
            if arg in ('-exec', '-execdir', '-ok', '-okdir') and position + 1 < len(args):
                return depth < 4 and _runs_code(args[position + 1:], depth + 1)
        return False
    # A file run directly: a script, or a program given by a relative path (./run, tools/check).
    return program.endswith(_SCRIPT_SUFFIXES) or ('/' in program and not program.startswith('/'))


def runs_code(command: str, depth: int = 0) -> bool:
    """Whether a shell command starts an interpreter, a test runner, a package or build tool, or a script."""
    return any(_runs_code(words, depth) for words in _simple_commands(command))


class ReviewActivity:
    """The distinct commands of a review's tool calls, in order and within bounds, and the code runs among them."""

    def __init__(self) -> None:
        self.total = 0
        self.commands: list[str] = []
        self.code_runs = 0
        self.runs_code: list[str] = []
        self._seen: set[tuple[str, str]] = set()

    def _add(self, command: str) -> None:
        command = redact_dependency_urls(command)
        self.total += 1
        if len(self.commands) < KEPT_COMMANDS:
            self.commands.append(command[:COMMAND_TEXT])
        if runs_code(command):
            self.code_runs += 1
            if len(self.runs_code) < KEPT_CODE_RUNS:
                self.runs_code.append(command[:COMMAND_TEXT])

    def observe(self, kind: str, payload: Any) -> None:
        """Record the command of one provider event once (a tool reports start, updates and completion)."""
        command = tool_command(kind, payload)
        if command is None:
            return
        key = (str(payload.get('id') or ''), command)
        if key in self._seen:
            return
        if len(self._seen) >= _SEEN_LIMIT:
            self._seen.clear()
        self._seen.add(key)
        self._add(command)

    def merge(self, summary: Any) -> None:
        """Add the ``summary()`` of another review call (a reviewer callback reports one with its result)."""
        if not isinstance(summary, Mapping):
            return
        commands = [c for c in summary.get('commands') or () if isinstance(c, str)][:KEPT_COMMANDS]
        runs = [c for c in summary.get('runs_code') or () if isinstance(c, str)][:KEPT_CODE_RUNS]
        total, code_runs = summary.get('total'), summary.get('code_runs')
        self.total += total if type(total) is int and total >= len(commands) else len(commands)
        self.code_runs += code_runs if type(code_runs) is int and code_runs >= len(runs) else len(runs)
        self.commands.extend(c[:COMMAND_TEXT] for c in commands[:KEPT_COMMANDS - len(self.commands)])
        self.runs_code.extend(c[:COMMAND_TEXT] for c in runs[:KEPT_CODE_RUNS - len(self.runs_code)])

    def summary(self) -> dict[str, Any]:
        """``total`` commands, the first ``commands``, and ``code_runs`` with the first of them in ``runs_code``."""
        return dict(total=self.total, commands=list(self.commands), code_runs=self.code_runs,
                    runs_code=list(self.runs_code))


def code_run_diagnostic(summary: Mapping[str, Any]) -> dict[str, str] | None:
    """A review diagnostic naming the code the reviewer ran, or None when it ran none."""
    runs, count = list(summary.get('runs_code') or ()), int(summary.get('code_runs') or 0)
    if not count:
        return None
    shown = '；'.join(f'`{command[:120]}`' for command in runs[:3])
    more = f' 等 {count} 条' if count > min(3, len(runs)) else ''
    return dict(code='static_review',
                detail=f'评审执行了会运行代码的命令（静态评审不应运行代码）：{shown}{more}')


__all__ = ['ReviewActivity', 'code_run_diagnostic', 'runs_code', 'tool_command']
