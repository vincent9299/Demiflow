"""Explicit deployment grants; independent of registry allow_runs."""
from __future__ import annotations

import copy
from dataclasses import asdict, dataclass
import math
import os
from pathlib import Path
from re import fullmatch

from demiflow.forge.runtime import session as _session_mod
from demiflow.forge.runtime.sandbox.model_channel import (
    capabilities as model_channel_capabilities,
    proxy_environment,
)
from demiflow.forge.runtime.sandbox.policy import default_private_read_paths
from demiflow.workbench.conversations.common import (
    integer,
    plain_path,
    read_file,
    reject,
    root_identity,
    safe_path,
    strict_json,
    text,
)

POLICY_BYTES = 1024 * 1024
_ALLOWED_EFFORTS = frozenset({'off', 'low', 'medium', 'high', 'xhigh', 'max'})


def execution_facts(mode, *, sandbox_backend=None):
    """Return OS sandbox implementation facts via `demiflow.forge.runtime.sandbox`."""
    if type(mode) is not str or mode not in {'trusted_local', 'restricted'}:
        reject('Unsupported development execution mode')
    if mode == 'trusted_local':
        return dict(
            available=True,
            filesystem_enforcement='unsupported',
            anti_tamper=False,
            reason='可信本地模式：使用宿主权限，无 OS 文件/进程隔离。应用范围检查不能阻止同 UID 工具越界或联网。',
        )
    from demiflow.forge.runtime.sandbox.backends import select_backend
    backend = select_backend(sandbox_backend)
    facts = backend.readiness()
    enforcement = (
        ('landlock_seccomp' if backend.name == 'linux_landlock' else facts['backend'])
        if facts['available'] else 'unverified'
    )
    return dict(
        available=facts['available'],
        filesystem_enforcement=enforcement,
        anti_tamper=facts['available'],
        reason=facts['reason'],
        backend=facts['backend'],
        implementation=facts['implementation'],
        host_identity=facts['identity_model'],
    )


@dataclass(frozen=True)
class Limits:
    active: int = 2
    sessions: int = 256
    turns: int = 128
    event_bytes: int = 65536
    events_per_turn: int = 20000
    output_bytes: int = 16 * 1024**2
    session_bytes: int = 64 * 1024**2
    project_bytes: int = 256 * 1024**2
    global_bytes: int = 512 * 1024**2
    database_bytes: int = 768 * 1024**2
    control_reserve: int = 16 * 1024**2
    provider_bytes: int = 256 * 1024**2
    private_total_bytes: int = 512 * 1024**2
    turn_seconds: int = 0
    review_seconds: int = 1800
    input_seconds: int = 600
    rss_bytes: int = 2 * 1024**3
    processes: int = 32
    frame_bytes: int = 1024**2
    stderr_bytes: int = 256 * 1024
    context_bytes: int = 128 * 1024
    context_total: int = 512 * 1024

    @classmethod
    def parse(cls, value):
        defaults = asdict(cls())
        if type(value) is not dict or value.keys() - defaults.keys():
            reject('Unknown development resource limit')
        ceilings = {
            **defaults,
            'context_bytes': 512 * 1024,
            'rss_bytes': 8 * 1024**3,
            'turn_seconds': 86400,
            'review_seconds': 3600,
        }
        for key, number in value.items():
            integer(number, 0 if key == 'turn_seconds' else 1, ceilings[key])
        result = cls(**value)
        if result.context_bytes > result.context_total:
            reject('Initial development context exceeds total context budget')
        if result.database_bytes < 128 * 1024:
            reject('Development database budget must cover at least 32 SQLite pages')
        if not result.output_bytes <= result.session_bytes <= result.project_bytes <= result.global_bytes:
            reject('Development byte budgets are inconsistent')
        return result


def turn_deadline(turn, limits):
    """Return Unix wall-clock deadline for a turn, or math.inf when turn_seconds == 0."""
    return (turn['created'] + limits.turn_seconds) if limits.turn_seconds > 0 else math.inf


class Deployment:
    def __init__(self, value):
        required = {'format', 'mode', 'state_root', 'projects', 'providers', 'host_budget'}
        if type(value) is not dict or not required <= value.keys() or value.keys() - required - {'limits', 'runtime_domain', 'direct_model'}:
            reject('Invalid development deployment fields')
        if value['format'] != 'demiflow_development_deployment_v1' or value['mode'] not in {'restricted', 'trusted_local'}:
            reject('Unsupported development deployment')
        if type(value.get('direct_model', False)) is not bool:
            reject('direct_model must be explicitly true or false')
        value = copy.deepcopy(value)
        self.value = value
        self.mode = value['mode']
        self.direct_model = bool(value.get('direct_model', False))
        self.limits = Limits.parse(value.get('limits', {}))
        self.state = Path(text(value['state_root'], 2048)).absolute()
        if self.state != self.state.resolve():
            reject('State path must not traverse symbolic links')
        self.projects, self.providers = value['projects'], value['providers']
        if type(self.projects) is not dict or not 1 <= len(self.projects) <= 128:
            reject('Configure 1..128 explicitly permitted projects')
        for _, project in self.projects.items():
            req_proj = {'root', 'kind', 'phase', 'writes', 'watch', 'sources', 'non_goals', 'authorization'}
            opt_proj = {'protected', 'python', 'dev_network', 'read_roots', 'dependency_lock'}
            if type(project) is not dict or not req_proj <= project.keys() or project.keys() - req_proj - opt_proj:
                reject('Invalid project development grant')
            if 'dev_network' in project and type(project['dev_network']) is not bool:
                reject('Configured project dev_network must be a boolean')
            if 'read_roots' in project:
                if type(project['read_roots']) not in (list, tuple) or len(project['read_roots']) > 32:
                    reject('Invalid project read_roots configuration')
                for raw_root in project['read_roots']:
                    p = Path(text(raw_root, 2048))
                    if not p.is_absolute() or '..' in p.parts or p == Path('/'):
                        reject('Configured project read_roots must be specific absolute paths')
            if 'dependency_lock' in project:
                if type(project['dependency_lock']) is not str or not fullmatch('[0-9a-f]{64}', project['dependency_lock']):
                    reject('Invalid legacy project dependency lock')
            if 'python' in project:
                py_val = project['python']
                if py_val != '':
                    py_path = Path(text(py_val, 2048))
                    if not py_path.is_absolute() or '..' in py_path.parts or not py_path.is_file() or not os.access(py_path, os.X_OK):
                        reject('Configured project python must be an executable absolute path')
            project['identity'] = root_identity(project['root'])
            root = Path(project['root'])
            if self.state == root or root in self.state.parents or self.state in root.parents:
                reject('Development state and project roots must be disjoint')
            if self.mode == 'restricted' and value.get('runtime_domain'):
                domain = Path(value['runtime_domain']).absolute()
                if (domain == root or domain in root.parents or root in domain.parents or
                        domain == self.state or domain in self.state.parents or self.state in domain.parents):
                    reject('Restricted runtime domain, private state and project roots must be disjoint')
            if project['kind'] not in {'platform', 'pipeline'}:
                reject('Explicit development kind required')
            if project['phase'] not in {'design', 'implementation'}:
                reject('Explicit development phase required')
            text(project['authorization'], 4096)
            for name in ('writes', 'watch', 'sources', 'non_goals'):
                if type(project[name]) is not list:
                    reject('Scope list must be a list')
            for goal in project['non_goals']:
                text(goal, 4096)
            if project['phase'] == 'design' and any(not p.endswith('.md') for p in project['writes']):
                reject('Design phase permits only explicitly scoped Markdown documents')
            for path in project['writes'] + project['watch'] + project['sources']:
                safe_path(root, path, missing=True)
            for path in project['writes']:
                parts = plain_path(path).split('/')
                if any(p.startswith('.') for p in parts) or parts[-1] in {'AGENTS.md', 'workspace.json', 'PIPELINE_SPEC.md'}:
                    reject('Control files require a separate development grant')
                if not any(path == w or path.startswith(w + '/') for w in project['watch']):
                    reject('Writable scope must be watched')
            protected = project.get('protected', [])
            if type(protected) is not list:
                reject('Protected source list must be a list')
            for name in protected:
                safe_path(root, name, missing=True)

        if type(self.providers) is not dict or not 1 <= len(self.providers) <= 8:
            reject('Configure at least one development provider')
        list_fn = getattr(_session_mod, 'list_session_agents', lambda: ())
        val_fn = getattr(_session_mod, 'validate_session_agent', None)
        registered_adapters = set(list_fn())
        for name, provider in self.providers.items():
            if type(name) is not str or not name or type(provider) is not dict:
                reject('Unsupported provider')
            if registered_adapters and name not in registered_adapters:
                reject('Unsupported provider: ' + name)
            req_prov = {'executable', 'version', 'model'}
            opt_prov = {'model_provider', 'base_url', 'credential_env', 'native_credentials', 'inherit_proxy', 'effort', 'node'}
            if not req_prov <= provider.keys() or provider.keys() - req_prov - opt_prov:
                reject('Invalid provider configuration')
            if type(provider.get('inherit_proxy', False)) is not bool:
                reject('Proxy inheritance must be explicitly true or false')
            path = Path(text(provider['executable'], 2048))
            if not path.is_absolute() or not path.is_file():
                reject('Provider executable must be an installed absolute path')
            text(provider['version'], 128)
            text(provider['model'], 128)
            if 'effort' in provider and provider['effort'] not in _ALLOWED_EFFORTS:
                reject('Unsupported reasoning effort')
            if provider.get('native_credentials'):
                if provider.get('credential_env'):
                    reject('Native credentials cannot be combined with credential_env')
                credential = Path(text(provider['native_credentials'], 2048))
                if not credential.is_absolute() or credential != credential.resolve(strict=True):
                    reject('Native credential reference must be a physical absolute path')
                info = credential.stat()
                if not credential.is_file() or info.st_mode & 0o077 or info.st_size > 65536:
                    reject('Native credential reference must be a private bounded file')
                for project in self.projects.values():
                    root = Path(project['root'])
                    if root == credential or root in credential.parents:
                        reject('Native credentials must be outside development projects')
            if name in registered_adapters and callable(val_fn):
                val_fn(name, provider)

        self._host_budget()
        self.runtime_partition = self.validate_runtime()

    def _host_budget(self):
        b = self.value['host_budget']
        expected = {
            'memory_bytes', 'run_memory_bytes', 'other_memory_bytes',
            'disk_bytes', 'run_disk_bytes', 'other_disk_bytes', 'device_path',
        }
        if type(b) is not dict or set(b) != expected:
            reject('A fixed run/chat/other host budget partition is required')
        for key in expected - {'device_path'}:
            integer(b[key], 0, 2**60)
        l = self.limits
        self.memory_reservation = l.active * (l.rss_bytes + 64 * 1024**2) + 64 * 1024**2
        self.disk_reservation = 2 * l.database_bytes + l.private_total_bytes + l.control_reserve + 4 * 1024**2
        if b['run_memory_bytes'] + b['other_memory_bytes'] + self.memory_reservation > b['memory_bytes']:
            reject('Combined run/development memory reservation exceeds host partition')
        if b['run_disk_bytes'] + b['other_disk_bytes'] + self.disk_reservation > b['disk_bytes']:
            reject('Combined run/development disk reservation exceeds host partition')
        if not Path(b['device_path']).exists():
            reject('Disk device accounting path must exist')

    @classmethod
    def load(cls, path):
        return cls(strict_json(read_file(path, POLICY_BYTES)))

    def validate_runtime(self, *, required=False, admit=False):
        domain = self.value.get('runtime_domain')
        if domain is None:
            if required:
                reject('Combined service requires an explicit runtime_domain and shared host partition')
            return None
        from demiflow.forge import host_partition
        path = Path(text(domain, 2048))
        if not path.is_absolute() or path != path.resolve():
            reject('Runtime domain must be a physical absolute path')
        partition = host_partition.load(path, host_partition.policy(path), required=True, admit=admit)
        configured = partition['value']
        device = partition['devices'][partition['development_device']]
        if str(self.state) != configured['development_state_root']:
            reject('Development state differs from the single fixed host partition owner')
        if (self.memory_reservation > configured['development_memory_bytes'] or
                self.disk_reservation > configured['development_disk_bytes']):
            reject('Development limits exceed the shared host reservation', 'resource_limit')
        expected = dict(
            memory_bytes=configured['memory_bytes'],
            run_memory_bytes=partition['run_memory_bytes'],
            other_memory_bytes=configured['other_memory_bytes'],
            disk_bytes=device['bytes'],
            run_disk_bytes=partition['run_disk_bytes'],
            other_disk_bytes=device['other_bytes'],
        )
        if any(self.value['host_budget'][k] != v for k, v in expected.items()):
            reject('Development host budget differs from actual runtime/history partition', 'conflict')
        if Path(self.value['host_budget']['device_path']).stat().st_dev != partition['development_device']:
            reject('Development host device differs from shared partition')
        return partition

    def private_paths(self, *paths):
        """Host-owned locations excluded from project source and dependency reads."""
        priv_fn = getattr(_session_mod, 'all_session_private_paths', None)
        agent_priv = tuple(priv_fn(self.providers)) if callable(priv_fn) else ()
        private = [
            self.state,
            *paths,
            *default_private_read_paths(),
            *agent_priv,
        ]
        if self.value.get('runtime_domain'):
            private.append(self.value['runtime_domain'])
        private.extend(
            config['native_credentials']
            for config in self.providers.values()
            if config.get('native_credentials')
        )
        return tuple(dict.fromkeys(Path(path).absolute() for path in private))

    def explicit_project(self, workspace, identity):
        project = self.projects.get(workspace)
        if project is not None and project['identity'] == identity:
            return project
        matches = [candidate for candidate in self.projects.values() if candidate['identity'] == identity]
        if len(matches) > 1:
            reject('项目存在多个开发范围，请保留原登记身份。', 'conflict')
        if not matches and any(candidate['root'] == identity['path'] for candidate in self.projects.values()):
            reject('Registered development root identity changed', 'conflict')
        return matches[0] if matches else None

    def project(self, workspace, root):
        project = self.projects.get(workspace)
        if project is None:
            reject('Development is not enabled for this project')
        if root_identity(root) != project['identity']:
            reject('Registered development root identity changed', 'conflict')
        return project

    def capabilities(self, workspace, root):
        try:
            self.project(workspace, root)
            permitted = True
        except ValueError:
            permitted = False
        execution = execution_facts(self.mode)
        list_fn = getattr(_session_mod, 'list_session_agents', lambda: ())
        caps_fn = getattr(_session_mod, 'session_agent_capabilities', None)
        registered_adapters = set(list_fn())

        def _cap_flag(caps_obj, attr: str, default: bool) -> bool:
            if caps_obj is None:
                return default
            if isinstance(caps_obj, dict):
                return bool(caps_obj.get(attr, default))
            return bool(getattr(caps_obj, attr, default))

        providers = []
        for name, config in self.providers.items():
            if self.direct_model:
                has_cred = bool(
                    config.get('native_credentials')
                    or (config.get('credential_env') and os.environ.get(config['credential_env']))
                    or config.get('base_url')
                )
                model = dict(available=has_cred, reason='' if has_cred else 'Direct model mode requires credentials or endpoint')
            else:
                model = model_channel_capabilities(name, config)
            ready = execution['available'] and (self.mode != 'restricted' or model['available'])
            reason = model['reason'] if self.mode == 'restricted' and not model['available'] else ''
            adapter_caps = caps_fn(name) if (name in registered_adapters and callable(caps_fn)) else None
            compaction = ('native' if _cap_flag(adapter_caps, 'supports_compact', True) else 'unsupported')
            input_req = ('supported' if _cap_flag(adapter_caps, 'supports_pre_tool_approval', False) else 'unsupported')
            replay_cap = ('supported' if _cap_flag(adapter_caps, 'supports_resume', False) else 'unsupported')
            providers.append(dict(
                id=name,
                version=config['version'],
                model=config['model'],
                available=permitted and ready,
                **({'effort': config['effort']} if 'effort' in config else {}),
                compaction=compaction,
                input_requests=input_req,
                history_replay=replay_cap,
                reason=reason,
            ))
        available = any(p['available'] for p in providers)
        return dict(
            format='demiflow_development_chat_v1',
            enabled=permitted,
            start=available,
            conversation_stats=True,
            multiple_conversations=True,
            history_replay_api=True,
            events_include_session=True,
            prewarm_api=True,
            direct_model=self.direct_model,
            notebook_cells=False,
            notebook_cli=False,
            mode=self.mode,
            filesystem_enforcement=execution['filesystem_enforcement'],
            reason=execution['reason'],
            providers=providers,
            limits=asdict(self.limits),
            host_partition=dict(
                self.value['host_budget'],
                development_memory_bytes=self.memory_reservation,
                development_disk_bytes=self.disk_reservation,
            ),
            guarantees=dict(
                resource_protection='bytes_and_counts_atomic; process_tree_RSS_and_disk_sampled',
                provider_internal_requests='root_turn_transport_max_64' if self.mode == 'restricted' else 'unknown',
                cost_cap='unsupported',
            ),
        )


__all__ = [
    'Deployment',
    'Limits',
    'POLICY_BYTES',
    'execution_facts',
    'proxy_environment',
    'turn_deadline',
]
