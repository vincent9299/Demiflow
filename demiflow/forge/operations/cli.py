"""Explicit host commands shared by both managed execution kinds."""
from pathlib import Path

import click

from demiflow.forge.operations import supervision
from demiflow.forge.workflows.projects import LocalHost


def register(forge, output):
    for kind in ('run', 'workflow'):
        _register(forge.commands[kind], kind, output)


def _register(group, kind, output):
    path = click.Path(path_type=Path, file_okay=False)
    root_arg = (click.argument('root', type=path) if kind == 'run'
                else click.option('--root', required=True, type=path))
    target_arg = click.argument('target')
    attempt_arg = click.option('--attempt', required=True, type=click.IntRange(1, 32))
    pretty = click.option('--json', 'as_json', is_flag=True)

    @group.command('delegate')
    @root_arg
    @target_arg
    @attempt_arg
    @click.option('--expected', required=True, help='Digest of this sealed execution.')
    @click.option('--expires-in', required=True, type=click.IntRange(1, 86400))
    @click.option('--max-resumes', required=True, type=click.IntRange(0, 3))
    @click.option('--reconcile', is_flag=True, help='Also permit reconciliation of this execution.')
    @click.option('--python', 'pythons', multiple=True, help='Project Python, ALIAS=PATH for workflows.')
    @pretty
    def delegate(root, target, attempt, expected, expires_in, max_resumes, reconcile, pythons, as_json):
        def perform():
            if kind == 'run' and len(pythons) > 1:
                raise ValueError('One project Python is allowed')
            mapping = (dict(value.split('=', 1) for value in pythons) if kind == 'workflow'
                       else {'self': pythons[0]} if pythons else {})
            return supervision.delegate(root, kind, target, host=LocalHost(mapping), expected_attempt=attempt,
                                        expected=expected, expires_in=expires_in,
                                        max_resumes=max_resumes, reconcile=reconcile)
        output(root, as_json, perform)

    @group.command('delegation')
    @root_arg
    @target_arg
    @pretty
    def delegation(root, target, as_json):
        output(root, as_json, lambda: supervision.view(root, kind, target, host=LocalHost()))

    @group.command('revoke')
    @root_arg
    @target_arg
    @attempt_arg
    @click.option('--grant-id', required=True)
    @pretty
    def revoke(root, target, attempt, grant_id, as_json):
        output(root, as_json, lambda: supervision.revoke(root, kind, target, host=LocalHost(),
                                                         expected_attempt=attempt, grant_id=grant_id))

    @group.command('diagnose')
    @root_arg
    @target_arg
    @attempt_arg
    @click.option('--model-config', type=click.Path(path_type=Path, dir_okay=False),
                  help='Opt into a single isolated Agent turn using this trusted host configuration.')
    @pretty
    def diagnose(root, target, attempt, model_config, as_json):
        from demiflow.forge.io import read_json
        from demiflow.forge.operations.diagnosis import diagnose as inspect
        output(root, as_json, lambda: inspect(root, kind, target, host=LocalHost(), attempt=attempt,
            model_config=read_json(model_config, maximum=262144) if model_config else None))
