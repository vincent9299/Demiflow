"""A member of a known definition resolves to the definition that actually owns it.

`VALUE.member`, `function.attribute` and `Class.inherited` name a definition the checker already knows. The member
belongs to an outside object, to the language, or to another package definition; it is never an unknown export when
that can be proved from the source, and it stays unresolved when it cannot.
"""
import json

import pytest

from test_operator_static_gate import (repos, check, caller, gate, violations,
                                       AUTHORITY, COMMON, CONTRACT, OPERATOR)


def commit(repository, files):
    """Commit the files, or return the current commit when they are already its contents."""
    for name, source in files.items():
        path = repository.path / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(source)
    repository.git('add', '--all')
    if repository.git('status', '--porcelain'):
        repository.git('commit', '-q', '-m', 'fixed fixture')
    return repository.git('rev-parse', 'HEAD')


def run(repos, files, edges=(), **changes):
    candidate, policy, _, _, rules = repos
    fixed = commit(candidate, files)
    selected = {**rules, 'allowed_edges': [*rules['allowed_edges'], *edges], **changes}
    protected = commit(policy, {gate.POLICY_PATH: json.dumps(selected)})
    return check(repos, fixed, policy_commit=protected)


def exports(result):
    return [row['actual'] for row in violations(result, 'unresolved_export')]


@pytest.mark.parametrize('declaration,use', [
    ("import struct\nSAMPLE = struct.Struct('<Q')\n", "SAMPLE.size"),
    ("from contextvars import ContextVar\nSAMPLE = ContextVar('sample', default=None)\n", "SAMPLE.get()"),
    ("import re\nSAMPLE = re.compile('a+')\n", "SAMPLE.fullmatch('a')"),
    ("SAMPLE = {'a': 1}\n", "SAMPLE.get('a')"),
    ("SAMPLE = frozenset({'a'})\n", "SAMPLE.union(())"),
    ("SAMPLE = ('a', 'b')\n", "SAMPLE.index('a')"),
])
def test_member_of_a_value_built_outside_the_package_depends_on_the_value_only(repos, declaration, use):
    files = {CONTRACT: declaration + "class Narrow: pass\n",
             COMMON: "from .ports import SAMPLE\ndef read():\n    return " + use + "\n"}
    edge = [caller(COMMON, 'read'), 'demiflow.ports:SAMPLE']
    result = run(repos, files, edges=[[caller(COMMON), 'demiflow.ports:SAMPLE'], edge])
    assert result['status'] == 'passed', result
    # The value itself is still a dependency that needs its exact edge.
    denied = run(repos, files, edges=[[caller(COMMON), 'demiflow.ports:SAMPLE']])
    assert any(row['actual'] == 'demiflow.ports:SAMPLE' and row['caller'] == caller(COMMON, 'read')
               for row in violations(denied, 'edge_not_allowed')), denied


def test_class_level_literal_value_member_resolves_to_the_class_attribute(repos):
    files = {CONTRACT: "class Narrow:\n    table = {'a': 1}\n",
             COMMON: "from .ports import Narrow\ndef read():\n    return Narrow.table.get('a')\n"}
    result = run(repos, files, edges=[[caller(COMMON, 'read'), 'demiflow.ports:Narrow.table']])
    assert result['status'] == 'passed', result


@pytest.mark.parametrize('declaration', [
    "import struct\nSAMPLE = struct.Struct('<Q')\nSAMPLE = struct.Struct('<I')\n",          # bound twice
    "def make():\n    return object()\nSAMPLE = make()\n",                                     # built by a package function
    "import struct\ndef choose(flag):\n    return struct.Struct('<Q')\nSAMPLE = choose(True)\n",
    "SAMPLE = unknown_name()\n",                                                               # callable of unknown origin
    "import struct\nSAMPLE = struct.Struct('<Q') if True else None\n",                        # not a plain construction
])
def test_member_of_a_rebound_or_package_built_value_stays_unresolved(repos, declaration):
    files = {CONTRACT: declaration + "class Narrow: pass\n",
             COMMON: "from .ports import SAMPLE\ndef read():\n    return SAMPLE.size\n"}
    result = run(repos, files, edges=[[caller(COMMON), 'demiflow.ports:SAMPLE'],
                                      [caller(COMMON, 'read'), 'demiflow.ports:SAMPLE']])
    assert result['status'] == 'failed'
    assert 'demiflow.ports:SAMPLE.size' in exports(result) or violations(result, 'ambiguous_definition'), result


def test_member_of_an_instance_of_a_package_class_is_checked_as_that_class_member(repos):
    # A neutral module holding an authority instance must not turn its methods into a passive value.
    files = {AUTHORITY: "class RunJournal:\n    def record(self): pass\n",
             CONTRACT: "from .authority import RunJournal\nHANDLE = RunJournal()\nclass Narrow: pass\n",
             COMMON: "from .ports import HANDLE\ndef write():\n    return HANDLE.record()\n"}
    edges = [[caller(COMMON), 'demiflow.ports:HANDLE'], [caller(COMMON, 'write'), 'demiflow.ports:HANDLE']]
    result = run(repos, files, edges=edges)
    assert result['status'] == 'failed'
    assert not exports(result)
    assert any(row['actual'] == 'demiflow.authority:RunJournal.record' and row['caller'] == caller(COMMON, 'write')
               for row in result['violations']), result
    # With the real member allowed the dependency is the authority method, by name.
    allowed = run(repos, files, edges=[*edges, [caller(COMMON, 'write'), 'demiflow.authority:RunJournal.record']])
    assert not any(row['actual'] == 'demiflow.authority:RunJournal.record' and row['rule'] == 'edge_not_allowed'
                   for row in allowed['violations']), allowed


def test_operator_cannot_reach_authority_through_a_module_level_instance(repos):
    files = {AUTHORITY: "class RunJournal:\n    def record(self): pass\n",
             CONTRACT: "from .authority import RunJournal\nHANDLE = RunJournal()\nclass Narrow: pass\n",
             OPERATOR: "from .ports import HANDLE\nclass Nimbus:\n    def run(self):\n        return HANDLE.record()\n"}
    result = run(repos, files, edges=[[caller(OPERATOR), 'demiflow.ports:HANDLE'],
                                      [caller(OPERATOR, 'Nimbus.run'), 'demiflow.ports:HANDLE'],
                                      [caller(OPERATOR, 'Nimbus.run'), 'demiflow.authority:RunJournal.record']])
    assert any(row['actual'] == 'demiflow.authority:RunJournal.record'
               for row in violations(result, 'operator_authority')), result


BASE = "class Base:\n    @classmethod\n    def from_dict(cls, value):\n        return cls()\n"


def test_inherited_member_resolves_to_the_base_that_defines_it(repos):
    files = {CONTRACT: BASE + "class Narrow(Base): pass\n",
             COMMON: "from .ports import Narrow\ndef load():\n    return Narrow.from_dict({})\n"}
    missing = run(repos, files)
    assert not exports(missing)
    assert any(row['actual'] == 'demiflow.ports:Base.from_dict' and row['caller'] == caller(COMMON, 'load')
               for row in violations(missing, 'edge_not_allowed')), missing
    result = run(repos, files, edges=[[caller(CONTRACT), 'demiflow.ports:Base'],
                                      [caller(COMMON, 'load'), 'demiflow.ports:Base.from_dict']])
    assert result['status'] == 'passed', result['violations']


def test_inherited_member_is_followed_through_two_bases_and_across_modules(repos):
    files = {AUTHORITY: BASE + "class RunJournal: pass\n",
             CONTRACT: "from .authority import Base\nclass Middle(Base): pass\nclass Narrow(Middle): pass\n",
             COMMON: "from .ports import Narrow\ndef load():\n    return Narrow.from_dict({})\n"}
    result = run(repos, files, edges=[[caller(CONTRACT), 'demiflow.authority:Base']])
    assert not exports(result)
    # The real owner of the method is module 15, so the common caller needs that exact edge.
    assert any(row['actual'] == 'demiflow.authority:Base.from_dict' and row['caller'] == caller(COMMON, 'load')
               for row in result['violations']), result


@pytest.mark.parametrize('declaration', [
    "class Narrow: pass\n",                                                        # no base defines it
    BASE + "class Narrow(Base, metaclass=type): pass\n",                           # a metaclass may replace members
    BASE + "def wrap(cls):\n    return cls\n@wrap\nclass Narrow(Base): pass\n",    # unknown class decorator
    "class Narrow(unknown_base): pass\n",                                          # base of unknown origin
    BASE + "class Narrow(Base if True else object): pass\n",                       # base is not one reference
])
def test_member_not_proved_by_a_plain_base_chain_stays_unresolved(repos, declaration):
    files = {CONTRACT: declaration,
             COMMON: "from .ports import Narrow\ndef load():\n    return Narrow.from_dict({})\n"}
    result = run(repos, files, edges=[[caller(COMMON, 'load'), 'demiflow.ports:Base.from_dict']])
    assert 'demiflow.ports:Narrow.from_dict' in exports(result), result


def test_language_attributes_of_classes_and_functions_depend_on_the_definition(repos):
    files = {CONTRACT: "from dataclasses import dataclass\n@dataclass\nclass Narrow:\n    size: int = 0\ndef helper(): pass\n",
             COMMON: ("from .ports import Narrow, helper\n"
                      "def names():\n    return Narrow.__module__, Narrow.__qualname__, Narrow.__dataclass_fields__, helper.__code__\n")}
    result = run(repos, files, edges=[[caller(COMMON), 'demiflow.ports:helper'],
                                      [caller(COMMON, 'names'), 'demiflow.ports:Narrow'],
                                      [caller(COMMON, 'names'), 'demiflow.ports:helper']])
    assert result['status'] == 'passed', result
    # __dataclass_fields__ exists only on a dataclass; an arbitrary attribute never becomes a language one.
    plain = run(repos, {CONTRACT: "class Narrow: pass\n",
                        COMMON: "from .ports import Narrow\ndef names():\n    return Narrow.__dataclass_fields__, Narrow.anything\n"})
    assert set(exports(plain)) == {'demiflow.ports:Narrow.__dataclass_fields__', 'demiflow.ports:Narrow.anything'}


GROUP = "import click\n@click.group()\ndef main(): pass\n"


def test_attribute_of_a_function_decorated_outside_the_package_depends_on_the_function(repos):
    files = {CONTRACT: GROUP + "class Narrow: pass\n",
             COMMON: "from .ports import main\n@main.command('run')\ndef run(): pass\n"}
    result = run(repos, files, edges=[[caller(COMMON), 'demiflow.ports:main']])
    assert result['status'] == 'passed', result


def test_nested_command_groups_resolve_through_each_outside_decorated_function(repos):
    source = ("import click\n"
              "def register(root):\n"
              "    @root.group()\n"
              "    def tools(): pass\n"
              "    @tools.command('show')\n"
              "    def show(): pass\n")
    # `root` is a parameter: its origin is unknown, so `tools` is not proved to be an outside object.
    unknown = run(repos, {COMMON: source})
    assert 'demiflow.core:register.tools.command' in exports(unknown), unknown
    known = run(repos, {CONTRACT: GROUP + "class Narrow: pass\n",
                        COMMON: ("from .ports import main\n"
                                 "def register():\n"
                                 "    @main.group()\n"
                                 "    def tools(): pass\n"
                                 "    @tools.command('show')\n"
                                 "    def show(): pass\n")},
                edges=[[caller(COMMON), 'demiflow.ports:main'], [caller(COMMON, 'register'), 'demiflow.ports:main'],
                       [caller(COMMON, 'register'), 'demiflow.core:register.tools']])
    assert known['status'] == 'passed', known['violations']


@pytest.mark.parametrize('declaration', [
    "def main(): pass\n",                                                  # undecorated: an ordinary function has no such attribute
    "def wrap(fn):\n    return fn\n@wrap\ndef main(): pass\n",            # decorated by a package function
    "@unknown_decorator\ndef main(): pass\n",                             # decorator of unknown origin
    "import click\ndef wrap(fn):\n    return fn\n@wrap\n@click.group()\ndef main(): pass\n",   # one package decorator is enough
])
def test_attribute_of_a_function_not_proved_to_be_an_outside_object_stays_unresolved(repos, declaration):
    files = {CONTRACT: declaration + "class Narrow: pass\n",
             COMMON: "from .ports import main\n@main.command('run')\ndef run(): pass\n"}
    result = run(repos, files, edges=[[caller(COMMON), 'demiflow.ports:main']])
    assert 'demiflow.ports:main.command' in exports(result), result


def test_existing_denials_are_unchanged_by_member_resolution(repos):
    # A domain class reached as a member of a value is still a domain dependency of the common caller.
    files = {CONTRACT: "from .feature import Nimbus\nHANDLE = Nimbus()\nclass Narrow: pass\n",
             OPERATOR: "class Nimbus:\n    def run(self): pass\n",
             COMMON: "from .ports import HANDLE\ndef call():\n    return HANDLE.run()\n"}
    result = run(repos, files, edges=[[caller(COMMON), 'demiflow.ports:HANDLE'], [caller(COMMON, 'call'), 'demiflow.ports:HANDLE'],
                                      [caller(COMMON, 'call'), 'demiflow.feature:Nimbus.run']])
    assert any(row['actual'] == 'demiflow.feature:Nimbus.run'
               for row in violations(result, 'common_domain_dependency')), result


NAMESPACE = "from types import SimpleNamespace\nSAMPLE = SimpleNamespace()\nclass Narrow: pass\n"
RELAY = "from .feature import Nimbus as FarSide\n"   # the fixture's own content of this module
USE = "from .ports import SAMPLE\ndef call():\n    return SAMPLE.run()\n"
EDGES = [[caller(COMMON), 'demiflow.ports:SAMPLE'], [caller(COMMON, 'call'), 'demiflow.ports:SAMPLE']]


def test_untouched_outside_value_is_passive_as_the_control_for_the_store_cases(repos):
    assert run(repos, {CONTRACT: NAMESPACE, COMMON: USE}, edges=EDGES)['status'] == 'passed'


@pytest.mark.parametrize('where,store', [
    (CONTRACT, "from .feature import Nimbus\nSAMPLE.run = Nimbus\n"),                 # in the defining module
    ('demiflow/relay_first.py', "from .ports import SAMPLE\nfrom .feature import Nimbus\nSAMPLE.run = Nimbus\n"),
    ('demiflow/relay_first.py', "from .ports import SAMPLE as renamed\nfrom .feature import Nimbus\nsetattr(renamed, 'run', Nimbus)\n"),
    ('demiflow/relay_first.py', "from . import ports\nfrom .feature import Nimbus\nports.SAMPLE.run = Nimbus\n"),
    ('demiflow/relay_first.py', "from .ports import SAMPLE\ndef install(value):\n    SAMPLE.run = value\n"),
    ('demiflow/relay_first.py', "from .ports import SAMPLE\nSAMPLE.table['run'] = print\ndel SAMPLE.old\n"),
])
def test_a_store_into_the_value_anywhere_in_the_package_removes_the_proof(repos, where, store):
    # Otherwise a package definition installed on the value would be called as if it were outside code.
    files = {CONTRACT: NAMESPACE, COMMON: USE, 'demiflow/relay_first.py': RELAY}
    files[where] = files[where] + store
    result = run(repos, files, edges=EDGES)
    assert 'demiflow.ports:SAMPLE.run' in exports(result), result['violations']


def test_item_store_into_a_literal_table_removes_the_proof_for_its_members(repos):
    files = {CONTRACT: "TABLE = {}\nclass Narrow: pass\n",
             'demiflow/relay_first.py': RELAY + "from .ports import TABLE\nfrom .feature import Nimbus\nTABLE['run'] = Nimbus\n",
             COMMON: "from .ports import TABLE\ndef read():\n    return TABLE.get('run')\n"}
    edges = [[caller(COMMON), 'demiflow.ports:TABLE'], [caller(COMMON, 'read'), 'demiflow.ports:TABLE']]
    assert 'demiflow.ports:TABLE.get' in exports(run(repos, files, edges=edges))
    files['demiflow/relay_first.py'] = RELAY + "from .ports import TABLE\n"
    assert not exports(run(repos, files, edges=edges))


# ---- review of the first version: an outside object can expose what it was given ------------------------------

@pytest.mark.parametrize('declaration,use', [
    ("from types import SimpleNamespace\nfrom .feature import Nimbus\nSAMPLE = SimpleNamespace(run=Nimbus)\n", "SAMPLE.run"),
    ("from functools import partial\nfrom .feature import Nimbus\nSAMPLE = partial(Nimbus)\n", "SAMPLE.func"),
    ("from functools import partial\nfrom .feature import Nimbus\nSAMPLE = partial(print, Nimbus)\n", "SAMPLE.args"),
    ("from types import SimpleNamespace\nfrom .feature import Nimbus\nSAMPLE = SimpleNamespace(**{'run': Nimbus})\n", "SAMPLE.run"),
    ("from types import SimpleNamespace\nfrom .feature import Nimbus\nITEMS = [Nimbus]\nSAMPLE = SimpleNamespace(*ITEMS)\n", "SAMPLE.run"),
    ("from types import SimpleNamespace\nfrom .feature import Nimbus\nSAMPLE = SimpleNamespace(table={'run': Nimbus})\n", "SAMPLE.table"),
    ("from .feature import Nimbus\nSAMPLE = dict(run=Nimbus)\n", "SAMPLE.run"),
])
def test_outside_constructor_given_a_package_object_proves_nothing_about_its_members(repos, declaration, use):
    files = {CONTRACT: declaration + "class Narrow: pass\n",
             COMMON: "from .ports import SAMPLE\ndef call():\n    return " + use + "()\n"}
    result = run(repos, files, edges=[[caller(COMMON), 'demiflow.ports:SAMPLE'], [caller(COMMON, 'call'), 'demiflow.ports:SAMPLE'],
                                      [caller(CONTRACT), 'demiflow.feature:Nimbus']])
    assert 'demiflow.ports:' + use in exports(result), result['violations']


def test_outside_decorator_given_a_package_object_proves_nothing_about_the_function(repos):
    files = {CONTRACT: "import click\nfrom .feature import Nimbus\n@click.group(cls=Nimbus)\ndef main(): pass\nclass Narrow: pass\n",
             COMMON: "from .ports import main\n@main.command('run')\ndef run(): pass\n"}
    result = run(repos, files, edges=[[caller(COMMON), 'demiflow.ports:main'], [caller(CONTRACT), 'demiflow.feature:Nimbus']])
    assert 'demiflow.ports:main.command' in exports(result), result['violations']
    plain = {**files, CONTRACT: "import click\n@click.group(name='main', chain=True)\ndef main(): pass\nclass Narrow: pass\n"}
    assert run(repos, plain, edges=[[caller(COMMON), 'demiflow.ports:main']])['status'] == 'passed'


def test_package_class_instance_built_from_arguments_is_still_checked_as_that_class(repos):
    files = {AUTHORITY: "class RunJournal:\n    def __init__(self, path): pass\n    def record(self): pass\n",
             CONTRACT: "from .authority import RunJournal\nPATH = 'journal'\nHANDLE = RunJournal(PATH)\nclass Narrow: pass\n",
             COMMON: "from .ports import HANDLE\ndef write():\n    return HANDLE.record()\n"}
    result = run(repos, files, edges=[[caller(COMMON), 'demiflow.ports:HANDLE'], [caller(COMMON, 'write'), 'demiflow.ports:HANDLE']])
    assert not exports(result)
    assert any(row['actual'] == 'demiflow.authority:RunJournal.record' for row in result['violations']), result['violations']


TWO = ("class Left:\n    @classmethod\n    def from_dict(cls, value): return cls()\n"
       "class Right:\n    @classmethod\n    def from_dict(cls, value): return cls()\n")


@pytest.mark.parametrize('declaration', [
    TWO + "class Narrow(Left, Right): pass\n",                 # the owner depends on the resolution order
    TWO + "class Narrow(Right, Left): pass\n",
    TWO + "class Middle(Left, Right): pass\nclass Narrow(Middle): pass\n",   # several bases one level up
    TWO + "class Narrow(Left, ValueError): pass\n",            # an outside base beside a package base
])
def test_member_inherited_through_several_bases_stays_unresolved(repos, declaration):
    files = {CONTRACT: declaration,
             COMMON: "from .ports import Narrow\ndef load():\n    return Narrow.from_dict({})\n"}
    result = run(repos, files, edges=[[caller(COMMON, 'load'), 'demiflow.ports:Left.from_dict'],
                                      [caller(COMMON, 'load'), 'demiflow.ports:Right.from_dict']])
    assert 'demiflow.ports:Narrow.from_dict' in exports(result), result['violations']


def test_single_base_chain_resolves_to_the_nearest_definer(repos):
    files = {CONTRACT: (BASE + "class Middle(Base):\n    @classmethod\n    def from_dict(cls, value): return cls()\n"
                        "class Narrow(Middle): pass\n"),
             COMMON: "from .ports import Narrow\ndef load():\n    return Narrow.from_dict({})\n"}
    edges = [[caller(CONTRACT), 'demiflow.ports:Base'], [caller(CONTRACT), 'demiflow.ports:Middle']]
    far = run(repos, files, edges=[*edges, [caller(COMMON, 'load'), 'demiflow.ports:Base.from_dict']])
    assert any(row['actual'] == 'demiflow.ports:Middle.from_dict' and row['rule'] == 'edge_not_allowed'
               for row in far['violations']), far['violations']
    near = run(repos, files, edges=[*edges, [caller(COMMON, 'load'), 'demiflow.ports:Middle.from_dict']])
    assert near['status'] == 'passed', near['violations']


def test_language_attributes_do_not_need_a_resolution_order(repos):
    files = {CONTRACT: TWO + "class Narrow(Left, ValueError): pass\n",
             COMMON: "from .ports import Narrow\ndef names():\n    return Narrow.__module__, Narrow.__qualname__\n"}
    result = run(repos, files, edges=[[caller(CONTRACT), 'demiflow.ports:Left'], [caller(COMMON, 'names'), 'demiflow.ports:Narrow']])
    assert result['status'] == 'passed', result['violations']
