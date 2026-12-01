"""Checkboxes in Workbench dialogs keep their own size, so each permission row reads left to right.

A dialog stretches its text inputs to the full row; a checkbox stretched the same way pushed the text beside it into
a column one character wide (project settings and the register-project grant, since 2026-11-25).
"""
import json

from playwright.sync_api import expect

from test_forge_markdown_reading import browser  # noqa: F401  (fixture)
from test_forge_public_api import service

ROW_FACTS = '''row => {
  const box = row.querySelector('input[type=checkbox]').getBoundingClientRect();
  const text = row.querySelector(':scope > span').getBoundingClientRect();
  const title = row.querySelector('.project-permission-title');
  return {checkbox: box.width, text_width: text.width, text_after_box: text.left >= box.right,
          title_height: title ? title.getBoundingClientRect().height : 0, row_width: row.getBoundingClientRect().width};
}'''


def _assert_reads_left_to_right(row, *, wraps=False):
    facts = row.evaluate(ROW_FACTS)
    assert facts['checkbox'] <= 24, facts  # the checkbox keeps its own size
    assert facts['text_after_box'] and facts['text_width'] >= 150, facts  # squeezed, it was one character wide
    assert facts['title_height'] <= 24, facts  # the permission title stays on one line
    if wraps:  # a sentence longer than the row wraps across the room beside the checkbox
        assert facts['text_width'] >= facts['row_width'] * 0.6, facts
    return facts


def test_dialog_checkboxes_keep_their_size_and_text_inputs_still_fill_the_row(browser, monkeypatch, tmp_path):
    from demiflow.workbench.projects import registry as console

    monkeypatch.setenv('DEMIFLOW_FORGE_DOMAIN', str(tmp_path / 'domain'))
    registry_path = tmp_path / 'console.json'
    registry_path.write_text(json.dumps(dict(format=console.FORMAT_V3, projects={})))
    with service(None, registry=registry_path, enable_runs=True, enable_config_write=True) as app:
        context = browser.new_context(viewport=dict(width=1440, height=1000))
        page = context.new_page()
        page.set_default_timeout(30000)
        errors = []
        page.on('pageerror', lambda err: errors.append(str(err)))
        try:
            page.goto(app.origin + '/#token=' + app.token)
            page.get_by_role('button', name='注册已有项目', exact=True).click()
            register = page.get_by_role('dialog')
            _assert_reads_left_to_right(register.locator('.project-register-grant'), wraps=True)
            root_input = register.get_by_label('项目目录', exact=True)
            assert root_input.bounding_box()['width'] >= 400  # text inputs still fill the dialog row
            register.get_by_role('button', name='取消', exact=True).click()

            page.get_by_role('button', name='新建项目', exact=True).first.click()
            create = page.get_by_role('dialog')
            create.get_by_label('项目目录', exact=True).fill(str(tmp_path / 'layout-project'))
            create.get_by_label('项目名称', exact=True).fill('layout')
            create.get_by_role('button', name='新建项目', exact=True).click()
            expect(page.locator('#workspace-name')).to_have_text('layout', timeout=20000)
            for width in (1440, 820):
                page.set_viewport_size(dict(width=width, height=1000))
                page.locator('#project-settings').click()
                settings = page.get_by_role('dialog', name='项目设置')
                rows = settings.locator('.project-permission-row')
                expect(rows).to_have_count(4)
                for index in range(4):
                    _assert_reads_left_to_right(rows.nth(index))
                python_mode = settings.get_by_label('Python 环境模式', exact=True)
                python_mode.select_option('custom')
                python_path = settings.get_by_label('项目 Python 解释器路径', exact=True)
                expect(python_path).to_be_visible()
                dialog_width = settings.bounding_box()['width']
                assert python_path.bounding_box()['width'] >= dialog_width * 0.6, (width, dialog_width)
                settings.get_by_role('button', name='关闭', exact=True).click()
                expect(settings).to_have_count(0)
            assert not errors, errors
        finally:
            context.close()
