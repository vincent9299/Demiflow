"""Browser acceptance for the turn's test evidence and the review's runtime checks on the development page."""
import json

from playwright.sync_api import expect

from test_forge_chat_markdown_browser import chat_page  # noqa: F401  (fixture)
from test_forge_development_chat_presentation import event, presentation, push
from test_forge_development_loop_browser import mount

FAILED = dict(status='failed', kind='failed', summary='完整测试未通过：3 项通过，1 项失败（对应最终代码）',
              diagnostics=[dict(rule='DF-07', path='tests/test_value.py', detail='测试未通过：tests/test_value.py::test_edge')],
              diagnostic_count=1)
RUNTIME = dict(entry='flows/train.py:run', params='configs/train.json', observe='训练产出两个检查点并写入模型清单')


def test_the_turn_shows_its_test_evidence_and_the_reviews_runtime_checks():
    with presentation() as (page, expect_, errors):
        push(page, [
            event(1, 'message.user', dict(text='修复评分并补测试')),
            event(2, 'review.started', dict(request_id='first')),
            event(3, 'review.detail', dict(field='runtime_checks', item=RUNTIME)),
            event(4, 'review.completed', dict(status='passed')),
            event(5, 'turn.state', dict(state='completed', cleanup='complete', result=json.dumps(dict(
                pipeline_checks=dict(tests=FAILED), pipeline_review='passed')))),
        ])
        evidence = page.locator('.dfc-system').filter(has_text='测试回执')
        expect_(evidence).to_have_count(1)
        text = evidence.evaluate('node => node.textContent')
        assert '发现问题 · 完整测试未通过：3 项通过，1 项失败（对应最终代码）' in text
        assert 'DF-07 · tests/test_value.py · 测试未通过：tests/test_value.py::test_edge' in text
        review = page.locator('.dfc-system').filter(has_text='独立评审')
        assert '运行时待验证  flows/train.py:run · configs/train.json · 训练产出两个检查点并写入模型清单' in review.evaluate(
            'node => node.textContent')
        # A turn without code changes needs no test run and shows no test-evidence item.
        push(page, [
            event(6, 'message.user', dict(text='解释一下'), turn='second'),
            event(7, 'turn.state', dict(state='completed', cleanup='complete', result=json.dumps(dict(
                pipeline_checks=dict(tests=dict(status='not_applicable', summary='本轮没有代码改动，不要求测试回执',
                                                diagnostics=[]))))), turn='second'),
        ])
        expect_(page.locator('.dfc-system').filter(has_text='测试回执')).to_have_count(1)
        assert not errors, errors


def test_the_forge_strip_shows_the_test_evidence_and_reworks_failing_tests(chat_page):  # noqa: F811
    page = chat_page
    mount(page)
    page.evaluate('failed => loopPanel.recordChecks({tests: failed})', FAILED)
    page.get_by_role('button', name='测试回执：发现问题', exact=True).click()
    items = page.locator('#loop-ui .dev-forge-detail-list li')
    expect(items).to_have_count(2)
    expect(items.first).to_have_text(FAILED['summary'])
    page.get_by_role('button', name='带问题打回修改', exact=True).click()
    assert 'tests/test_value.py::test_edge' in page.evaluate('loopReworks[0]')
    page.evaluate("loopPanel.recordChecks({tests: {status: 'passed', summary: '完整测试：4 项通过（对应最终代码）', diagnostics: []}})")
    expect(page.get_by_role('button', name='测试回执：通过', exact=True)).to_be_visible()
    page.evaluate("loopPanel.recordChecks({tests: {status: 'not_applicable', summary: '本轮没有代码改动', diagnostics: []}})")
    expect(page.locator('#loop-ui .dev-forge-pill', has_text='测试')).to_have_count(0)
