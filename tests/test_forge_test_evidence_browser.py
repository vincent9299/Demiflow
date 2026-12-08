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
SKIPS = [dict(nodeid='tests/test_value.py::test_gpu', kind='skip', reason='needs a GPU'),
         dict(nodeid='tests/test_value.py::test_bug', kind='xfail', reason='')]
SKIPPED = dict(status='passed', kind='passed', summary='完整测试：3 项通过，2 项跳过，1 项预期失败（对应最终代码）',
               diagnostics=[], diagnostic_count=0,
               run=dict(selected=6, ran=5, passed=3, skipped=2, xfailed=1, skipped_tests=SKIPS))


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


def test_skipped_tests_stay_in_view_with_their_reasons():
    with presentation() as (page, expect_, errors):
        push(page, [
            event(1, 'message.user', dict(text='修复评分并补测试')),
            event(2, 'turn.state', dict(state='completed', cleanup='complete', result=json.dumps(dict(
                pipeline_checks=dict(tests=SKIPPED))))),
        ])
        # A passing run that skipped tests is not folded into the turn's process rows.
        evidence = page.locator('.dfc-answers .dfc-system').filter(has_text='测试回执')
        expect_(evidence).to_have_count(1)
        text = evidence.evaluate('node => node.textContent')
        assert '通过（有跳过） · 完整测试：3 项通过，2 项跳过，1 项预期失败（对应最终代码）' in text
        assert '跳过 · tests/test_value.py::test_gpu · needs a GPU' in text
        assert '预期失败 · tests/test_value.py::test_bug · 未写原因' in text
        assert '另有 1 项跳过' in text
        assert not errors, errors


def test_the_forge_strip_names_skipped_tests_without_reworking_them(chat_page):  # noqa: F811
    page = chat_page
    mount(page)
    page.evaluate('skipped => loopPanel.recordChecks({tests: skipped})', SKIPPED)
    page.get_by_role('button', name='测试回执：通过（有跳过）', exact=True).click()
    items = page.locator('#loop-ui .dev-forge-detail-list li')
    expect(items).to_have_text([SKIPPED['summary'], '跳过 · tests/test_value.py::test_gpu · needs a GPU',
                                '预期失败 · tests/test_value.py::test_bug · 未写原因', '另有 1 项跳过'])
    expect(page.get_by_role('button', name='带问题打回修改', exact=True)).to_have_count(0)
    # A failing run reworks its failures; the skipped tests are shown but not handed back as diagnostics.
    page.evaluate('failed => loopPanel.recordChecks({tests: failed})',
                  dict(FAILED, run=dict(passed=3, failed=1, skipped=1, skipped_tests=SKIPS[:1])))
    expect(page.get_by_role('button', name='测试回执：发现问题', exact=True)).to_have_attribute('aria-expanded', 'true')
    expect(items).to_have_text([FAILED['summary'], 'DF-07 · tests/test_value.py · 测试未通过：tests/test_value.py::test_edge',
                                '跳过 · tests/test_value.py::test_gpu · needs a GPU'])
    page.get_by_role('button', name='带问题打回修改', exact=True).click()
    rework = page.evaluate('loopReworks[0]')
    assert 'tests/test_value.py::test_edge' in rework and 'test_gpu' not in rework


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
