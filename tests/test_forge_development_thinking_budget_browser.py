"""A turn whose thinking alone exceeds the turn event budget, followed in the Workbench conversation."""
from test_forge_development_sessions_browser import browser_page, conversation_app


def test_turn_whose_thinking_exceeds_the_event_budget_completes_in_the_conversation(tmp_path):
    with conversation_app(tmp_path) as (server, workspace, root), browser_page(server) as (page, expect):
        page.get_by_label('开发要求').fill('thinking flood')
        page.get_by_role('button', name='发送', exact=True).click()
        expect(page.locator('.development-status')).to_have_attribute('data-turn-state', 'completed', timeout=30000)
        expect(page.locator('.dfc-answer')).to_contain_text('fixture answer')
        # Coming back to the conversation replays the stored turn: every thinking block is whole.
        page.reload()
        expect(page.locator('.development-status')).to_have_attribute('data-turn-state', 'completed')
        expect(page.locator('.dfc-answer')).to_contain_text('fixture answer')
        for disclosure in page.locator('.dfc-think>summary').all():
            disclosure.click()
        blocks = page.locator('.dfc-step-process>.dfc-disclosure-body').all_inner_texts()
        assert any(''.join(f'a{index};' for index in range(300)) in block for block in blocks), blocks
        assert any(''.join(f'b{index};' for index in range(300)) in block for block in blocks), blocks
        assert 'event budget' not in page.locator('.development-timeline').inner_text()
