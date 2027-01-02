// Opens the offline tour in Chrome at two widths and exercises its controls.
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { chromium } from 'playwright-core';

const browser = await chromium.launch({ channel: 'chrome' });
const url = new URL('../../../docs/tour.html', import.meta.url).href;
try {
  for (const width of [1440, 390]) {
    const page = await browser.newPage({ viewport: { width, height: 850 } });
    page.setDefaultTimeout(3500);
    const errors = [];
    page.on('pageerror', (e) => errors.push(e.message));
    page.on('console', (m) => m.type() === 'error' && errors.push(m.text()));
    page.on('request', (r) => {
      if (!r.url().startsWith('file:')) errors.push(r.url());
    });
    const click = (s) => page.locator(s).click();
    const text = (s) => page.locator(s).textContent();
    await page.clock.install();
    await page.goto(url);
    const logo = page.locator('.brand img');
    await logo.evaluate((img) => img.decode());
    assert.ok(await logo.isVisible(), 'missing LinkedFlow logo');
    const checkWidth = async () =>
      assert.ok(
        await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth),
        'unexpected horizontal scroll'
      );
    await checkWidth();
    const shown = (s) => page.locator(s).isVisible();
    assert.ok((await shown('[data-path="write"]')) && !(await shown('[data-path="read"]')));
    await click('#read');
    assert.ok((await shown('[data-path="read"]')) && !(await shown('[data-path="write"]')));
    assert.equal(await text('.detail h2'), 'Metadata');
    await click('#play');
    await page.clock.fastForward(3750);
    assert.match(await text('.detail h2'), /Search index/);
    await click('#play');
    await click('.node[data-id="2"]');
    await click('#inspect');
    assert.match(await text('dialog'), /ranges/);
    await page.keyboard.press('Escape');
    await click('#expand');
    assert.equal(await page.locator('body').getAttribute('class'), 'wide');
    await page.keyboard.press('Escape');
    await click('#reset');
    assert.equal(await text('.detail h2'), 'Content store');
    await click('#notes');
    await click('#close');
    await click('#theme');
    assert.equal(await page.locator('html').getAttribute('data-theme'), 'dark');
    await click('nav a[href="#history"]');
    assert.equal(await text('#context-line'), 'C → D · 15 tokens');
    assert.match(await text('#ranges'), /4–7/);
    await click('#repair');
    assert.match(await text('#ranges'), /4–5 · 9 · 6–7/);
    assert.deepEqual(await page.locator('.chain').allTextContents(), ['ABCDX', 'ABXCD', 'ABC', 'ABXC']);
    assert.equal(await text('#context-line'), 'X → C → D · 18 tokens');
    await page.locator('#budget').press('Home');
    assert.match(await text('#context-line'), /exceeds/);
    await page.locator('#budget').press('End');
    assert.equal(await text('#context-line'), 'A → B → X → C → D · 30 tokens');
    await click('[data-event="C"] >> nth=0');
    assert.match(await text('#event pre'), /Session position\s+4/);
    await checkWidth();
    await click('#repair');
    assert.deepEqual(await page.locator('.chain').allTextContents(), ['ABCD', 'ABCD', 'ABC']);
    await click('nav a[href="#search"]');
    await checkWidth();
    assert.match(await page.locator('.hit .why').first().textContent(), /Recency × 1\.68/);
    await page.selectOption('#life', '3');
    assert.match(await page.locator('.hit .why').first().textContent(), /Recency × 1\.(47|60)/);
    const filter = (name, value) => page.selectOption('#' + name, { label: value });
    await filter('org', 'Orbit');
    await filter('owner', 'Maya');
    await filter('author', 'Leo');
    assert.equal(await page.locator('.hit b').count(), 1);
    await filter('rank', 'Keyword');
    assert.match(await text('#hits'), /No events/);
    await click('#clear');
    await filter('rank', 'Embedding');
    assert.match(await page.locator('.hit b').first().textContent(), /twice/);
    await filter('rank', 'Keyword');
    assert.equal(await page.locator('.hit b').count(), 3);
    await filter('rank', 'Newest');
    assert.match(await page.locator('.hit b').first().textContent(), /twice/);
    await click('nav a[href="#storage"]');
    assert.match(await text('#block pre'), /121 B[\s\S]*144 B/);
    assert.match(await text('#block'), /91–143 · Assistant/);
    assert.match(await text('#header'), /89 00 00 00/);
    await click('.blocks button[data-id="2"]');
    assert.match(await text('#header'), /35 00 00 00/);
    assert.match(await text('#block pre'), /137 B[\s\S]*37 B[\s\S]*28 B/);
    await checkWidth();
    await click('#catalog');
    await click('#close');
    await click('#storage a.more');
    const choices = page.locator('.choices button');
    assert.equal(await choices.count(), 12);
    for (const choice of await choices.all()) {
      await choice.click();
      assert.equal(await text('.pattern h2'), await choice.textContent());
      const file = '../../../crates/linkedflow/src/' + (await text('.pattern .source'));
      const source = (await readFile(new URL(file, import.meta.url), 'utf8')).split('\n').map((s) => s.trim());
      const code = (await text('.pattern pre')).split('\n').map((s) => s.trim());
      // The tour quotes the engine, so a quote that no longer stands there is out of date.
      for (const line of code) assert.ok(line === '…' || source.includes(line), file + ' has no line: ' + line);
      await checkWidth();
    }
    await click('#patterns a.more');
    await page.waitForSelector('#architecture');
    assert.deepEqual(errors, []);
    console.log('Passed at ' + width + 'px');
    await page.close();
  }
} finally {
  await browser.close();
}
