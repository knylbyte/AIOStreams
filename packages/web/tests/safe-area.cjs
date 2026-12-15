// Run with Node and playwright-core against the standalone build. No server or account needed.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { after, before, test } = require('node:test');
const { chromium } = require('playwright-core');

const root = fs.realpathSync(
  process.argv[2] ?? path.join(__dirname, '../dist-standalone')
);
const origin = 'http://127.0.0.1:4173';
const base = origin + '/jellyfin/test';
const user = { Id: '1', Name: 'Test' };
const api = {
  '/System/Info/Public': {
    Id: 'local',
    ServerName: 'Test',
    aiostreams: { features: { users: 1 } },
  },
  '/Users/Me': user,
  '/Users/Public': [user],
  '/AIOStreams/Users': [{ user, needs: null }],
  '/DisplayPreferences/aiostreams-web': { CustomPrefs: {} },
  '/QuickConnect/Enabled': true,
  '/UserViews': {
    Items: [{ Id: 'movies', Name: 'Movies', CollectionType: 'movies' }],
  },
  '/Items': {
    Items: [
      { Id: '1', Name: 'Movie', Type: 'Movie', BackdropImageTags: ['test'] },
    ],
    TotalRecordCount: 1,
  },
};

let browser;
before(async () => {
  browser = await chromium.launch({
    executablePath: process.env.CHROMIUM_PATH,
  });
});
after(() => browser?.close());

async function setup(t, style, rail) {
  const page = await browser.newPage({
    locale: 'en-GB',
    viewport: { width: 1366, height: 1024 },
    hasTouch: true,
    isMobile: true,
    reducedMotion: 'reduce',
    serviceWorkers: 'block',
  });
  t.after(() => page.context().close());
  page.setDefaultTimeout(5000);
  await page.routeWebSocket('**/*', () => {});
  await page.route('**/*', (route) => {
    const url = new URL(route.request().url());
    if (url.origin !== origin) return route.abort();
    if (url.href.startsWith(base + '/')) {
      const endpoint = url.pathname.slice(new URL(base).pathname.length);
      if (endpoint.includes('/Images/'))
        return route.fulfill({ path: path.join(root, 'logo.png') });
      return route.fulfill({
        json: api[endpoint] ?? { Items: [], TotalRecordCount: 0 },
      });
    }
    const file = path.resolve(
      root,
      url.pathname === '/'
        ? 'index.html'
        : '.' + decodeURIComponent(url.pathname)
    );
    if (
      !file.startsWith(root + path.sep) ||
      !fs.statSync(file, { throwIfNoEntry: false })?.isFile() ||
      !fs.realpathSync(file).startsWith(root + path.sep)
    )
      return route.fulfill({ status: 404 });
    return route.fulfill({ path: file });
  });
  await page.addInitScript(
    ({ base, style, rail }) => {
      const save = (key, value) =>
        localStorage.setItem(key, JSON.stringify(value));
      save('aiostreams-web-server', base);
      save('aiostreams-web-servers', [
        { base, name: 'Test', logo: null, lastUsed: Date.now() },
      ]);
      save('jellyfin_credentials', {
        Servers: [
          {
            Id: 'local',
            ManualAddress: base,
            UserId: '1',
            AccessToken: 'mock',
            DateLastAccessed: Date.now(),
            LastConnectionMode: 2,
          },
        ],
      });
      save('aiostreams-web-interface-touch-navigation', rail ? 'rail' : 'top');
      save('aiostreams-web-interface-top-bar', style);
      if (rail) save('aiostreams-web-interface-rail-shape', rail);
    },
    { base, style, rail }
  );
  await page.goto(origin + '/#/settings?tab=theme');
  await page.locator('[data-ui=page-body]').waitFor();
  await page.waitForFunction(
    () => !document.querySelector('#root[data-arriving], #splash')
  );
  await page.evaluate(() => document.fonts.ready);
  const session = await page.context().newCDPSession(page);
  const inset = async (top) => {
    await session.send('Emulation.setSafeAreaInsetsOverride', {
      insets: { top, topMax: top },
    });
    await page.evaluate(
      () =>
        new Promise((resolve) =>
          requestAnimationFrame(() => requestAnimationFrame(resolve))
        )
    );
  };
  return { page, inset };
}

const active = '[data-page]:not([inert])';
const near = (a, b) =>
  assert.ok(Math.abs(a - b) <= 1, `expected ${a} to be within 1px of ${b}`);
const padding = (locator) =>
  locator.evaluate((el) => parseFloat(getComputedStyle(el).paddingTop));

for (const style of ['pill', 'bar', 'fade']) {
  test(`${style} moves the entire row and reserves the inset once`, async (t) => {
    const { page, inset } = await setup(t, style);
    const nav = page.locator(`[data-ui=top-tabs][data-style="${style}"]`);
    const content = page.locator(active);
    let initial;
    for (const top of [0, 24, 44, 24]) {
      await inset(top);
      const positions = await nav
        .locator('[data-ui=brand-logo], button:visible')
        .evaluateAll((els) => els.map((el) => el.getBoundingClientRect().top));
      initial ??= positions;
      assert.ok(positions.length >= 3);
      assert.equal(positions.length, initial.length);
      positions.forEach((y, i) => near(y, initial[i] + top));
      const bar = await nav.boundingBox();
      near(await padding(content), bar.y + bar.height);
      near(await padding(content.locator('[data-ui=page-body]')), 40);
    }
  });
}

test('home artwork reaches the top of the window behind the tabs', async (t) => {
  const { page, inset } = await setup(t, 'pill');
  await inset(44);
  await page.locator('[data-ui=top-tabs] [data-name=home]').tap();
  const hero = page.locator('[data-ui=hero]:not([data-loading])');
  await hero.waitFor();
  near((await hero.boundingBox()).y, 0);
});

test('the open account menu follows its anchor and closes on switching to bottom navigation', async (t) => {
  const { page, inset } = await setup(t, 'pill');
  const anchor = page.locator('[data-ui=top-tabs-end]');
  const menu = page.locator('[data-ui=top-menu] > .glass-surface');
  await inset(24);
  await anchor.locator('button[data-name=account]').tap();
  await menu.waitFor();
  const before = await anchor.boundingBox();
  await inset(44);
  near((await menu.boundingBox()).y, before.y + 20);
  await page.setViewportSize({ width: 1024, height: 1366 });
  await inset(24);
  near((await menu.boundingBox()).y, (await anchor.boundingBox()).y);

  await page.setViewportSize({ width: 820, height: 1180 });
  await menu.waitFor({ state: 'hidden' });
  await page
    .locator('[data-ui=mobile-nav] [data-name=account]:focus')
    .waitFor();
  const content = page.locator(active);
  near(await padding(content), 0);
  near(await padding(content.locator('[data-ui=page-body]')), 24 + 24);
  await page.setViewportSize({ width: 1366, height: 1024 });
  await anchor.waitFor();
  near((await anchor.boundingBox()).y, before.y);
  near(
    await padding(content),
    (await page.locator('[data-ui=top-tabs]').boundingBox()).height
  );
});

for (const rail of ['docked', 'floating', 'corner']) {
  test(`${rail} navigation leaves the system area clear`, async (t) => {
    const { page, inset } = await setup(t, 'pill', rail);
    await page.setViewportSize({ width: 1024, height: 540 });
    await inset(44);
    const nav = page.locator(
      rail === 'corner' ? '[data-ui=corner-menu]' : '[data-ui=touch-rail]'
    );
    // The scrollable viewport itself must stay clear even as its contents scroll.
    const surface = rail === 'floating' ? nav.locator('.glass-surface') : nav;
    assert.ok((await surface.boundingBox()).y >= 44);
    const content = page.locator(active);
    const body = content.locator('[data-ui=page-body]');
    if (rail === 'corner') {
      const box = await nav.boundingBox();
      near(await padding(content), box.y + box.height);
      near(await padding(body), 40);
    } else {
      near(await padding(content), 0);
      near(await padding(body), 40 + 44);
    }
  });
}
