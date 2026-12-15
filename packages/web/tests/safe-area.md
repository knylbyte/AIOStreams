# Navigation and the top safe area

## Run the regression test

From the repository root with the workspace dependencies installed, build the standalone client. The test serves its files through Playwright and supplies a local session and sample responses. It blocks other requests and WebSockets.

```sh
PAGE_ICONS=true pnpm -F @aiostreams/web build:standalone
tools_dir="$(mktemp -d)"
npm install --prefix "$tools_dir" --no-audit --no-fund playwright-core@1.62.1
"$tools_dir/node_modules/.bin/playwright-core" install chromium
NODE_PATH="$tools_dir/node_modules" node packages/web/tests/safe-area.cjs
```

To use an existing Chromium installation, set `CHROMIUM_PATH` to its executable and skip the browser installation. An optional argument to the script selects a different standalone build directory.

## Layout checks

The top row keeps its original spacing below `env(safe-area-inset-top)`. The page reserves the height of the row, its borders and the inset. When the bottom navigation replaces the tabs, the page body takes over the inset. The hero and item backdrop extend back to the top of the window.

Tab group positions in CSS pixels at 1366 × 1024, changing the simulated inset without reloading. The last column gives the measured bottom of the bar and the matching space reserved by the page.

| Style          | Inset            | Before            | After             | Reserved after       |
| -------------- | ---------------- | ----------------- | ----------------- | -------------------- |
| Floating pills | 0 → 24 → 44 → 24 | 24 → 24 → 24 → 24 | 24 → 48 → 68 → 48 | 94 → 118 → 138 → 118 |
| Bar            | 0 → 24 → 44 → 24 | 17 → 17 → 17 → 17 | 17 → 41 → 61 → 41 | 82 → 106 → 126 → 106 |
| Fade           | 0 → 24 → 44 → 24 | 32 → 32 → 32 → 32 | 32 → 56 → 76 → 56 | 88 → 112 → 132 → 112 |

With a 16 px root font, the wide page body retains 40 px above its title. At 820 px wide, the outer page reserves 0 px for the bar and the body keeps 24 px plus the inset. The account menu follows the end pill while the top bar is visible. When it disappears, the menu closes and focus moves to the bottom account button.

## Device check

Chromium simulates geometry. The status bar, blur and touch handling still need a physical iPad.

1. Use the existing Home Screen installation over HTTPS with custom CSS disabled. Record the device, OS version, orientation and window size. In Web Inspector, read `getComputedStyle(document.documentElement).getPropertyValue('--safe-top')` if available.
2. Select **Top tabs** and try **Floating pills**, **Bar** and **Fade**. At the top of Home, check the logo, Back, page tabs, Settings and profile for sharpness and touch response. Scroll down and back up and check that the content stays in place as the bar hides and returns.
3. Rotate with the profile menu open. Narrow the window in Split View until the bottom navigation appears, then widen it again. Check the side rails, Calendar, Live TV and full-screen playback.
4. Compare with the same page in a Safari tab. If blur persists, record the reported inset, including zero, and where the blur ends. Keep the existing installation for comparison before testing a fresh installation or a different status bar mode separately.
