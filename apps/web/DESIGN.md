---
name: Kite
description: Every answer is the surface of a core sample; one click drills one stratum down.
colors:
  ground: "#f9faf7"
  sheet: "#ffffff"
  ink: "#172124"
  ink-2: "#47555a"
  ink-3: "#5f6c70"
  contour: "#dde2dd"
  contour-strong: "#b7c0bb"
  wash: "#f1f4f0"
  basalt: "#1e2a2f"
  basalt-2: "#283840"
  basalt-3: "#34474f"
  on-basalt: "#eef2ef"
  on-basalt-2: "#a9b8b5"
  stratum-answer: "#7fc64e"
  stratum-metric: "#34b2c9"
  stratum-model: "#812b92"
  stratum-sql: "#cb8c37"
  stratum-tables: "#f04028"
  stratum-rows: "#67a599"
  critical: "#b3261e"
  critical-wash: "#fbe9e7"
  degraded: "#8a5300"
  degraded-wash: "#fbf0dc"
  changed: "#1d5fb8"
  changed-wash: "#e7effa"
  holds: "#2c6a3a"
typography:
  figure:
    fontFamily: "Public Sans, ui-sans-serif, system-ui, sans-serif"
    fontSize: "4rem"
    fontWeight: 600
    lineHeight: 1
    letterSpacing: "-0.035em"
    fontFeature: "\"tnum\" 1"
  headline:
    fontFamily: "Public Sans, ui-sans-serif, system-ui, sans-serif"
    fontSize: "1.75rem"
    fontWeight: 650
    lineHeight: 1.15
    letterSpacing: "-0.015em"
  question:
    fontFamily: "Public Sans, ui-sans-serif, system-ui, sans-serif"
    fontSize: "1.375rem"
    fontWeight: 600
    lineHeight: 1.15
    letterSpacing: "-0.01em"
  title:
    fontFamily: "Public Sans, ui-sans-serif, system-ui, sans-serif"
    fontSize: "1.125rem"
    fontWeight: 650
    lineHeight: 1.45
  body:
    fontFamily: "Public Sans, ui-sans-serif, system-ui, sans-serif"
    fontSize: "0.9375rem"
    fontWeight: 400
    lineHeight: 1.45
    fontFeature: "\"tnum\" 1"
  body-dense:
    fontFamily: "Public Sans, ui-sans-serif, system-ui, sans-serif"
    fontSize: "0.8125rem"
    fontWeight: 400
    lineHeight: 1.45
  label:
    fontFamily: "Public Sans, ui-sans-serif, system-ui, sans-serif"
    fontSize: "0.75rem"
    fontWeight: 400
    lineHeight: 1.45
  key:
    fontFamily: "JetBrains Mono, ui-monospace, monospace"
    fontSize: "0.6875rem"
    fontWeight: 400
    lineHeight: 1.6
    letterSpacing: "0.01em"
rounded:
  mark: "1px"
  key: "2px"
  base: "3px"
  pill: "999px"
spacing:
  s1: "0.25rem"
  s2: "0.5rem"
  s3: "0.75rem"
  s4: "1rem"
  s5: "1.5rem"
  s6: "2rem"
  s7: "3rem"
  rail: "15rem"
  panel: "26rem"
  header: "3.5rem"
components:
  button:
    backgroundColor: "{colors.sheet}"
    textColor: "{colors.ink}"
    rounded: "{rounded.base}"
    padding: "0 1rem"
    height: "2.25rem"
  button-hover:
    backgroundColor: "{colors.wash}"
  button-primary:
    backgroundColor: "{colors.basalt}"
    textColor: "{colors.on-basalt}"
    rounded: "{rounded.base}"
    padding: "0 1rem"
    height: "2.25rem"
  button-primary-hover:
    backgroundColor: "{colors.basalt-3}"
  button-quiet:
    backgroundColor: "transparent"
    textColor: "{colors.changed}"
    padding: "0 0.5rem"
  button-small:
    padding: "0 0.75rem"
    height: "1.75rem"
  input-search:
    backgroundColor: "{colors.sheet}"
    textColor: "{colors.ink}"
    rounded: "{rounded.base}"
    padding: "0 0.75rem 0 2.25rem"
    height: "2.25rem"
  key:
    backgroundColor: "{colors.sheet}"
    textColor: "{colors.ink-2}"
    typography: "{typography.key}"
    rounded: "{rounded.key}"
    padding: "0 0.3125rem"
  rail:
    backgroundColor: "{colors.basalt}"
    textColor: "{colors.on-basalt}"
    width: "{spacing.rail}"
  rail-link-current:
    backgroundColor: "{colors.basalt-3}"
    textColor: "{colors.on-basalt}"
    rounded: "{rounded.base}"
    height: "2.5rem"
  view-toggle-current:
    backgroundColor: "{colors.basalt}"
    textColor: "{colors.on-basalt}"
    height: "2rem"
  due-tag-urgent:
    backgroundColor: "{colors.critical}"
    textColor: "{colors.sheet}"
    rounded: "{rounded.key}"
  state-waiting:
    backgroundColor: "{colors.degraded-wash}"
    textColor: "{colors.degraded}"
    rounded: "{rounded.base}"
  notice-changed:
    backgroundColor: "{colors.changed-wash}"
    textColor: "{colors.changed}"
    rounded: "{rounded.base}"
  notice-critical:
    backgroundColor: "{colors.critical-wash}"
    textColor: "{colors.critical}"
    rounded: "{rounded.base}"
  drill-panel:
    backgroundColor: "{colors.sheet}"
    width: "{spacing.panel}"
  chip:
    backgroundColor: "{colors.sheet}"
    textColor: "{colors.ink}"
    rounded: "{rounded.base}"
    padding: "0.25rem 0.75rem"
  chip-hover:
    backgroundColor: "{colors.wash}"
  step:
    backgroundColor: "transparent"
    textColor: "{colors.ink}"
    padding: "0.5rem 0.75rem 0.5rem 0"
  step-current:
    backgroundColor: "{colors.wash}"
  step-later:
    textColor: "{colors.ink-3}"
  card:
    backgroundColor: "{colors.sheet}"
    padding: "1rem"
  choice-checked:
    backgroundColor: "{colors.wash}"
  word-refused:
    backgroundColor: "{colors.critical-wash}"
    rounded: "{rounded.mark}"
    padding: "0 2px"
  word-unclear:
    backgroundColor: "{colors.degraded-wash}"
    rounded: "{rounded.mark}"
    padding: "0 2px"
  verified-tag:
    textColor: "{colors.ink-2}"
    rounded: "{rounded.key}"
    padding: "0 0.5rem"
  verified-tag-live:
    textColor: "{colors.holds}"
  ledger:
    backgroundColor: "{colors.sheet}"
    textColor: "{colors.ink}"
  timeline:
    backgroundColor: "{colors.sheet}"
  live-changed:
    backgroundColor: "{colors.changed-wash}"
    textColor: "{colors.changed}"
    rounded: "{rounded.pill}"
    height: "1.75rem"
---

# Design System: Kite

## Overview

**Creative North Star: "Survey Strata"**

The web app is drawn as a geological survey sheet. A near-white ground carries hairline contour rules; a basalt rail holds the journeys; every figure stands on a drawn core sample whose six bands (answer, metric, model, SQL, tables, rows) show how deep its evidence reaches for the person reading. One click on a band drills one stratum down in a side panel, without leaving the page.

Density is that of a working instrument, not a dashboard: a 15 px body, a fixed scale, tabular numerals everywhere, and one large figure per screen. Depth is conveyed by drawn lines and fills, almost never by shadow. Stable keys appear on objects as small mono catalogue numbers.

**Key Characteristics:**
- Survey-sheet ground, white sheets, basalt rail.
- Six stratigraphic colours that only ever mean depth.
- State colours (critical, degraded, changed, holds) used only where they carry meaning.
- Doubled contour rule as the separator.
- One workhorse sans with tabular numerals; mono for keys and code.
- Core-sample bands whose fill pattern says held, part, not shown, none or asking.

## Colors

A cool, low-chroma paper-and-basalt neutral set, with saturated chart colours reserved for strata.

### Primary
- **Basalt** (basalt): the navigation rail, primary buttons, the selected view toggle. Its lifts (basalt-2 for hover, basalt-3 for current and dividers) stay inside the rail. Text on it is on-basalt, secondary text on-basalt-2.

### Secondary (strata)
- **Answer Green, Metric Cyan, Model Purple, SQL Ochre, Tables Vermilion, Rows Teal** (stratum-answer to stratum-rows): band fills in core samples, the legend swatches, the drill panel's stratum tabs (a 4 px top rule) and its heading swatch. Bound through a `data-stratum` attribute that sets one local colour variable, never applied as text colour.

### Tertiary (states)
- **Critical Red** (critical, critical-wash): urgent due dates, contested statements, errors, critical notices.
- **Degraded Umber** (degraded, degraded-wash): waiting states and the eight-week trend bars; the onset week takes the full tone.
- **Changed Blue** (changed, changed-wash): a held context that changed, changed notices. The same hex is the link, quiet-button, disclosure, caret and focus colour, and marks the present: the step being worked on and the today line on the timeline.
- **Holds Green** (holds): a live context that still holds; a completed action or step; a granted right; a connector verified live.

### Neutral
- **Survey Ground** (ground): page background and sign-in background.
- **Sheet White** (sheet): tables, panels, buttons, inputs, keys.
- **Ink** (ink, ink-2, ink-3): text, secondary text, tertiary text and placeholders; ink-3 also draws the "not shown" hatch.
- **Contour** (contour, contour-strong): hairlines, borders and the doubled rule.
- **Wash** (wash): hover, the open table row, code blocks, skeleton base.

### Named Rules
**The Depth-Only Rule.** A stratum colour means a depth level and nothing else; it never marks status, category or emphasis.

**The States-Above Rule.** State colours appear only where a state exists. A screen with nothing urgent, waiting or changed shows none.

**The Ink-Marks-Time Rule.** Marks on a time track are ink squares (filled for what happened, open for what is next); only today is blue. A track never borrows a stratum colour.

## Typography

**Body Font:** Public Sans (variable 100–900, self-served woff2), with ui-sans-serif, system-ui
**Label/Mono Font:** JetBrains Mono (variable 100–800, self-served woff2), with ui-monospace

**Character:** A plain civic sans that does all the work, from the 4 rem figure to 11 px labels, set with tabular numerals throughout; mono appears only where a value is a machine key or code.

### Hierarchy
- **Figure** (600, 4rem, 1; 2.75rem under 900 px): the one headline number per screen.
- **Headline** (650, 1.75rem): the sign-in heading.
- **Question** (600, 1.375rem, 1.15, balanced wrap): the question the figure answers; page titles on secondary pages at 650.
- **Title** (650, 1.125rem): section heads (the working table), panel stratum headings, brand mark.
- **Body** (400, 0.9375rem, 1.45): default text; long text capped at 68–72ch.
- **Body dense** (0.875rem and 0.8125rem): tables, buttons, notices, context items.
- **Label** (0.75rem): counts, metadata, legend, due kinds, band states.
- **Key** (mono, 0.6875rem, 1.6): catalogue numbers and code.

Weights in use are 400, 500, 550 (buttons, band labels), 600, 650 (headings) and 700 (the pressed band or current stratum only).

### Named Rules
**The Tabular Rule.** Every figure is set in tabular numerals (`"tnum" 1` on body), with its unit beside it.

**The Mono-Means-Machine Rule.** Mono is for keys, server messages, properties and code; never for prose. A heading is mono only when its text is itself a machine name (a capability, kind, port or config section in the documentation).

## Layout

A two-column shell: a sticky 15 rem basalt rail and a frame of header (3.5 rem, sticky, ground at 94% with a 6 px blur), main content and, only while a core sample is open on the page, a sticky legend strip at the foot naming the strata and band states. Spacing steps by 4 px (s1 0.25 rem to s7 3 rem); main padding is 2 rem, 3 rem at the bottom.

The first screen stacks the answer (question, figure with unit, qualifier, trend strip, next step) beside its large core sample, divided by a hairline, then the working table. The drill panel is fixed at the right, 26 rem wide, between header and legend.

Patients, Signals, Approvals and Explorer share that frame: each opens with its question, its figure and the figure's large core sample, then its work. Patients is a sticky list (16–22 rem, grouped by episode state, waiting first) beside her context; Signals a ruled list that opens in place; Approvals one sheet at a time with the next already read; Explorer a search-first form, the readings beside a graph and its matrix.

Onboarding opens with what Kite found: the packs it recognises as ruled rows (title, how many of its numbers found columns, what it holds), then the questions it can answer now as full-width ruled buttons (what one kind of thing lists folds below), and last, behind a hairline, the free question with one honest sentence about what Kite understands so far; beside it an 18 rem "what happens next" list. Someone who already asked sees that question with a way on and a button to look again. Once started it becomes a 15 rem steps column (sticky under the header) beside the step's work, capped at 76 rem; each step's title takes focus when it opens. The data team's workspace keeps the answer and core on top, then a 1.25 : 1 grid of the sources ledger and what is running. Contacts lays its messages on a 14-day timeline with a key beneath, then recalls as large counts. The documentation is a 2.75 rem search over an 18 rem sticky index beside one entry at a time (max 64 rem).

Under 1200 px the workspace grid stacks, and the explorer stacks the readings, the graph and the matrix. Under 1100 px the panel becomes a full-height sheet (28 rem). Under 900 px the rail becomes an off-canvas drawer, the core sample lays its six bands side by side, the patient table stacks each row into a card grid, the patient list and her context show one at a time with a way back, the graph gives way to its matrix, the legend stops being sticky and the live indicator shortens to one word. Onboarding and the documentation go to one column; the steps become a sideways-scrolling row (9 rem minimum per step) above the work; ledgers scroll sideways; a timeline row puts its track on its own line and drops its last two column headers. Under 600 px a card's known facts stack label over value.

## Elevation & Depth

Flat by default. Separation comes from the ground/sheet step, hairlines and the doubled contour rule. Shadows exist only on surfaces that float over content.

### Shadow Vocabulary
- **Panel** (`-12px 0 32px -18px rgb(23 33 36 / 0.28)`): the drill panel, cast leftward over the page.
- **Sheet** (`0 18px 40px -28px rgb(23 33 36 / 0.45)`): the sign-in sheet on the ground.
- **Drawer** (`16px 0 40px -20px rgb(0 0 0 / 0.5)`): the rail when open as a drawer on narrow screens.

### Named Rules
**The Contour Rule.** A major separator is two lines: contour-strong, then contour 3 px below. Single hairlines divide rows inside a section.

## Shapes

Nearly square: 3 px corners on buttons, chips, inputs, notices and the action box; 2 px on keys and tags; 1 px on step marks, timeline marks and word marks; a full pill only on the live indicator; panels, tables and the sign-in sheet are square. The one curved silhouette is the core sample itself: the top band is domed and the bottom band ends in a broken, jagged edge (turned sideways on narrow screens), as a drawn drill core.

Fills carry meaning through pattern: solid (held), a 55% solid bar over a pale tint (part), a fine grid of the stratum colour (not shown), a dot screen (none), a pale tint (asking). The ink grid "hatch" square marks any value withheld from the reader; diagonal wash stripes back a withheld or empty drill level.

## Components

### Buttons
- **Shape:** gently squared (3px), 2.25 rem high, weight 550.
- **Default:** sheet with a contour-strong border; hover goes to wash with an ink-3 border; active to contour.
- **Primary:** basalt fill, on-basalt text; hover lifts to basalt-3.
- **Quiet:** borderless, changed-blue text. **Small:** 1.75 rem high.
- **Disabled:** wash fill, ink-3 text, not-allowed cursor; set with `aria-disabled` so the reason stays readable.
- **Focus:** 2 px solid focus-blue outline, 2 px offset, on every control; a lighter blue on the rail.

### Keys (catalogue numbers)
A small mono chip with a contour border: where the thing is kept in ink-3, then its id in ink at 500. It wraps at `#` and anywhere, never truncates, and carries the full value as title and for screen readers. On the rail it turns transparent with on-basalt text.

### Inputs / Fields
- **Style:** sheet, contour-strong border, 3 px radius, 2.25 rem (search) or 1.75 rem (inline action fields, mono). Search carries a stroked SVG icon inset left.
- **Hover:** border to ink-3. **Invalid:** border to critical via `aria-invalid`.

### Navigation
Basalt rail: brand with a stacked strata mark, links 2.5 rem high in on-basalt-2 at 500; hover basalt-2; current basalt-3 at 650. A screen is listed only where the server lets this person and purpose read what it rests on (Patients, Signals, Approvals, workspace, onboarding each ask once). Journeys fold in a disclosure with a left hairline. The foot shows who is signed in and the purpose in words, changeable inline. A three-way view toggle in the content area uses a basalt fill for the pressed view.

### Working table
Sheet table with a sticky header under the topbar, contour row rules, wash on hover and on the open row, a mini core sample in the first column, due dates in bold with a small tag (critical fill when urgent), and an expanding context row in wash.

### Notices and states
Notices are bordered blocks at 0.8125 rem: changed (blue wash) or critical (red wash). The waiting state is an umber-on-umber-wash tag with a stroked SVG icon. The live indicator is a pill with a dot: outline when idle, green when the context still holds, blue wash when it changed. Empty states are a dashed contour box on sheet with a bold lead line. Loading is a skeleton that sweeps a contour highlight across wash ("dig", 1.4 s linear).

### Names before keys
What people read is a name: the server's name for a person or record (`context.names`, one batch per list), else the words of its table, else a description from the recipe while no name may be shown. A patient reads name first, then birth year, then stage, side and subtype. Keys sit one level deeper behind a quiet "Details" disclosure, never in place of a name; a patient's context lists the key of each part and of the context itself under one "Details" at its head, and a message row carries its key only as a tooltip. Today is the role's start page: the caseload where the person may read it, their audiences where they only send.

### Screens
- **Patient list:** rows on sheet with contour rules; the open row is wash with an inset contour-strong line and its name at 650. Group heads carry the doubled contour rule and stay sticky.
- **Signals:** what holds in its owner's title (650), for whom by name (a signal on an order finds its patient through `about`), since when, level and score; opened, the definition as the lead, measurements as definition rows, the score as a small ruled table, events by time.
- **Approval:** one sheet with a contour-strong border, revealed from the top (240 ms, clip-path). First level: the action's title as the heading, "For" the patient by name, then three ruled rows (asked by whom and why, what it writes where in one sentence, who still has to agree in words), a note, Approve (primary) and Reject. Times, digests, what it rests on beside what it would change, reach and model notes, approvals given, the people-only line and keys fold under "Everything it rests on". When the case digest moves, a critical notice says the approval is void and both buttons turn `aria-disabled` until the changed case is read.
- **Explorer:** a 2.75 rem search, readings as links in changed blue with definition, synonyms count, class and code count, each with a mini core. The graph draws words on sheet, classes on basalt, narrower links dashed; past about twenty boxes the words fold into one dashed box per class. The matrix beside it marks "about" with a small ink square.
- **States:** loading digs; a refusal is the striped box with the server's words and the purpose; an error is critical wash with Ask again; empty is the dashed sheet with a bold lead.

### Onboarding steps
A list of steps, each a full-width row with a hairline above: a 10 px square mark (contour-strong outline later, holds fill done, changed fill inset by a 2 px sheet ring now), the title, and its state in label size ("done", "now", "when you are ready", "later"). The current step is wash with an inset contour-strong line and its title at 650; steps not yet reachable are ink-3 and `aria-disabled`. A long step shows a 3 px dig sweep with the time so far in tabular figures.

### Cards and choices
Proposals and findings sit on sheet boxes with 1 rem padding: access pages and ready findings in contour, proposal cards in contour-strong. A card says what it found (600), then label-size meta, what is still needed in umber, known facts as 9 rem label rows, and choices as bordered radio rows that go to wash with an ink-3 border when chosen (radio accent basalt). Rights read granted in holds, missing in critical, both at 600. Suggestions are chips: sheet, contour-strong border, 3 px, label-size text, wash on hover.

### Refusals and word marks
A refusal is the diagonal-striped box (wash and sheet, 6 px) with a contour-strong border, its lead line at 600, capped at 80ch: the server's words (a bare "x is not permitted" reads "Policy does not open this to you for <purpose>" with the capability as a key), the words of the question it is about, and who could help. The words themselves are marked inline: critical wash with a 2 px critical underline where a word cannot be answered for the purpose, degraded wash with an umber underline where nobody understood it.

### Ledgers, tags and health
The new screens' tables are ledgers: the working table's look (sheet, contour rules, contour-strong under the head, wash on hover and on the open row, numbers right-aligned in tabular figures), scrolling sideways on narrow screens. A verification tag is a 2 px bordered label at 600: holds when verified live, dashed ink-3 at 400 when not verified. Health is a word at 550: critical when down or failed, umber when degraded or stale, ink-3 at 400 when off or starting.

### Timeline
A sheet with one ruled row per message: its name, a 14-day track ruled by day hairlines, people and what was withheld. A filled ink square marks the last count, an open one the next, a 1.5 px changed-blue line today; a key beneath names all three. A row closed to the reader takes the striped refusal fill, hides its marks and says why on a sheet label over the track.

### Live context
The top bar's pill says whether the page's held context still holds (holds green), is being asked (outline) or changed (changed wash, with the count). On the page, a held context that changed shows a notice: changed when it should be looked at again, critical when its conclusion no longer holds. The notice leads with that verdict in bold, lists each change as a square-bulleted sentence (what kind, was, now, and the source in ink-2), adds "The conclusion rested on it." at 600 where it did, and offers a small "Show it as it is now". Nothing shows while it holds.

### Core sample (signature)
Closed by default: a slim mark (six 0.5 rem slivers, the top domed) beside "How do we know this?" in changed blue and the reach in ink-3. Opening one opens every core for this reader and is kept per browser; "Hide how we know" closes them. A drilled figure is always open, and its key shows only when open. The large core is a column of six buttons, 13 rem wide: swatch, stratum label, band state, under a "reaches" line naming the deepest level held. Each swatch has darker side edges drawn as inset lines. Hover and pressed go to wash; the pressed band's label goes to 700. The mini core is a 1.6 × 2.5 rem single button of six stacked slivers; a pointer opens the band it lands on, the keyboard opens the answer.

### Drill panel
Fixed sheet with the panel shadow, entering with a 220 ms slide from 0.75 rem. A row of six stratum tabs (4 px top rule in the stratum colour; current tab tinted 14% with an ink underline), then the level: a lead line, definition rows on 7.5 rem labels, item lists, mono code blocks, and diagonal-striped boxes for withheld or absent levels. Moving deeper reveals the level from the top (clip-path, 240 ms); moving up reveals from the bottom.

### Motion
One ease, `cubic-bezier(0.16, 1, 0.3, 1)`, 160 ms for state changes; the panel and stratum reveals are the authored moments. Reduced motion collapses all of it.

## Do's and Don'ts

### Do:
- **Do** give every figure a core sample (closed until asked) and every object its key, one level below its name.
- **Do** use the doubled contour rule for section separators and the panel head.
- **Do** bind stratum colour through `data-stratum` and read it as the local `--c` variable.
- **Do** say why an action is not offered, in words, instead of hiding it.
- **Do** mark the words a refusal is about inline, and name who could help.
- **Do** show what changed behind a held page in sentences, with the verdict first.
- **Do** mark withheld values with the ink hatch and withheld levels with the striped box.
- **Do** theme the browser surfaces: selection in metric cyan at 32%, caret and focus in changed blue, scrollbars in contour-strong.

### Don't:
- **Don't** use a stratum colour for status, category, emphasis or text.
- **Don't** show a state colour where there is no state.
- **Don't** add shadows to surfaces that do not float; the system is flat.
- **Don't** round beyond 3 px except the live pill and the core sample's dome.
- **Don't** set prose or headings in mono.
- **Don't** load fonts or assets from a CDN; both faces are served from the app.
