# Plan: Local text-line fallback for broken raw tables

## Purpose

This plan captures a possible code-level fix for `extract_pdf_tables.py`
after broader pdfplumber `table_settings` exploration failed to repair a
representative bad table in
`Bolagsverket postbeskrivning dokumentation - sample 2.pdf`.

The idea is to keep pdfplumber's current table extraction as the primary
path, but add a local fallback for raw tables whose cell grid is clearly
broken. The fallback would rebuild rows from text positions inside that one
table's bounding box instead of trusting pdfplumber's cell boundaries.

This is the more general of the two candidate solutions discussed so far.

## Context and evidence

### Current script behavior

- `extract_pdf_tables.py` uses `page.extract_tables(table_settings)`.
- Raw tables are collected page by page.
- `merge_split_tables` then merges continuation tables by comparing the first
  row of each raw table with the previous merged table's first row.

### Failure mode already reproduced

Using:

```text
python extract_pdf_tables.py -dd -m -s snap_x_tolerance=6 \
  "Bolagsverket postbeskrivning dokumentation - sample 2.pdf"
```

sample 2 reproduces a bad raw table on local page 4:

```text
['Term', 'Typ', 'Storlek St', 'art Slut', 'Beskrivning', 'Kommentar']
```

instead of the expected 7-column first row:

```text
['Term', 'Typ', 'Storlek', 'Start', 'Slut', 'Beskrivning', 'Kommentar']
```

### What was already tried and failed

The following settings exploration did not produce a winner for that bad
table:

- `vertical_strategy`: `lines`, `lines_strict`
- `horizontal_strategy`: `lines`, `lines_strict`
- generic and x-specific variants of:
  - `snap_tolerance`
  - `join_tolerance`
  - `intersection_tolerance`
- `edge_min_length`
- `edge_min_length_prefilter`
- focused `vertical_strategy="explicit"` attempts

Conclusion from this pass:

- a settings-only fix has not been demonstrated for the reproduced bad table
- the next reasonable step is a code-level fallback

### Why this idea exists

The bad table's line-based cell grid is wrong, but the text inside the table
is still usable. In the cropped bad-table region, `extract_words()` already
sees:

- the first visible line as separate words:
  - `Term Typ Storlek Start Slut Beskrivning Kommentar`
- the first data line as separate words:
  - `HU-OVRAD Text 320 70 389 ...`

So the information needed to rebuild rows appears to exist in the text layer,
even when the tablefinder cell grid is broken.

## Scope

### In scope

- Add a local fallback for suspicious raw tables only
- Use the raw table's own bbox
- Use text positions from `extract_words()` inside that bbox
- Rebuild rows for that one table

### Out of scope

- Replacing the entire extractor with a text-based parser
- Requiring user-supplied schema information
- Solving every possible PDF table layout

## Proposed algorithm

### 1. Keep current extraction as the primary path

Do not change the first-pass extraction flow:

1. `extract_tables()` gathers raw tables from pdfplumber
2. raw tables are cleaned for empty rows
3. later logic still works from the resulting raw table list

### 2. Detect suspicious raw tables

Do not use the earlier document-specific trigger "first cell is `Term`".

Instead, detect disagreement between:

- the raw table's extracted first row from pdfplumber's cell grid, and
- the first visible text line inside that raw table's bbox

Candidate trigger shape:

1. crop to the raw table bbox
2. call `extract_words()` on the cropped region
3. group words into visual lines by their `top` coordinate
4. compare:
   - the number of cells in the raw table's first row
   - the number of word groups on the first visual line
5. if the first visual line strongly suggests a different column structure
   than the raw row, mark the table as suspicious

This keeps the trigger tied to information in the table itself, not to a
hardcoded expected header string.

### 3. Build a column template from the first visual line

For a suspicious raw table:

1. take the first visual text line in the cropped table
2. sort its words by x position
3. use each word's `x0` as a column start

Example from the reproduced bad table:

```text
Term        -> 70.56
Typ         -> 158.76
Storlek     -> 196.92
Start       -> 241.68
Slut        -> 275.28
Beskrivning -> 305.04
Kommentar   -> 580.92
```

These x positions become the local column template.

### 4. Rebuild rows from words

Still inside the cropped table:

1. group words into visual lines by `top`
2. for each line, assign each word to the interval between consecutive
   column starts
3. join words within the same line and same column with spaces
4. detect continuation lines and append them to the previous row

Important detail:

- words should be assigned by column interval, not by vague "nearest column"
- this is less brittle than nearest-neighbor assignment

### 5. Replace only that raw table

If the rebuilt version is clearly better than the original raw table, replace
only that one raw table's `rows` with the rebuilt rows before merge logic
runs.

Possible quality checks:

- rebuilt first line has more columns than the broken raw first row
- rebuilt rows are not empty
- rebuilt output looks internally consistent across the first few rows

## Why this is more general than a header-pattern fix

- It does not require `--header-pattern`
- It does not require a known header string
- It uses the first visible text line of the table itself
- It can, in principle, work for any table where:
  - pdfplumber finds the table bbox
  - the first visible line is a usable column template
  - the text layer is intact

This is still not guaranteed to solve arbitrary PDFs, but it is much less
document-specific than a hardcoded or user-supplied expected header.

## Risks

### 1. First visible line may not be a header

If the first visible text line in the cropped table is already a body row,
then using it as the column template could be wrong.

### 2. Wrapped text may complicate line grouping

Comment fields often wrap across multiple lines. Continuation detection will
need careful rules.

### 3. Column intervals may still be ambiguous

If words sit very near a boundary, interval assignment may still misplace
them.

### 4. Bbox quality matters

This fallback still depends on pdfplumber giving a reasonable raw table bbox.
If the bbox itself is badly wrong, the fallback may fail.

## Minimum prototype

Before implementation in the script, prove the idea on sample 2:

1. crop the reproduced bad raw table bbox
2. group words into visual lines
3. derive column starts from the first visual line
4. rebuild rows by column interval
5. compare the rebuilt rows with the raw broken table

This prototype was partially done in ad hoc analysis and produced:

```text
['Term', 'Typ', 'Storlek', 'Start', 'Slut', 'Beskrivning', 'Kommentar']
['HU-OVRAD', 'Text', '320', '70', '389',
 'Ovriga registeruppgifter pa ett foretag (fritext)',
 'For SE, SCE och EGTS finns uppgift om ...']
['FILLER', 'Text', '11', '390', '400', '', '']
```

The future implementation should reproduce that result inside the script in a
clean and testable way.

## Suggested implementation steps

1. Add a helper to extract words from a cropped table bbox
2. Add a helper to group words by visual line
3. Add a helper to derive column starts from the first line
4. Add a helper to rebuild rows by column interval
5. Add a conservative trigger for suspicious raw tables
6. Add a scoring or guard check before replacing the raw rows
7. Re-run the sample 2 bad table and compare before/after output
8. Re-run broader samples to ensure existing good tables are unchanged

## Validation

### Must pass

- sample 2 bad local page 4 table rebuilds to 7 columns
- existing good tables in sample 2 remain unchanged
- no regression in current debug output

### Nice to have

- test on at least one failure with extra empty columns, not just the
  `Storlek St` / `art Slut` split case

## Decision status

This is a viable candidate for implementation.

It is the best current general-direction idea because it:

- avoids more unproductive global settings sweeps
- avoids requiring a user-supplied header pattern
- uses information already present in the bad table region

It should be the first code-level solution attempted if work resumes.
