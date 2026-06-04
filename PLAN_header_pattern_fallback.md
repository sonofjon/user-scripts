# Plan: Optional header-pattern guided fallback

## Purpose

This plan captures a document-guided fallback idea for
`extract_pdf_tables.py`.

Unlike the local text-line fallback plan, this approach explicitly accepts
user knowledge about the expected header shape. It is less generic, but it may
be a practical recovery mode if a more general solution is not found.

This should be treated as a secondary option, not the preferred first
implementation.

## Context and motivation

The current failure mode is that pdfplumber sometimes reconstructs the wrong
cell grid for a raw table. In sample 2, that produced:

```text
['Term', 'Typ', 'Storlek St', 'art Slut', 'Beskrivning', 'Kommentar']
```

instead of:

```text
['Term', 'Typ', 'Storlek', 'Start', 'Slut', 'Beskrivning', 'Kommentar']
```

If the user already knows what the header is supposed to look like, that
knowledge can guide repair of a broken raw table.

The related precedent in this repository is
`extract_pdf_text_tables.py`, which already accepts a header-driven flag:

- `--header-pattern`

This plan explores a similar opt-in concept for `extract_pdf_tables.py`.

## Scope

### In scope

- Add an optional user-supplied header pattern
- Use it only as a repair aid for suspicious raw tables
- Keep the current extractor as the default behavior

### Out of scope

- Making header guidance mandatory
- Pretending this is a fully generic PDF-table solution

## Core idea

Add an optional flag such as:

```text
--header-pattern
```

The user would provide either:

- a comma-separated sequence of literal header cells, or
- a regex-based pattern compatible with this script's design

The script would then use that information to:

1. identify when a raw table's first row looks like a broken version of the
   expected header
2. guide local reconstruction of the table

## Why this may still be worth keeping

- It is explicit
- It is user-controlled
- It is easier to reason about than a hidden document-specific heuristic
- It may be enough for known PDF families with stable schemas

## Why it is less generic

This approach depends on external schema knowledge supplied by the user.

That means:

- extraction quality depends on the user knowing the intended header
- the fix is no longer derived from the PDF alone
- it becomes a guided extraction mode rather than a purely generic extractor

The flag itself does not make the script less generic. What makes the solution
less generic is relying on the flag as part of the repair path.

## Possible trigger

Only run the guided fallback when all of these are true:

1. the user supplied `--header-pattern`
2. the raw table's first row appears header-like
3. the first row does not match the expected header
4. the first visual text line inside the table bbox appears compatible with
   the supplied pattern

This keeps the fallback narrow and opt-in.

## Possible implementation direction

### 1. Parse the user-supplied header pattern

Possible representations:

- literal comma-separated cells
- regex per cell
- a single regex that can be aligned against the first visual line

The simplest version is probably a comma-separated list of expected header
cells, with regex support added only if needed.

### 2. Detect suspicious raw tables

For each raw table:

1. inspect its first extracted row
2. compare it with the expected header pattern
3. if it mismatches but still looks like a damaged header, mark it as a repair
   candidate

### 3. Use the first visual text line to derive columns

This plan can still reuse the text-line reconstruction idea from the more
general fallback plan. The difference is that the supplied header pattern can
be used to confirm:

- which first visual line is actually the header
- how many columns should exist
- whether the rebuilt result is acceptable

### 4. Rebuild rows locally

Same general mechanism as the text-line fallback:

- crop to the table bbox
- extract words
- group into visual lines
- derive column positions
- rebuild rows

But here the header pattern helps validate or steer the rebuild.

## Benefits

- Clear user intent
- Easier to debug
- Easier to constrain for known document families
- Potentially easier to score rebuilt candidates

## Drawbacks

### 1. Not generic

This will not be a general PDF-table repair mechanism.

### 2. More CLI complexity

It adds another concept to the script's interface.

### 3. Risk of overfitting to known schemas

If the implementation leans too hard on a specific header, it may become hard
to maintain or to reason about for other PDFs.

## When to choose this plan

Choose this plan if:

- the general text-line fallback proves too hard to make robust without extra
  guidance
- the main target is a known PDF family with stable headers
- an opt-in guided mode is acceptable

Do not choose this plan first if the goal is still to keep
`extract_pdf_tables.py` as generic as possible.

## Suggested implementation steps

1. Define the exact CLI shape for `--header-pattern`
2. Decide whether the pattern is literal cells, regex cells, or both
3. Add detection logic for broken header rows against the supplied pattern
4. Reuse local text-line reconstruction inside suspicious table bboxes
5. Validate on sample 2 and on at least one more known broken table
6. Ensure the normal path remains unchanged when the flag is omitted

## Validation

### Must pass

- when `--header-pattern` is not supplied, current behavior is unchanged
- when supplied for the target PDF family, broken headers can be detected more
  reliably
- repaired output restores the intended header structure on reproduced failure
  cases

### Nice to have

- support regex cells only if literal matching proves too weak

## Decision status

Keep this as a secondary fallback candidate.

It is worth revisiting if:

- the more general local text-line fallback fails or becomes too brittle
- the practical goal shifts toward "support this document family well" rather
  than "stay as generic as possible"
