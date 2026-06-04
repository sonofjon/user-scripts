# Plan: Column-position-based blank-line handling

## Problem

pdftotext -layout sometimes emits blank lines within a table. Since a blank
line normally ends the current table, the remaining rows are silently
dropped. The current solution (shape-based tests --row-gaps and --row-ratio)
addresses this by inspecting the visual texture of the next non-blank line.
This plan describes an alternative approach that uses the table's own known
column positions as the discriminator instead.

## Goal

Add a column-position-based statistical check as an alternative to the
current shape-based tests in `extract_pdf_text_tables.py`.

## Prerequisite

**Known Limitation 1 must be resolved first.**

When `--merge-tables` is used, `col_starts` on continuation pages are
currently inferred from the first header found on that page, which belongs
to a different table. If the inferred positions are wrong, the column-
position check would use incorrect positions, causing body text to be
absorbed into the table or table rows to be dropped.

The blank-line fix described below is only reliable once col_starts are
always correct for the rows being tested.

## Proposed solution

When a blank line is encountered inside a table, buffer it. For each
subsequent non-blank line, apply the following statistical check using the
current table's col_starts:

For each column position col_pos in col_starts, check two criteria:

  (a) Character criterion: the character at col_pos is non-whitespace
      (the column has content on this line).
  (b) Padding criterion: the character at col_pos - 1 is whitespace
      (there is inter-column padding just before this column).

Count the number of criteria fulfilled across all columns and divide by
the total number of criteria checked (2 * number of columns). If the
ratio exceeds a threshold (e.g. 0.5), treat the line as a table row and
keep the table open. Otherwise close the table.

The space-before-column check (b) adds discrimination against long body
text lines where a word landing at a column position would typically not
have a space immediately before it. However, this refinement is weaker
for short lines (labels, headings) that end before most column positions,
since those positions are simply absent rather than failing the check.

## Advantages over current shape-based approach

- Uses the table's own column structure as the discriminator, which is
  more specific than a generic visual heuristic.
- Expected to outperform the shape-based approach in accuracy once
  col_starts are reliable.

## Flags

The threshold should be configurable. A --row-cols T flag (default e.g.
0.5) would control the threshold. --no-row-cols would disable it. The
existing --row-gaps and --row-ratio flags remain available, and all three
tests are combined with OR logic.

## Files affected

- `extract_pdf_text_tables.py`: new check function, updated parse_tables,
  updated CLI flags, updated docstring.
