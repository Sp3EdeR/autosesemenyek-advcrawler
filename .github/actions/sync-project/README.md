# sync-project

Synchronizes the feed snapshot and the `events` spreadsheet tab into a GitHub Project.

## Inputs

| Input | Requirement |
| --- | --- |
| `events_file` | JSON array of wrapped future feed events, prepared upstream |
| `project_token` | Fine-grained token with Project read/write access |
| `project_owner` | User or organization owning the Project |
| `project_number` | Project number |
| `report_file` | Output path; defaults to `sync-report.json` |

The action runs on Node 24 without third-party packages.

## Required Project schema

| Field | Type / values |
| --- | --- |
| `Start`, `End` | `DATE` |
| `Location`, `ID` | `TEXT` |
| `Status` | Single select with at least `Todo`, `Old`, `Done`, `Prepublished` |

Only draft issues are synchronized. Archived items and issues are untouched.

## Event sources

The spreadsheet must contain `summary`, `dtstart`, `dtend`, `location`, `url`, and `comment` columns. `summary` and `dtstart` are required; other values are optional. Duplicate rows with the same summary and start date fail at load time, even if they would later be filtered out. Only rows starting today or later, or ending today or later, are synchronized.

Feed formatting and freshness are handled upstream, and the spreadsheet validates its inputs. The feed provides a title and start date, except for incomplete `google_evt` records. Feed duplicates with the same summary and start date fail the action.

## Matching and identities

- Matching normally uses the event summary and draft Title, with Start to distinguish dates.
- An event from `events_file` matches an existing draft by saved ID before matching by Title and Start. This override applies only to feed-to-project matching. Spreadsheet rows have no project ID to match on.
- When both sides are dated, Start must match even if the title is unique.
- A single undated item is reconciled with a single same-title dated source.
- One undated feed event may match multiple same-summary sheet rows by title without creating extras.
- Existing project IDs are never changed or cleared.
- Drafts created from the spreadsheet receive a sheet marker, but no Project ID field value or
  event ID marker in their description.
- Multiple non-expired project drafts with the same Title and Start are rejected.

## Synchronization behavior

- Spreadsheet matches and sheet-only items become `Prepublished`, unless already `Done`.
- Absent managed `Todo` items become `Old`; absent managed `Prepublished` items become `Done`.
  A saved feed ID or explicit `sync-project:sheet-v1` body marker identifies managed drafts.
  Manually created drafts with no matching feed or sheet item and no marker are left unchanged.
- Existing `Done` status has priority and is preserved.
- Spreadsheet-only items are excluded from the email/report.
- All drafts dated at least 14 days ago are deleted without identity checks or matching,
  including manually created and untitled drafts. Expiry uses `End` when valid, otherwise `Start`.
- The editable description section above the unique divider is preserved.
- Sheet descriptions contain the sheet note, optional `Forrás: url`, and optional comment.
- Existing user notes are preserved while generated content is refreshed.

## Failure safety

Input read errors, project schema errors, GraphQL HTTP errors, GraphQL errors, and duplicate managed IDs on non-expired drafts fail the action. Mutations run in batches of 20; a failed batch stops the run.
