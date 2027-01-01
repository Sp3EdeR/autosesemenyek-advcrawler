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

- Feed events match existing drafts first: saved ID, then exact Title and Start, then an unambiguous same-title match if either side is undated.
- Sheet rows match the planned feed drafts (including new ones) and the remaining active Project drafts by exact summary/Title. An exact Start match takes priority. With no exact date match, a single undated candidate with that title can represent any number of remaining rows, without an ID. Unmatched rows each create a draft.
- A lone undated candidate can take a single matching row's Start. In a series (multiple matching rows or other same-title candidates), the fallback stays undated. A sheet-only fallback lists its matched occurrences in date order and leaves its Start, End, and Location unchanged.
- On the first synchronization round, an undated feed or draft item matched against a single
  sheet item receives that row's Start date. If more sheet items with the same summary or Title
  are added later, that now-dated draft no longer matches their undated fallback criteria; each
  additional sheet item gets a new draft instead.
- Existing project IDs are never changed or cleared.
- Feed events save their ID in the Project `ID` field when it is empty. Sheet-only rows do not assign an ID.
- Multiple non-expired project drafts with the same Title and Start are rejected.

## Synchronization behavior

- Spreadsheet matches and sheet-only items become `Prepublished`, unless already `Done`. A feed draft with a spreadsheet match also gets the spreadsheet notice in its description.
- `Prepublished` drafts with no current spreadsheet match become `Done`, even if they still match the feed.
- `Todo` drafts with no feed or spreadsheet match become `Old` only if they have a saved feed ID. Unmanaged `Todo` drafts are left unchanged.
- Existing `Done` status has priority and is preserved.
- Spreadsheet-only items are excluded from the email/report.
- All drafts dated at least 14 days ago are deleted without identity checks or matching,
  including manually created and untitled drafts. Expiry uses `End` when valid, otherwise `Start`.
- The editable description section above the unique divider is preserved.
- Sheet descriptions contain the sheet note, optional `Forrás: url`, and optional comment.
- Existing user notes are preserved while generated content is refreshed.

## Failure safety

Input read errors, project schema errors, GraphQL HTTP errors, GraphQL errors, and duplicate managed IDs on non-expired drafts fail the action. Mutations run in batches of 20; a failed batch stops the run.
