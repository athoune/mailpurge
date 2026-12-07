# Mailpurge

Automated mailbox cleanup via IMAP. Deletes old emails based on declarative rules defined in `purge.yml`.

## Features

- **Automated purge**: Delete old emails based on sender, subject, or other IMAP search criteria
- **Declarative rules**: Configure purge rules in a simple YAML file
- **Headers cache**: Local cache of IMAP headers using LevelDB for fast offline analysis
- **Batch operations**: Efficient batch deletion with configurable batch size
- **Read-only mode**: Folders are opened in read-only mode when possible to preserve read/unread status

## Installation

```bash
poetry install
```

## Configuration

Set the following environment variables:

```bash
export IMAP="imap.gmail.com"
export LOGIN="your@email.com"
export PASSWORD="your-app-password"
```

## Usage

```bash
# Run purge + headers cache (default)
poetry run python -m mailpurge

# Run purge only
poetry run python -m mailpurge purge

# Run headers cache only
poetry run python -m mailpurge headers
```

## Purge Rules

The `purge.yml` file defines which emails to delete. Example:

```yaml
old: 10  # Default age in days

purge:
  INBOX:
    - FROM: "newsletter@example.com"
      old: 5  # Override default age
    - SUBJECT: "weekly digest"
  Spam:
    - FROM: "noreply@spam.com"
```

## Project Structure

```
mailpurge/
├── src/mailpurge/
│   ├── __main__.py          # Entry point with CLI argument parsing
│   ├── purge.py             # Email deletion engine
│   ├── headers.py           # IMAP headers cache with LevelDB
│   ├── mailing_to_epub.py   # Export mailing lists to EPUB
│   └── shadowland.py        # Plain text to HTML converter
└── purge.yml                # Purge rules configuration
```
