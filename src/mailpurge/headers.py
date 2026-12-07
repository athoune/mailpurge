#!/usr/bin/env python3

import os
from datetime import date
from email.header import Header
from email.message import Message
from email.parser import BytesParser
from typing import Iterator, Tuple

import orjson
import plyvel
from imapclient import IMAPClient


def iterate_per_year(
    client: IMAPClient, start: int = 2000, stop: int = 2026
) -> Iterator[Tuple[int, list[int]]]:
    """Iterate through IMAP messages grouped by year.

    Args:
        client: Connected IMAP client
        start: Start year (inclusive)
        stop: Stop year (inclusive)

    Yields:
        Tuple of (year, list of message IDs) for each year with messages
    """
    for year in range(start, stop + 1):
        messages = client.search(
            ["BEFORE", date(year + 1, 1, 1), "SINCE", date(year, 1, 1)]
        )
        if len(messages) == 0:
            continue
        print("# messages", len(messages))
        if len(messages) == 1:
            print("debug", type(messages[0]))
        yield year, messages


def default(obj):
    """JSON serializer for email header objects.

    Args:
        obj: Object to serialize (Header, Message, or other)

    Returns:
        Serialized representation of the object
    """
    if isinstance(obj, Header):
        return str(obj)
    if isinstance(obj, Message):
        return [(k.lower(), default(v)) for k, v in obj.items()]
    return obj


class HeadersCache:
    """Local cache of IMAP headers using LevelDB.

    Provides lazy fetching with automatic cache population.
    Stale entries are removed during sync.
    """

    def __init__(self, client: IMAPClient, path: str = "./headers.cache"):
        self.db = plyvel.DB(path, create_if_missing=True)
        self.client = client

    def sync(self, start: int = 2000):
        """Sync all IMAP messages with local cache, removing stale entries.

        Args:
            start: Start year for sync (default 2000)
        """
        old = {int(i) for i in self.db.iterator(include_value=False)}
        fresh = set()
        for year, messages in iterate_per_year(self.client, start=start):
            print("Year:", year, "messages", len(messages))
            for m in self[messages]:
                pass  # just drain the iterator
            for m in messages:
                if m in old:
                    old.remove(m)
                else:
                    fresh.add(m)
        print("old", len(old))
        print("fresh", len(fresh))
        with self.db.write_batch() as wb:
            for o in old:
                wb.delete(str(o).encode())

    def __getitem__(self, ids) -> Iterator:
        """Lazy fetch headers by ID. Uses cache, fetches missing on demand.

        Args:
            ids: List of message IDs to fetch

        Yields:
            Tuple of (message_id, headers_dict) for each message
        """
        todo = []
        parser = BytesParser()

        for id_ in ids:
            r = self.db.get(str(id_).encode())
            if r is None:
                todo.append(id_)
            else:
                yield id_, orjson.loads(r)

        while len(todo):
            size = min(len(todo), 100)
            ids = todo[:size]
            wb = self.db.write_batch()
            for msgid, data in self.client.fetch(ids, ["RFC822"]).items():
                if msgid is None:
                    continue
                email = parser.parsebytes(text=data[b"RFC822"], headersonly=True)
                headers = orjson.dumps(email, default=default)
                wb.put(str(msgid).encode(), headers)
                yield msgid, orjson.loads(headers)
            todo = todo[size:]
            wb.write()


def run():
    """Run the header sync process from environment config.

    Requires IMAP, LOGIN, and PASSWORD environment variables.
    """
    assert os.getenv("IMAP"), "You need to set some ENVs"

    client = IMAPClient(os.getenv("IMAP"), use_uid=True, ssl=True)
    print(client.login(os.getenv("LOGIN"), os.getenv("PASSWORD")))
    client.select_folder("INBOX")
    cache = HeadersCache(client)
    cache.sync()
    client.logout()


if __name__ == "__main__":
    run()
