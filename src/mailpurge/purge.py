#!/usr/bin/env python3
import os
from datetime import datetime, timedelta
from itertools import batched
from pprint import pprint

import yaml
from imapclient import IMAPClient

HEADERS = ["list"]
BATCH_DELETE_SIZE = 500


def flamer(server: IMAPClient, rules: dict, debug: bool = False) -> int:
    """Delete emails matching rules. Returns count of deleted messages.

    Args:
        server: Connected IMAP client
        rules: Configuration dict with 'old' (default days) and 'purge' (folder rules)
        debug: If True, print search and delete operations

    Returns:
        Total number of messages deleted
    """
    delta = timedelta(days=rules["old"])

    now = datetime.now()
    purged = 0

    for folder, rules in rules["purge"].items():
        select_info = server.select_folder(
            folder, readonly=True
        )  # Seen/Unseen flag should not me modified
        if debug:
            print("%d messages in INBOX" % select_info[b"EXISTS"])
        for purge in rules:
            if "old" in purge:
                age = timedelta(purge["old"])
            else:
                age = delta
            k, v = list(purge.items())[0]
            criteria = [k.upper(), v]
            for prefix in HEADERS:
                if k.lower().startswith(prefix):
                    criteria = ["HEADER", k, v]
                    break
            if k.find("-") != -1:
                criteria = ["HEADER", k, v]
            messages = server.search(criteria)
            if debug:
                print("search", criteria, len(messages))
            prunes = []
            for msgid, data in server.fetch(messages, ["ENVELOPE"]).items():
                if b"ENVELOPE" not in data:
                    continue
                envelope = data[b"ENVELOPE"]
                if (now - envelope.date) > age:
                    prunes.append(msgid)
            if debug:
                print("Purge", len(prunes), "messages")
            purged += len(prunes)
            select_info = server.select_folder(
                folder, readonly=False
            )  # I can delete a read only mail
            for batch in batched(prunes, BATCH_DELETE_SIZE):
                server.delete_messages(batch)
                exp = server.expunge()
                if debug:
                    print("expunge", exp)
            select_info = server.select_folder(
                folder, readonly=True
            )  # Back to read only
    return purged


def run():
    """Run the purge process from environment config.

    Requires IMAP, LOGIN, and PASSWORD environment variables.
    """
    assert os.getenv("IMAP"), "You need to set some ENVs"

    client = IMAPClient(os.getenv("IMAP"), use_uid=True, ssl=True)
    print(client.login(os.getenv("LOGIN"), os.getenv("PASSWORD")))
    print("Capabilities", client.capabilities())
    print("ID", client.id_())
    print("Quota", client.get_quota())
    print("Folders", client.list_folders())

    with open("purge.yml") as f:
        rules = yaml.safe_load(f)
    pprint(rules)

    purged = flamer(client, rules, debug=True)
    print(purged, "purged")
    client.logout()


if __name__ == "__main__":
    run()
