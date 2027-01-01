# MailKeep

An application to archive your IMAP folders

## Configuration

### `MAILKEEP__FRONTEND__BASE_URL`

The address people open MailKeep at. The default is `http://0.0.0.0:8080`.

If MailKeep is behind an HTTPS proxy, set this to the HTTPS address, for example
`https://mailkeep.example.com`. Browsers then never send the session cookie over plain
HTTP, so signing in works only over HTTPS. If you open MailKeep over plain HTTP instead,
the login form comes back without an error.

## Health checks

These addresses need no sign-in. Each returns status 200 if all is well.

| Address    | Fails with status 503 if                                                          | Use it for            |
| ---------- | --------------------------------------------------------------------------------- | --------------------- |
| `/healthz` | Never: it answers as long as the server runs                                      | Restarting MailKeep   |
| `/readyz`  | The database can't be read, so no page works                                      | Holding back requests |
| `/statusz` | The database or the mail storage doesn't work, for example because a disk is full | Alerts                |

A problem shows after it has lasted about 2 minutes. The log has the details. Don't use
`/statusz` to restart MailKeep, because a restart doesn't fix these problems.

## If MailKeep doesn't find its mail

At every start, MailKeep looks for some of the messages that it has stored. If it finds none,
it doesn't start, so that new mail doesn't end up on the wrong disk. Usually the storage isn't
mounted, or `MAILKEEP__STORAGE_PATH` names another folder. Correct that and start MailKeep again.

If you're moving the storage, copy all of it before you start MailKeep.

If the stored mail is really lost and you want to go on without it, first make sure that the
right storage is mounted. Then create an empty file named `mailkeep-accept-storage` in the
storage folder, beside `raw` and `attachments` if they exist, and start MailKeep. Old messages
stay in the list, but can't be opened.

## Mail left behind by deleted accounts

Deleting an account also deletes its stored mail. If that failed, or the account was deleted
by an older version of MailKeep, the mail is still in storage. To see what is left:

```sh
mailkeep leftovers
```

This changes nothing, and the server can keep running. With Docker:

```sh
docker exec -it <container> /app/mailkeep leftovers
```

To delete the mail of a deleted account for good, name it by the ID from the list. The
command asks first, and then the server deletes the files:

```sh
mailkeep leftovers --delete A_KYW2RCUH7U6FW
```

With Docker:

```sh
docker exec -it <container> /app/mailkeep leftovers --delete A_KYW2RCUH7U6FW
```

If a cleanup is still waiting, MailKeep tries it again by itself, at least once a day. To try at
once, restart the server.

If the server runs in Docker, always use the `docker exec` form. Running the command outside
the container could damage the database.

Dates in the list are in UTC. Without Docker, run the command as the same user and with the
same `MAILKEEP__METADATA_PATH` and `MAILKEEP__STORAGE_PATH` as the server.

MailKeep finds out from its database which accounts were deleted. In these cases that can be
wrong, and you could delete mail that is still in use:

- **Restoring a database:** stop the server, then move the old `mailkeep.db`, `mailkeep.db-wal`
  and `mailkeep.db-shm` (those that exist) to another folder, all together. Only then put the
  backup in place, with its own `-wal` file if one was saved with it. If an old `-wal` file
  stays beside the backup, or the server keeps running, an account added after the backup can
  look deleted. Keep the old files until you know that the backup works. If you have ever
  restored one another way, don't use `--delete` for an account that you don't remember deleting.
- **Two servers that share storage**, where one's database began as a copy of the other's: an
  account deleted on one server looks deleted there, even if the other still uses it. Don't
  use `--delete` in this setup.
- **A damaged or edited database:** if accounts are missing from it, they look deleted.
  Restore a backup of the database before you use `--delete`.

## Checking stored mail

To check that every stored message and attachment can still be read, run:

```sh
mailkeep check
```

With Docker:

```sh
docker exec -it <container> /app/mailkeep check
```

This changes nothing, and the server can keep running. It reads all stored mail, so it can take
hours on a large archive. After an upgrade, wait until every account has synced, because
MailKeep may repair some files by itself.

Without Docker, run the command as the same user and with the same settings as the server,
including `MAILKEEP__ENCRYPTION_SECRET`. The list can show senders and subjects from every
account, so take care where you save it.
