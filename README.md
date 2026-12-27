# MailKeep

An application to archive your IMAP folders

## Configuration

### `MAILKEEP__FRONTEND__BASE_URL`

The address people open MailKeep at. The default is `http://0.0.0.0:8080`.

If MailKeep is behind an HTTPS proxy, set this to the HTTPS address, for example
`https://mailkeep.example.com`. Browsers then never send the session cookie over plain
HTTP, so signing in works only over HTTPS. If you open MailKeep over plain HTTP instead,
the login form comes back without an error.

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
