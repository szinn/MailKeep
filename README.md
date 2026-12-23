# MailKeep

An application to archive your IMAP folders

## Configuration

### `MAILKEEP__FRONTEND__BASE_URL`

The address people open MailKeep at. The default is `http://0.0.0.0:8080`.

If MailKeep is behind an HTTPS proxy, set this to the HTTPS address, for example
`https://mailkeep.example.com`. Browsers then never send the session cookie over plain
HTTP, so signing in works only over HTTPS. If you open MailKeep over plain HTTP instead,
the login form comes back without an error.
