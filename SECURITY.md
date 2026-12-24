# Security Policy

## Reporting a Vulnerability

Please report suspected vulnerabilities privately using the
[GitHub security advisory form](https://github.com/etcd-io/bbolt/security/advisories/new),
not in a public issue or pull request.

For the process followed after a report is received, see the etcd
[security policy](https://github.com/etcd-io/etcd/blob/main/security/README.md).

## Threat Model

bbolt treats the database file as **trusted input**. The following are out of
scope and are not considered vulnerabilities:

- Crashes, panics, hangs, or other errors that happen when opening or reading a
  malformed, crafted, or otherwise untrusted database file.
- Any problem that can only be triggered by modifying the database file
  directly, or by otherwise tampering with the file or its mapped memory
  outside of bbolt.

`Tx.Check` and `bbolt check` are consistency checks. They are read-only and
are not a validation step that makes an untrusted file safe to open.

## Requirements for Reports

This applies to every report, including security reports and regular issues.
To be actionable, a report must include one of the following:

- A Go test or program that uses **only bbolt's public API**.
- Step-by-step manual steps that use only the public API or the `bbolt`
  command line tool.

The reproducer **must not modify the database file directly**.

Reports that do not include a reproducer may be closed.

### Suspected corruption that cannot be reproduced

Some failures cannot be reproduced through the API alone, for example a
corrupted file from production after a power loss, or behaviour specific to a
storage device or filesystem. These are handled as needing more information
rather than being closed right away. Please include:

- The bbolt version, and the version of any application embedding it.
- The OS, the filesystem, and the storage setup.
- The output of `bbolt check`.
- The database file, if you can share it.
- What happened before the corruption was noticed, such as a crash or power
  loss.

Without a reproducer these reports are investigated on a best-effort basis
and are not treated as confirmed bugs. If no further information arrives after
a reasonable time, they may be closed.
