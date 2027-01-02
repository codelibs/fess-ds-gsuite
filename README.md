G Suite Data Store for Fess
[![Java CI with Maven](https://github.com/codelibs/fess-ds-gsuite/actions/workflows/maven.yml/badge.svg)](https://github.com/codelibs/fess-ds-gsuite/actions/workflows/maven.yml)
==========================

## Overview

G Suite Data Store is an extension for Fess Data Store Crawling. It crawls Google Drive
and turns each file into a document.

## Installation

Install it from the Fess admin UI, under System > Plugin, or place the jar
manually:

1. Download `fess-ds-gsuite-X.X.X.jar` from the
   [CodeLibs repository](https://maven.codelibs.org/release/org/codelibs/fess/fess-ds-gsuite/)
   (15.7.0 and earlier are on
   [Maven Central](https://repo1.maven.org/maven2/org/codelibs/fess/fess-ds-gsuite/)).
2. Copy it to `$FESS_HOME/app/WEB-INF/plugin` (`/usr/share/fess/app/WEB-INF/plugin`
   for a package install).
3. Restart Fess.

## Upgrading

See [UPGRADING.md](UPGRADING.md) for the steps an upgrade may need.

## Breaking Changes in 15.9

A configuration written for 15.8 or earlier does not carry over unchanged. Read this
section before upgrading.

1. **`crawl_target` now defaults to `shared_drives`, and every target other than `legacy`
   requires `impersonate_user`.** An existing configuration that sets neither one fails at
   startup. Set `crawl_target=legacy` to keep the previous behaviour.
2. **The default OAuth scope is narrowed** to
   `https://www.googleapis.com/auth/drive.readonly`. Update the domain-wide delegation
   entry in the Google Workspace admin console to match, or set `scopes` explicitly.
3. **`crawl_target=users` and `crawl_target=both` additionally require**
   `https://www.googleapis.com/auth/admin.directory.user.readonly` in `scopes`. It is
   validated at startup.
4. **The indexed URL is now `webViewLink`** rather than `webContentLink`. Documents
   indexed by an earlier version keep their old URL, so re-crawl.
5. **`default_permissions` is a fallback, not an addition.** It applies only when the
   Drive ACL resolves to nothing; it is no longer merged into a non-empty ACL.
6. **Link-only sharing no longer grants a search role.** A `domain` or `anyone`
   permission with `allowFileDiscovery=false` is ignored.
7. **A document whose ACL resolves to nothing is skipped** rather than indexed with no
   role at all. Set `default_permissions` to index those documents instead.
8. **`fields` no longer defaults to `*`.** The default is an explicit projection, and a
   field outside it is null in the script context. Set `fields=*` to restore the previous
   behaviour.
9. **Google Docs are exported as Markdown and Google Sheets as TSV**, instead of plain
   text and CSV. Re-crawl to reindex the content.
10. **`refresh_token_interval` is ignored** and logs a warning. Access tokens are
    refreshed by google-auth-library.
11. **Google Forms and Google Sites are indexed as metadata only**, instead of producing
    a crawl error for each file.

## Getting Started

### Parameters

```
private_key=-----BEGIN PRIVATE KEY-----\n<BASE64 PRIVATE KEY>\n-----END PRIVATE KEY-----\n
private_key_id=<PRIVATE KEY ID>
client_email=<SERVICE ACCOUNT>@<PROJECT>.iam.gserviceaccount.com
impersonate_user=admin@example.com
crawl_target=shared_drives
```

The first three keys correspond to the keys of the JSON credentials of your service
account. `impersonate_user` is the Google Workspace admin account the service account
impersonates through domain-wide delegation; it is required unless `crawl_target=legacy`.

#### Authentication

| Parameter | Default | Description |
| --- | --- | --- |
| `private_key` | (required) | Private key of the service account, PEM with escaped newlines |
| `private_key_id` | (required) | Private key ID of the service account |
| `client_email` | (required) | Service account email address |
| `scopes` | `https://www.googleapis.com/auth/drive.readonly` | OAuth scopes, comma separated |
| `impersonate_user` | (none) | Admin account to impersonate. Required unless `crawl_target=legacy` |
| `refresh_token_interval` | (ignored) | Accepted but ignored; logs a warning |

#### Crawl scope

| Parameter | Default | Description |
| --- | --- | --- |
| `crawl_target` | `shared_drives` | `legacy`, `shared_drives`, `users` or `both` |
| `user_query` | (none) | Admin SDK `users.list` query. Used by `users` and `both` |
| `query` | (none) | Drive API search query |
| `corpora` | `allDrives` | Used by `crawl_target=legacy` only |
| `spaces` | (none) | Used by `crawl_target=legacy` and `users` only |
| `fields` | explicit projection | File field projection. Set `*` to request every field |

A custom projection that lists `permissions(...)` must keep `view` inside it; without it, permissions of a
view such as `view=metadata` become roles.

#### Access control

| Parameter | Default | Description |
| --- | --- | --- |
| `default_permissions` | (none) | Roles used when a file resolves to an empty ACL, comma separated |
| `domain_permission_format` | `{group}{domain}` | Role format applied to a `type=domain` permission |

The roles resolved from the Drive ACL reach a document only through the script below, which also
replaces the crawl config's **Permissions** field with them. Without it, only that field applies,
and the crawl logs a WARN.

```
role=file.roles
```

A shared drive item in or under a folder with
[limited access](https://developers.google.com/workspace/drive/api/guides/limited-expansive-access) gets the
roles of the nearest such folder instead of those of the shared drive, plus its own direct permissions.
Permissions that only show such a folder without its content (`view=metadata`) grant no role. To find the
folders, the crawl calls `files.get` once for every folder above the crawled items, and
`permissions.list` once for every folder with limited access. If one of these folders cannot be read, the
items under it are not indexed and `default_permissions` is not used for them; if Drive refuses the
request, their indexed documents are deleted as well.

If Drive does not show a parent folder, for example for an item shared with someone who is not a member of
the shared drive, the item gets only its direct permissions. When that leaves no role,
`default_permissions` applies, and without it the item is skipped and its indexed document is deleted.

Limitations: a direct share on a folder between the folder with limited access and the file is not picked
up, and a changed restriction applies to search results only after the next full crawl.

With `users` or `both`, Drive gives the permissions of a My Drive file only to a user who can share it,
so the roles are taken from the copy of such a user. A file that no crawled user can share gets its
owners and the crawled users who listed it; readers through a group, a domain or anyone with the link
are not known for it. In an incremental crawl, only the users whose change feeds report the file count,
and the users listed in full again (a new user, or one whose change feed or earlier listing failed). When
only some of its readers report the file in this way, the others do not find it until a later change that
their feeds report, or the next full walk.

#### Performance

| Parameter | Default | Description |
| --- | --- | --- |
| `number_of_threads` | `1` | Parallel file processing threads |
| `thread_pool_timeout_seconds` | `60` | Shutdown wait of the thread pool, in seconds. The crawl fails if it expires |
| `page_size` | `1000` | Page size of `files.list` and `changes.list`, capped at 1000 |
| `permission_page_size` | `100` | Page size of `permissions.list` and `drives.list`, capped at 100 |
| `max_size` | `10000000` | Maximum file size to index, in bytes |
| `max_cached_content_size` | `1048576` | Content size kept in memory before spooling to disk, in bytes |

#### Retry

| Parameter | Default | Description |
| --- | --- | --- |
| `max_retries` | `5` | Retry budget for 429, quota 403 and 5xx responses |
| `retry_initial_interval_ms` | `1000` | Initial exponential back-off wait, in milliseconds |
| `max_backoff_ms` | `32000` | Upper bound of a single back-off wait, in milliseconds |

#### Network

| Parameter | Default | Description |
| --- | --- | --- |
| `read_timeout` | `20000` | HTTP read timeout, in milliseconds |
| `connect_timeout` | `20000` | HTTP connect timeout, in milliseconds |
| `proxy_host` | (none) | Proxy server host name |
| `proxy_port` | (none) | Proxy server port. Applied only together with `proxy_host` |
| `proxy_username` | (none) | Proxy user name |
| `proxy_password` | (none) | Proxy password |

#### Filtering

| Parameter | Default | Description |
| --- | --- | --- |
| `ignore_folder` | `true` | Skip folders |
| `ignore_error` | `true` | Continue the crawl when a file fails |
| `supported_mimetypes` | `.*` | MIME types to index, comma separated regexes |
| `include_pattern` | (none) | Regex of URLs to index |
| `exclude_pattern` | (none) | Regex of URLs to skip |

For files other than Google native formats, a download or extraction failure is recorded as a failure URL only if both `ignore_error` and `crawler.ignore.content.exception` in Fess's `fess_config.properties` (default `true`) are `false`; otherwise the file is indexed with empty content and a warning is logged. A download which fails in a way that may not happen again is not indexed and fails the crawl instead, see [Listings and permissions which cannot be read](#listings-and-permissions-which-cannot-be-read).

#### Incremental crawling

| Parameter | Default | Description |
| --- | --- | --- |
| `incremental` | `false` | Crawl only the Drive change feed |
| `full_walk_interval_hours` | `23` | Walk everything again after this many hours; `0` turns it off |

An incremental crawl forces `delete_old_docs=false`, because a run that only sees changed
documents would otherwise sweep away every document it did not touch. The plugin writes
`start_page_tokens` and `crawl_signature` back into the parameter field to carry the
change feed position between runs; leave both to the plugin.

The change feed of a user does not include shared drive items, like the full listing of a user. Changes
in the shared drives of your domain are read from the feed of each drive (`shared_drives` and `both`);
`legacy` reads shared drive items from its own feed.

A change feed reports a file as removed also when only that user lost access to it. Such a removal
deletes the document unless, in the same run, another user or shared drive reports the file as it is
now and it is indexed again. If that report was read before the removal, the file is read once more, so
that the document does not keep the roles of the user who lost access. If it cannot be indexed then, the
document is deleted and the next run reads the same changes again. A file which others can still read
but which did not change is deleted as well, and comes back with its next change or the next full walk.

The documents of an incremental configuration have no expiration date, because unchanged files are not
written again, so "Delete old documents" does not remove them.

A change to the permissions of a shared drive or a folder is not reported for the files that inherit it.
The crawl therefore walks everything again when the last full walk started at least
`full_walk_interval_hours` (default `23`, so a daily schedule walks everything each time) ago, and such a
change takes up to that long to apply to search results. `0` turns the periodic walk off. The first
incremental run after an upgrade from 15.10 or earlier walks everything. Such a walk also removes the
documents of the files which the change feed reports as deleted or no longer readable since the last run, in
the same way as above. A full walk, like a crawl with `incremental=false`, also lists and indexes the files in the
trash. To leave them out, add `trashed=false` to `query` and run the configuration once with
`incremental=false`, which removes those already indexed.

A change of `crawl_target`, `impersonate_user`, `user_query`, `query`, `corpora` or `spaces` discards the
tokens, and everything is walked without reading the change feeds. Removals not applied yet are then lost; run
the configuration once with `incremental=false` to drop their documents.

A file whose permissions resolve to nothing is also removed from the index if this data config indexed
it earlier, in a full crawl as well as an incremental one. So is a file whose own permissions Drive
refuses to list (a `404`, or a `403` that is not a rate limit or quota error). A refusal to list the
permissions of a shared drive is different, because a user who is not a domain administrator is refused
too: `default_permissions` applies, and without it the file is skipped. The skip itself deletes nothing,
but the file is not stored either, so at the end of a crawl with `incremental=false` its indexed document
is still removed like that of a deleted file if it has no expiry date or `keep_expires_docs=false`.

Any other failure to fetch permissions is recorded as a failure URL and deletes nothing, except for a file
which is read once more, as above: the crawl goes on
and then ends in failure, see [Listings and permissions which cannot be
read](#listings-and-permissions-which-cannot-be-read). An incremental run then saves no start page token,
so the next run reads the same changes again, and a full walk that is due repeats on every run, for as long
as the failure lasts. The tokens are also kept when the document of a trashed or removed file cannot be
deleted, and when a request to index documents fails.

To drop the documents of files that vanished without the change feed reporting it, run the configuration
once with `incremental=false`. When you set `incremental` back to `true`, delete the `last_full_walk` line.

#### Listings and permissions which cannot be read

Fess deletes the documents which a successful crawl did not see. A crawl which could not read a file
listing or the permissions of a file therefore records the failure in the failure URL list, processes
everything else and then ends in failure, also with `ignore_error=true`. The same applies when the export
of a Google native file, or the download of any other file, fails in a way that may not happen again (HTTP
401, 408, 429 or 5xx, a quota, or a network failure), so that the indexed content is not replaced with
empty content. An export which Drive refuses, or over its size limit, is recorded as a failure URL only.
If a file always fails in a way that fails the crawl, leave it out with
`exclude_pattern`. In both cases the file is not stored, so at the end of a crawl with `incremental=false`
the document of an earlier crawl is removed like that of a deleted file if it has no expiry date or
`keep_expires_docs=false`; with `incremental=true` it stays until such a run. Keeping the old documents of a
failed crawl needs Fess 15.11 or later. A document with an expiry date, which a non-incremental crawl sets
by default, still expires while the failure lasts if it is not read again.

An incremental run takes no new start page token for a shared drive or a user that it did not list
completely, while the others move on to their new tokens. The next run lists that one in full again. When
this happens in a full walk which was due, its change feed is still read for removals, and a token for the next
read is kept under a `removals:` key in `start_page_tokens`: the end of what was read, or the old token if the
feed could not be read (or reported the trashing of a file the run had already listed). If the listing stood in for a
change feed that failed, the next run reads that feed again from the old token instead.

A change feed that cannot be read also keeps its old token when the listing works, so that the removals are
read again; while it keeps failing, that shared drive or user is listed in full on every run. If Drive rejects
the feed for good (a `400`, `404` or `410`, or a `403` that is not a rate limit or quota error), a new token is
taken instead and those removals are lost; run the configuration once with `incremental=false` to drop their
documents.

An old token is read again later. If a file has moved to another drive or user in the meantime, this can remove
its document until the next full walk or the next change to the file, and again on later runs for as long as the
old token is kept.

A shared drive or a user whose `files.list` is refused on its first page (a `404`, or a `403` that is not
a rate limit or quota error) is left out instead: it is recorded as a failure URL, and the crawl can
succeed. This is how Drive answers, for example, for a shared drive the administrator is not a member of.
A crawl with `incremental=false` treats its documents like those of deleted files; an incremental one keeps
them. The crawl still fails when every shared drive and user was refused, for the listing of `legacy`, for
a `403` reporting `accessNotConfigured` or `insufficientPermissions`, and for a failure after the first
page.

A listing that Drive flags `incompleteSearch` is a failure too. Drive can do this with `corpora=allDrives`,
the default of `crawl_target=legacy`. If it persists, use `corpora=user`, which leaves shared drive items
out, or `crawl_target=shared_drives`.

A drive or a user which keeps failing in another way also blocks the removal of stale documents until it
can be read again. `user_query` can leave such a user out, for example `user_query=isSuspended=false` for
suspended accounts which keep failing; a crawl with `incremental=false` then treats the documents no other
user or drive yields like those of deleted files.

### Scripts

```
title=file.name
content=file.description+"\n"+file.contents
mimetype=file.mimetype
created=file.created_time
last_modified=file.modified_time
url=file.url
thumbnail=file.thumbnail_link
content_length=file.size
filetype=file.filetype
role=file.roles
filename=file.name
```

| Key | Value |
| --- | --- |
| file.name | The name of the file. |
| file.description | A short description of the file. |
| file.contents | The text contents of the file. |
| file.mimetype | The MIME type of the file. |
| file.filetype | The Fess file type of the file. |
| file.size | The size reported by Drive, or the extracted content length for a Google native type. |
| file.created_time | The time at which the file was created. |
| file.modified_time | The last time the file was modified by anyone. |
| file.url | The indexed URL of the file. |
| file.roles | The search roles resolved from the Drive ACL. |
| file.web_view_link | A link for opening the file in a relevant Google editor or viewer in a browser. |
| file.thumbnail_link | A short-lived link to the file's thumbnail, if available. Typically lasts on the order of hours. Only populated when the requesting app can access the file's content. |

The other Drive fields the connector maps are available under the same `file.` prefix, in
snake case, for example `file.owners`, `file.parents` and `file.md5_checksum`.

## Documentation

See [G Suite Data Store](https://fess.codelibs.org/15.9/config/datastore/ds-gsuite.html)
for the setup procedure and configuration examples.
