Upgrading
=========

## 15.10.2

### Shared drive folders with limited access

Earlier versions gave the files under a folder with limited access the roles of the whole shared drive, so
every drive member could find them. A shared drive item for which Drive shows no parent folder, for example
one shared with a non-member, no longer gets the roles of the drive: only its direct permissions, or else
`default_permissions`. A custom `fields` with `permissions(...)` needs `view` inside it. Run a full crawl
after upgrading to replace those roles. If `incremental=true` and `full_walk_interval_hours` is `0`, delete
the `last_full_walk` line once.

The crawl now skips an item when no role is left for it or a folder above it cannot be read, and does not
rewrite the document indexed earlier. To delete those documents, remove a `delete_old_docs=false` line if
there is one and run the crawl once with `incremental=false` and `keep_expires_docs=false`. Without that run,
they stay until they expire; the documents of an incremental configuration do not expire. If you crawl
incrementally, afterwards remove the `keep_expires_docs` line, set `incremental=true` again and delete the
`last_full_walk` line.

## 15.10.1

### Shared drive documents indexed with `crawl_target=users` or `both`

15.10.0 read shared drive items from the change feeds of users in an incremental crawl, although the full
listing of a user does not include them. 15.10.1 does not, so the documents indexed that way get no
further changes from those feeds. The documents 15.10.0 wrote have an expiration date and are removed
once it passes, so usually you have nothing to do. With `both`, the documents of your domain's shared
drives are also indexed again by the next run.

You need the steps below only if old documents are never removed, that is, **Delete documents older than
specified days** in the general settings is `-1`, and you crawl with `incremental=true` and either
`crawl_target=users`, or `both` with files in shared drives of another organization (only the drives of
your domain are crawled as shared drives).

1. Set `incremental=false`, and remove a `delete_old_docs=false` line if there is one.
2. Run the crawl. When it completes, it deletes the documents without an expiration date that it did
   not write, including those of shared drive files. It also deletes those of a user whose Drive it
   could not list, so check the log for listing failures.
3. Set `incremental=true` again and delete the `last_full_walk` line, so that the next run walks
   everything.
