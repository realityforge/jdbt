# Changelog

## Unreleased

Automatic SQL Server statistics updates, index rebuilding, and catalog usage correction are removed. Remove
`reindexOnImport` from project configuration and place required maintenance in SQL hooks after the data changes it must
reflect. Optional `shrinkOnImport` remains available. See the [SQL Server settings](docs/user-guide.md#sql-server-settings)
for hook placement.
