# Project SQL owns statistics and index maintenance

[Database Project](../glossary/README.md#database-project) SQL hooks own statistics updates, index rebuilding, and catalog
usage correction. Jdbt supplies the lifecycle rather than imposing these operations: their timing depends on project
mutations and their privilege requirements vary across managed SQL Server installations. Optional database shrinking
remains independently configured.
