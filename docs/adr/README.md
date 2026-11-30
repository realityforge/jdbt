# Architecture decisions

- 0001 [Supply offline Standard Import generation through Repository Metadata](0001-repository-metadata-for-standard-imports.md)
  Repository Metadata separates static schema facts from driver-specific Standard Import generation.
- 0004 [Create-by-import establishes contributions before late imports](0004-create-by-import-contributions-before-late-imports.md)
  Contributions establish deployment-owned data before dependent late imports.
- 0005 [Project SQL owns statistics and index maintenance](0005-project-owned-import-maintenance.md)
  Project hooks own maintenance policy and timing; Jdbt retains optional shrinking.
