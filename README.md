# OpenKubes One AI Hub

OpenKubes One AI Hub starts with evidence-based workload investigation in Console. The [living specification](docs/ai-hub.md) describes the four capabilities and their trust boundaries.

## Contribution standard

Start with a concrete user problem. Use the existing issue if one covers it, and send implementation changes to the repository that owns the code. Small pull requests with the tested scope and evidence are welcome.

Give each issue one objective. Use **Goal**, **Scope**, and **Acceptance Criteria** in about 10–15 lines or fewer. Link to existing specifications, decisions, and evidence. Add detail when security, correctness, or verification needs it. Keep pull requests and handoffs equally focused.

Keep contributions self-contained and suitable for public distribution. Use repository-relative documentation links and public references that readers can access independently.

- Exclude internal Jira URLs and issue identifiers, internal Confluence links, and private infrastructure references from code, fixtures, configuration, documentation, issues, and Project metadata. Use generic examples for endpoints, addresses, environments, and deployment paths.
- Apply the same rule to commit messages, branch and tag names, and pull request titles, descriptions, and comments.
- Maintain internal traceability in the project management and documentation systems. Link their records to the relevant GitHub revision or specification section.
- Before publishing a branch or opening a pull request, review staged files, links, commit messages, and contribution metadata for internal references.

Licensed under the [Apache License 2.0](LICENSE).

## WP08 diagnostics installation

- [Installation and recovery](docs/INSTALL.md)
- [Repository ownership and migration inventory](docs/WP08-INVENTORY.md)
- [Deployable facade](deploy/facade) and [pinned upstream Holmes values](deploy/holmes/values.yaml)
- [Profile A reference deployment](profiles/kagent)
