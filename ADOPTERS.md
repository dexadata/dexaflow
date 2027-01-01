# Adopters

Organizations and teams running Dexaflow (`Local` or `Cluster`) in production or active evaluation.

If Dexaflow runs your workflows and you are comfortable sharing your organization's name, open a pull request adding a row to the table below. Sharing how you run Dexaflow helps other data teams evaluate the project and helps maintainers prioritize reliability and compatibility work.

## Organizations using Dexaflow

| Organization | Edition | Environment | Workload summary |
|---|---|---|---|
| [Dexadata](https://dexadata.ai) | Cluster | Google Kubernetes Engine | Multi-tenant control plane and internal validation pipelines |

## Adding your organization

1. Edit `ADOPTERS.md` and add a row in alphabetical order under Dexadata. Keep the workload summary brief (one line, no confidential details).
2. Sign off your commit (`git commit -s`) as described in [`CONTRIBUTING.md`](CONTRIBUTING.md).
3. Include the line below in your pull request description so the issue-claim check recognizes it as a standalone documentation addition:

```text
Trivial: add <Organization> to ADOPTERS.md
Skip-changelog: adopters list update
Skip-docs: repository adopters list only
```
