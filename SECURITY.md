# Security Policy

## Reporting a Vulnerability

The Dexaflow team takes security issues seriously. We appreciate your efforts to disclose vulnerabilities responsibly.

**Please do NOT open public GitHub issues for security vulnerabilities.**

### How to Report

**Use GitHub's private vulnerability reporting:**
[**Report a vulnerability**](https://github.com/dexadata/dexaflow/security/advisories/new)

The report is visible only to the maintainer until an advisory is published. No
account beyond GitHub is needed, and it threads the discussion, the fix and the
eventual advisory in one place.

There is deliberately no email address here. This file used to publish
`security@leoflow.io` alongside the word "placeholder": the domain does not
exist and never received anything, so a reporter following the policy reached
nobody. A channel that does not work is worse than no channel: it looks like
diligence and absorbs the report. The same went for the Keybase link.

If GitHub is not an option for you, open a public issue saying only that you
have a security report and asking for a contact (no details) and you will get
a private channel.

### What to Include

Please provide as much of the following as possible:

- Type of vulnerability (e.g., privilege escalation, RCE, authentication bypass)
- Affected component (control plane, agent, executor, CLI)
- Affected version(s)
- Step-by-step reproduction
- Proof-of-concept code or commands
- Impact assessment (what an attacker could achieve)
- Suggested remediation, if any

### Our Commitments

| Action | Timeline |
|---|---|
| Acknowledge receipt of your report | Within 2 business days |
| Initial assessment and severity rating | Within 5 business days |
| Regular status updates | Every 7 days until resolution |
| Public disclosure coordination | After fix is released, typically 30-90 days |

### Severity Ratings

We use CVSS 3.1 to score vulnerabilities:

| Severity | CVSS Score | Response |
|---|---|---|
| Critical | 9.0-10.0 | Fix merged to `main` within 7 days; release cut as soon as it is verified |
| High | 7.0-8.9 | Fix merged to `main` within 14 days; shipped in the next release |
| Medium | 4.0-6.9 | Fixed in the next planned release |
| Low | 0.1-3.9 | Fixed when convenient, noted in the release notes |

The timelines are on **merging the fix**, not on cutting a release, because those
are different decisions here. A release is cut when it has been verified, and
rushing one to satisfy a clock has its own risk. When a fix is on `main` but not
yet released, the advisory says so and you can build from source in the
meantime: the commit is public either way, which is itself a reason not to sit
on the disclosure.

### Supported Versions

| Line | Security fixes |
|---|---|
| The newest minor | Yes, as patches cut from `main`, or from the minor's `release-X.Y` branch once `main` has diverged from it ([ADR 0102](https://github.com/dexadata/dexaflow/blob/main/website/content/project/adrs/0102-patches-from-main-until-main-diverges.md)) |
| The previous minor | Yes, for 8 weeks after the next minor's `X.Y.0` final ships |
| Older minors | No |

The full policy, including what a patch may contain and how features are
deprecated, is on the
[versioning and support](website/content/project/versioning.md)
page.

Upgrading to the latest patch of a supported line is the remediation. If that
is not possible for you, say so in the report: a targeted patch may be
possible, but it is a case-by-case answer rather than a policy.

## Repository Protections

The repository has Dependabot alerts and security updates, secret scanning
and push protection turned on. Push protection rejects a push that contains a
detected secret: remove the secret from the commits and push again. If the
match is a false positive, choose the bypass reason GitHub offers and say why
in the pull request. A secret that did reach GitHub must be rotated, not only
deleted from the history.

## Recognition

With your permission, we credit researchers who responsibly disclose vulnerabilities in the GitHub Security Advisory and in the release notes for the fix. There is no separate Hall of Fame page.

## Out of Scope

The following are NOT considered security vulnerabilities:

- Findings from automated scanners without proof of exploitability
- Reports requiring physical access to the host machine
- Reports requiring the attacker to already have administrative privileges
- Vulnerabilities in third-party dependencies that we cannot fix (we will route these upstream)
- Issues in development/example DAGs included for documentation purposes

## Public Disclosure

How a fix moves from the private advisory to a published patch is on the
[security patch fast path](website/content/project/security-patches.md) page.

We follow coordinated disclosure. We will publish a GitHub Security Advisory and a CVE (when applicable) only after a fix is available, unless evidence of active exploitation requires earlier disclosure to protect users.
