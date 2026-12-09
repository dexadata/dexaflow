# Planted broken links

The link check in .github/workflows/link-check.yml must fail on this file
(#2579). If it passes, the checker or its configuration stopped resolving
relative links, and the real checks above it prove nothing.

- [a page that does not exist](./no-such-page.md)
- ![an image that does not exist](./no-such-image.png)
