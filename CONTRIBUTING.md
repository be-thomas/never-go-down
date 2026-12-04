# Contributing to Never Go Down

Thanks for helping. Bug reports, benchmarks on other providers and fixes are all welcome.

## Before you open a pull request

- `npm test` must pass (unit, scenario and randomized chaos tests; runs unprivileged).
- Changes to the Linux data plane or checkpoint drivers should also pass `npm run test:e2e`
  (privileged Docker containers; nothing privileged runs on your machine).
- Every bug fix comes with a test that fails without it. Failover bugs belong in
  [docs/CHAOS-MATRIX.md](docs/CHAOS-MATRIX.md) too.
- A failing randomized seed is a great bug report: include `NGD_CHAOS_SEED=<n>` and the output of
  `NGD_CHAOS_DEBUG=1 NGD_TEST_LOG=1`.

## License of contributions

ngd is licensed under the [AGPL-3.0](LICENSE) and is also offered under a commercial license.
To keep that possible, contributors are asked to sign a Contributor License Agreement (CLA) that
lets the maintainer distribute their contribution under both licenses. You keep the copyright to
your work. You will be asked to sign it before your first pull request is merged.

## Security

Please do not report security issues in public issues. Use GitHub's private vulnerability
reporting ("Report a vulnerability" in the repository's Security tab).
