# Security

This is a self-directed reference project. It is not a hosted service, and only the `main` branch is maintained.

## Report a vulnerability

Use [private vulnerability reporting](https://github.com/JatinF/orchestrascale-airflow-platform/security/advisories/new). Please do not open a public issue for a security problem.

Include the file or endpoint, the steps to reproduce it, and what an attacker could do.

## Before you deploy it

Tokens, keys and accounts in this repository are test fixtures or placeholders. Replace them, and review the access controls, before you expose any part of this project to a network.

## Known dependency vulnerabilities

Apache Airflow 2.11.0 and the packages its constraints file pins, including Flask, Werkzeug and Starlette, have published vulnerabilities. The fixes are in Airflow 3, and the DAGs here use the Airflow 2 API. CI therefore does not run a dependency audit on this repository. Move to Airflow 3 before you run it anywhere reachable from a network.
