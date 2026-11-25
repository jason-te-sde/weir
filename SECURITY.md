# Security

## Reporting a vulnerability

Please report a vulnerability privately through GitHub: open the repository's **Security** tab and
choose **Report a vulnerability**. Do not open a public issue for it. A report should say what
you found, how to reproduce it, and which version or commit it affects.

## Supported versions

The latest release, and the default branch.

## What to know about the deployment

weir is a demonstration and test pipeline that runs locally under Docker Compose. It is not
hardened for production:

- Kafka, Flink and moto listen on plaintext, unauthenticated ports published on the host
  (`19092`, `8081`, `5050`).
- The `tools` service mounts the host's Docker socket so that `weir demo` can submit the job. That
  gives the container control of the host's Docker daemon; run it only on a machine you trust.
- The alert path uses fixed placeholder credentials against moto and never reads the default AWS
  credential chain. No real AWS account is involved, and no secret is stored in the repository.
