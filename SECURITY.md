# Security policy

Cacheman is experimental and is not currently recommended for production or public-internet exposure.

## Reporting a vulnerability

Please do not publish exploitable details in a public issue. Contact the repository maintainers privately through the security reporting channel configured on the GitHub repository. If no private channel is configured, open a minimal issue asking for a secure contact method without including exploit details.

## Deployment precautions

- Bind to `127.0.0.1` unless remote access is required.
- Use TLS and a strong password for remote connections.
- Restrict filesystem access to AOF files, certificates, and private keys.
- Never commit credentials or private keys.
- Remember that the current password model is shared-secret authentication, not fine-grained ACL.
