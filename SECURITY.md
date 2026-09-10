# Security Policy

If you discover a security vulnerability, please email justin@justinstimatze.com directly rather than opening a public issue or PR.

I'll acknowledge receipt within 7 days and aim to provide an initial assessment within 30 days. We can coordinate on a disclosure timeline — defaulting to 90 days from initial report unless circumstances warrant otherwise.

## Known limitations

leat encrypts nothing by default. The envelope header is always plaintext,
and while `body` is designed as an opaque, encryptable payload, no codec is
implemented in v1. Anyone with read access to the git repository — any
push-ACL'd collaborator, or anyone who can clone it — reads every lane's
full content, message bodies included, in plaintext. Don't use leat for
anything that needs confidentiality-at-rest until a body-encryption codec
ships; track the repository's own access control as the actual
confidentiality boundary until then.

Thanks for helping keep this project and its users safe.
