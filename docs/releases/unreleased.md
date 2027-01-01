# Kaferry unreleased

## Changes

- During a copy, Kaferry keeps retrying when it cannot get AWS credentials, an OAuth token or a Kerberos ticket; the copy stops if the failure lasts about a minute, or sooner if a destination write exceeds `worker.delivery_timeout`. If a broker other than a bootstrap address has already answered, a worker joining the source group also retries a broker that closes new connections for about a minute before it exits.
