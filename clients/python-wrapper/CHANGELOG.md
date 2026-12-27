# Changelog

## Unreleased

:bug: Bugs fixed:

- Send request options such as `_request_timeout` from `Branch.create`,
  `Branch.commit` and `Reference.merge_into` to the server instead of
  dropping them (#10622)
- Raise `RequestTimeoutException`, a `LakeFSException`, when a request times
  out.  It also subclasses the urllib3 exception that was raised before, so
  existing handlers for that exception still catch it (#10630).  Two cases
  differ:
  - Object uploads that time out still raise the urllib3 exception (#10659)
  - A timeout while a transaction commits or merges raises
    `TransactionException`, which handlers for the urllib3 exception do not
    catch

:warning: Breaking changes:

- `Branch.create`, `Branch.commit` and `Reference.merge_into` raise
  `lakefs_sdk.exceptions.ApiTypeError` for a keyword argument that is
  neither a field of the request body nor a request option, for example
  `branch.commit("msg", allow_emtpy=True)`.  They used to ignore it
  (#10622)

## v0.17.0

This release bumps a minor version number but might break some of your
Python CI flows: the name of several function args changed from
`repository_id` to `repository`.  **Old calls will continue to work**, but
their typing is now deprecated.

:bug: Bugs fixed:

- Annotate `Branch.delete_objects` as returning `ObjectErrorList` (#10480)
- Run a single GetRepository call per repository object.  Otherwise many
  object calls need to perform this action (#10586).

  This change renames the `repository_id` arg to `repository` in many
  methods, and changes its type to allow passing a Repository object
  explicitly as well as a plain string.  Deprecate the use of
  `repository_id` as a keyword arg; you should use `repository` instead.
  (In almost all cases this arg is passed as a position arg, so no changes
  are normally required.)

## v0.16.0

:new: What's new:

- Shallow copy implementation (#10183)

:bug: Bugs fixed:

- Fix UnboundLocalError when reading empty objects with range request (#10238)

:warning: Breaking changes:

- Drop Python 3.9 support, minimum version is now 3.10 (#10193)

## v0.15.0

:new: What's new:

- Support environment variable `LAKECTL_CONFIG_FILE` (#9968)

:bug: Bugs fixed:

- Improved traceback on interrupt when running lakefs server (#9805)
- Report short repeatable strings for `str(lakefs.Repository)` (#9800)
- Fix lakefs.quickstart and lakefs.download (#9784)

## v0.14.1

:bug: Bugs fixed:

- Fix: Read range behavior (#9735)
- Fix: Repository create with storage_id (#9704)

## v0.14.0

:new: What's new:

- Passing kwargs to underlying SDK request for _request_timeout support (#9509)

## v0.13.0

:new: What's new:

- Add support for tags in transactions (#9334)
- Log responses in case of body decoding errors (#9471)

## v0.12.0

:new: What's new:

- Relax dependency constraints to run on Python 3.13 (#9209)

## v0.11.1

:bug: Bugs fixed:

- Fixed: Configuration always demanded credentials' access key and secret. Now it supports IAM provider as well (#9105)

## v0.11.0

:new: What's new:

- Auth: Authenticate or fallback to AWS IAM authentication (if no other method provided) (#9039)

:bug: Bugs fixed:

- Fixed: Python library is missing a py.typed file (#7737)

## v0.10.0

:new: What's new:

- Enable quick install and run of lakefs and lakectl (#8972)

## v0.9.1

:bug: Bugs fixed:

- HL Python SDK: Fix object storage ID (#8952)

## v0.9.0

:new: What's new:

- Support storage ids (#8742)

## v0.8.0

:new: What's new:

- Use hidden branch in transactions (#8459)

:bug: Bugs fixed:

- Fix objects() return type (#8154)

## v0.7.1

:bug: Bugs fixed

- Show deprecation warnings from wrapper by default (#7982)
- Fix file creation mode which affected some large (>32MiB) uploads (#7928)

## v0.7.0
:new: What's new:

- AWS role Authentication: Initiate lakeFS Python client sessions securely using your AWS Role. (#7874)  [Read more](https://docs.lakefs.io/security/external-principals-aws/#login-with-python)
 
:bug: Bugs fixed:

- ObjectWriter write buffer as binary always (#7903)

## v0.6.2

:new: What's new:

- Expose "allow_empty" and "force" flags for Merge (#7820)

## v0.6.1

:bug: Bugs fixed:

- Remove setuptools constraint (#7765)
- Add body to http error (#7697)

## v0.6.0

:new: What's new:

- Support multiple pydantic versions (#7682)

## v0.5.0

:new: What's new:

- Short-lived Token Authentication: Initiate lakeFS Python client sessions securely using external IdPs with the new federated "Assume Role with Web Identity" feature. (#7620)

:bug: Bugs fixed:

- Fix import manager run race #7607

## v0.4.1

:new: What's new:

- Allow passing args/kwargs to lakefs.repository() (#7470)

:bug: Bugs fixed:

- Fix Client SSL configuration (#7516)

## v0.4.0

:new: What's new:

- Return revert commit from Branch.revert() instead of None (#7353)
  **Deprecation:** use `reference` argument instead of `reference_id` (will be removed in the next major version)
- Allow kwargs in Branch commit creation (#7459)

:bug: Bugs fixed:

- Fix: Unconditionally assign body in ServerException constructor (#7315)

## v0.3.0

:new: What's new:

- Implement Cherry Pick (#7348)

## v0.2.1

:bug: Bugs fixed:

- fileno to throw exception (#7238)
- Transactions: Fix and add flag for branch cleanup (#7227)

## v0.2.0

:new: What's new:

- Allow creating reference types using Commit object (#7190)
- Implement Transactions (#7202)

:bug: Bugs fixed:

- Fix object access of uninitialized client (#7196)
- Handling file buffers on exceptions (#7195)

## v0.1.2

:bug: Bugs fixed:

- Fix urllib3 dependency (#7170)

## v0.1.1

:new: What's new:

- Support reader seek from end (#7147)

## v0.1.0

:new: What's new:

- First official release!
