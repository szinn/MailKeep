# MailKeep - Archive Your IMAP Mail

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.17](https://github.com/szinn/MailKeep/compare/v0.1.16..v0.1.17) - 2026-12-28

### Features

- _(core)_ Watch the database and mail storage - ([f9824ed](https://github.com/szinn/MailKeep/commit/f9824ed7775689c97757e670553bbc8d89182a86))
- _(database)_ Check that the database can be read and written - ([43a89b7](https://github.com/szinn/MailKeep/commit/43a89b7504f52b276a234965aa49ef71989afe59))
- _(frontend)_ Report problems at /readyz and /statusz - ([7a578ce](https://github.com/szinn/MailKeep/commit/7a578cefcbb109a031e5a35bfac320c8628103fa))
- _(storage)_ Check that mail storage can be written - ([8cbc625](https://github.com/szinn/MailKeep/commit/8cbc62554542caae539e2bc69317a888b618f833))

### Bug Fixes

- _(cli)_ Show the session library's errors in the log - ([b1d4440](https://github.com/szinn/MailKeep/commit/b1d4440d7d7bda4617288b6a7090cf9c7c7336c0))
- _(core)_ Refuse a session that has expired - ([8d5882c](https://github.com/szinn/MailKeep/commit/8d5882cd4f96a6dd2ae87d1f417db6b5431d4756))
- _(frontend)_ Keep cleaning up expired sessions after an error - ([bd7b721](https://github.com/szinn/MailKeep/commit/bd7b721245b26242763ae2fdfc2f12bb1c65d88e))
- _(frontend)_ Log when a session can't be loaded - ([344adab](https://github.com/szinn/MailKeep/commit/344adab48efc1e1b4bf6ce182ac179a8b8fe01ce))
- _(parser)_ Treat a < that starts no tag as text - ([cd8b415](https://github.com/szinn/MailKeep/commit/cd8b4155946fea7deeb9b675b7fd063e226a4936))
- _(parser)_ Recognise every form of remote image address - ([935184e](https://github.com/szinn/MailKeep/commit/935184ecb10cde8a9770a72c3f007acc6c2d12fd))

### Documentation

- _(cli)_ Say that waiting cleanups are tried again - ([2b65914](https://github.com/szinn/MailKeep/commit/2b659145ff0a010c8730f39a259332b868cda7c5))

## [0.1.16](https://github.com/szinn/MailKeep/compare/v0.1.15..v0.1.16) - 2026-12-28

### Features

- _(cli)_ Add the leftovers command - ([9cf5e08](https://github.com/szinn/MailKeep/commit/9cf5e08025e2d5499de1afcf484b126c6b71d78e))
- _(core)_ Don't start if the known mail isn't in storage - ([9be66d0](https://github.com/szinn/MailKeep/commit/9be66d0bf49f1164f40ba974daac2f5bb8091a10))
- _(core)_ Try waiting messages at once when the server starts - ([85bd803](https://github.com/szinn/MailKeep/commit/85bd803cc9cf17680202abf8e415890a33d2a5c0))
- _(core)_ Let a job type decide which errors to retry - ([d2355df](https://github.com/szinn/MailKeep/commit/d2355df7662c7e82612c8445bfbf77b488f06569))
- _(core)_ Sort leftover mail and queue its cleanup - ([3c93145](https://github.com/szinn/MailKeep/commit/3c93145c3f19d4cdb310fb4bd9e30e78937f2a82))
- _(core)_ Add an account cleanup job - ([7263e75](https://github.com/szinn/MailKeep/commit/7263e75e4f7d79836e41a7bf8a65f5e75531eaba))
- _(core)_ Let a job type choose its retry policy - ([733382c](https://github.com/szinn/MailKeep/commit/733382c2952f67567e1f3f675a9f0f5716b82dd7))
- _(core)_ Delete a user's sessions with a user update - ([2873733](https://github.com/szinn/MailKeep/commit/2873733faabf147f992614b931dc955bffac155d))
- _(core)_ Resolve SSO logins by issuer and subject - ([13f9386](https://github.com/szinn/MailKeep/commit/13f938667733f4fea5b60f299a5cbef7a7a20ae1))
- _(database)_ Open an existing database without changing it - ([8c8fa7c](https://github.com/szinn/MailKeep/commit/8c8fa7c444e65a492b6be507cbcb2562e99451e8))
- _(database)_ Store SSO identity and session owner - ([36cb348](https://github.com/szinn/MailKeep/commit/36cb348f4ccfca5d6d6b9f93649b4745b4c4990e))
- _(frontend)_ Show how many messages couldn't be downloaded - ([611128b](https://github.com/szinn/MailKeep/commit/611128b05676591d65bdca3574217587aaeb20ab))
- _(frontend)_ Let admins clear an SSO link and end its sessions - ([48925d6](https://github.com/szinn/MailKeep/commit/48925d634be010e8b4179586062e2e8b6f2007d0))
- _(imap)_ Fetch mail skipped by earlier versions - ([565f797](https://github.com/szinn/MailKeep/commit/565f79747fc2c035ded22f23a05970b5831aee8a))
- _(storage)_ Scan storage for account folders - ([e46c709](https://github.com/szinn/MailKeep/commit/e46c709af6288924be40c72411c1ac796fed63f6))

### Bug Fixes

- _(cli)_ Keep session IDs out of the log at every setting - ([5593b4d](https://github.com/szinn/MailKeep/commit/5593b4d6d6bda229fa5454b68880b74e7bb1bafe))
- _(cli)_ Don't let a stalled name lookup delay shutdown - ([bbe78aa](https://github.com/szinn/MailKeep/commit/bbe78aacb3bed9726cfb2a98119647e4d12e1599))
- _(core)_ Keep trying to delete a deleted account's files - ([ad7bf91](https://github.com/szinn/MailKeep/commit/ad7bf9128773eb6577009e6c53218b0193ffe355))
- _(core)_ Keep trying to process a message until it works - ([30327b4](https://github.com/szinn/MailKeep/commit/30327b475ef4bd3413ba36fb8906441a6029c3f7))
- _(core)_ Log a job failure that will be retried as a warning - ([f846787](https://github.com/szinn/MailKeep/commit/f8467875f4d184ca5e0513076d76a6181285491c))
- _(core)_ Count a crash in a job as a failed attempt - ([e706495](https://github.com/szinn/MailKeep/commit/e7064957a4bf2dc15fd677e036f25b870414c177))
- _(core)_ Keep the server running after a database error in the job worker - ([b1a59b5](https://github.com/szinn/MailKeep/commit/b1a59b5c696e02a2099153caef88f290a08d4288))
- _(core)_ Keep trying to save a job's result - ([0e2ad9c](https://github.com/szinn/MailKeep/commit/0e2ad9c4b9ffcec7f1558610e71ff922738cffc4))
- _(core)_ Don't queue mail for an account that is gone - ([1f780be](https://github.com/szinn/MailKeep/commit/1f780be5ddeba9c04a34ec67d14a734848792892))
- _(core)_ Show when an account can't start - ([78153d7](https://github.com/szinn/MailKeep/commit/78153d77038ca4c7c191588d13dd4e20cef9ee92))
- _(core)_ Update an account's error text when it changes - ([54f6c54](https://github.com/szinn/MailKeep/commit/54f6c545f73a1137537344770c295d9ec8f6fdc1))
- _(core)_ Stop an Admin acting on another Admin - ([1a194bd](https://github.com/szinn/MailKeep/commit/1a194bd14e6fba351f384d196780be93cfa9b4f7))
- _(core)_ Clean up stored mail when a user or account is deleted - ([ea4471e](https://github.com/szinn/MailKeep/commit/ea4471e4295b6e0d3afe73276d784fded3473dbd))
- _(database)_ Try messages again that failed to be processed - ([dbe7217](https://github.com/szinn/MailKeep/commit/dbe721762e376a10afcc00a660d3eb1a03ad55ad))
- _(database)_ Wait while another program writes to the database - ([59c61e8](https://github.com/szinn/MailKeep/commit/59c61e88f6d6088eb4174351b77b2dbaca235748))
- _(database)_ Raise the message version when its index flag changes - ([3c312ba](https://github.com/szinn/MailKeep/commit/3c312bae86ccaf6f01010066836cf9f689471609))
- _(database)_ Count only enabled folders' unreadable messages - ([aea832d](https://github.com/szinn/MailKeep/commit/aea832ddd87c8f47b54bb217068ba3cefb001b84))
- _(frontend)_ Fit added images to the window - ([64aab13](https://github.com/szinn/MailKeep/commit/64aab133cbe40152986a26b9e6bb0f61be5d0374))
- _(frontend)_ Say when a message isn't shown completely - ([402f206](https://github.com/szinn/MailKeep/commit/402f20616615c97623d549fc3e69346dfffb6259))
- _(frontend)_ Explain a refused user deletion - ([33280e8](https://github.com/szinn/MailKeep/commit/33280e807c0dae007fbdf79a2f086df310590296))
- _(frontend)_ Say when the mail server can't be reached - ([98909b0](https://github.com/szinn/MailKeep/commit/98909b0f636740e2d6b83b66bc240e23c6387f51))
- _(frontend)_ Mark the session cookie Secure over HTTPS - ([744df03](https://github.com/szinn/MailKeep/commit/744df035d0777bd55758efeb2a82fea910d99170))
- _(frontend)_ Renew the session after a password change - ([f8abc5f](https://github.com/szinn/MailKeep/commit/f8abc5f9f6a62c43b546b9e075e5fa324cfa5fa3))
- _(frontend)_ Show which users an Admin can't change - ([fcef4c1](https://github.com/szinn/MailKeep/commit/fcef4c148ea8e3296c990ccc434fffd7c2d85b58))
- _(frontend)_ Time out stalled OIDC requests - ([c9e0d9c](https://github.com/szinn/MailKeep/commit/c9e0d9ce449bd89b9959a5762bd4ce5658c44b02))
- _(frontend)_ Retry OIDC discovery with the issuer slash toggled - ([76cf824](https://github.com/szinn/MailKeep/commit/76cf824e5bb3a9d8176fd6892eb4b83414f9541d))
- _(frontend)_ Tidy up password change errors - ([5951e01](https://github.com/szinn/MailKeep/commit/5951e0165ba6ff674de15a2cc3c75dd502595eeb))
- _(frontend)_ Require the temporary password for a forced change - ([effba95](https://github.com/szinn/MailKeep/commit/effba95a05949f8a7b8d27d6689b4d23a2eef565))
- _(frontend)_ End sessions when a password changes - ([4d3a372](https://github.com/szinn/MailKeep/commit/4d3a372efada56a44b1a36844b282e60044f1ee5))
- _(frontend)_ Log failed user lookups - ([4e4e135](https://github.com/szinn/MailKeep/commit/4e4e1355745f0a59a35ed5ae39b49963f93979ab))
- _(frontend)_ End a user's sessions when they are deleted - ([5c6b5d2](https://github.com/szinn/MailKeep/commit/5c6b5d23371752de96320cb230eeae4623728ad3))
- _(frontend)_ Check user permissions on every request - ([d6db753](https://github.com/szinn/MailKeep/commit/d6db75381c7dc2a0af50e3e86725c98582bef3c3))
- _(frontend)_ Close gaps in SSO link clearing - ([f03eb0f](https://github.com/szinn/MailKeep/commit/f03eb0f65f710a2db39ee91d0a4d561ee046549e))
- _(frontend)_ Identify SSO users by issuer and subject - ([a088616](https://github.com/szinn/MailKeep/commit/a088616698be7ad1129b683e56ed0ee8c8cdf722))
- _(imap)_ Archive a message whose server date can't be read - ([42fd14d](https://github.com/szinn/MailKeep/commit/42fd14db54091ac1585f52b4815bd844698250ed))
- _(imap)_ Treat an answer that crashes the parser as unreadable - ([29b7f69](https://github.com/szinn/MailKeep/commit/29b7f693bfdff7392b6c68a20007a7ce386b1630))
- _(imap)_ Recover when a sync task crashes - ([2c1f0ee](https://github.com/szinn/MailKeep/commit/2c1f0ee5612b2ebac3c043e4a1c272004dd608c9))
- _(imap)_ Time out signed-in connections that go silent - ([1b1a1b7](https://github.com/szinn/MailKeep/commit/1b1a1b788d38a5ed59d98db4f4053aeaa46d68c0))
- _(imap)_ Time out connecting, signing in and folder listing - ([5ac2aeb](https://github.com/szinn/MailKeep/commit/5ac2aebd7033ed97cf56937d9cdee96df61f4ce5))
- _(imap)_ Stop a sync promptly when cancelled - ([bf8e44f](https://github.com/szinn/MailKeep/commit/bf8e44f9de4bd835c65df6c93f5c3c9747fab58e))
- _(imap)_ Recover faster from limited connections - ([e498179](https://github.com/szinn/MailKeep/commit/e498179c7b62a4b85b5eccf8140a5da9098a167e))
- _(imap)_ Keep showing an error until the failing sync recovers - ([6a4999f](https://github.com/szinn/MailKeep/commit/6a4999f0657dc04b2fae58ba4661d5f3e95c8cdf))
- _(imap)_ Continue from the saved position between passes - ([1699430](https://github.com/szinn/MailKeep/commit/16994308ad41563fe7b285a882ae2c781f7db159))
- _(imap)_ Record unreadable messages and retry them - ([70a9661](https://github.com/szinn/MailKeep/commit/70a96611393686b0cb4212aaf5cafa1d07071237))
- _(imap)_ Never move past mail the server didn't send - ([1d4a22c](https://github.com/szinn/MailKeep/commit/1d4a22ca4b860b3ecd573bf6de76a8e954eae43d))
- _(parser)_ Find the text of HTML without a closing head tag - ([8e7ac25](https://github.com/szinn/MailKeep/commit/8e7ac25bb5b9fd0bd46e5571795ae4837baf7a71))
- _(parser)_ Use all text for the preview and list all images - ([aba6514](https://github.com/szinn/MailKeep/commit/aba651430ab0529654f9294b9cc800e7eb6b6313))
- _(parser)_ Show images between the text - ([a4b499a](https://github.com/szinn/MailKeep/commit/a4b499ae37f196d083cf52eb4f83351f832ead97))
- _(parser)_ Show all text parts of a message - ([b4d23b8](https://github.com/szinn/MailKeep/commit/b4d23b80eb9a9b5f0c0f016c6fd09937b7897b51))
- _(parser)_ Show only the text of overly complex HTML - ([00b6b0d](https://github.com/szinn/MailKeep/commit/00b6b0dab52f2afc2f82c7f89a9c0aafd629da59))
- _(parser)_ Limit the inline images in a message page - ([38a2358](https://github.com/szinn/MailKeep/commit/38a2358b14af641287485a6c6d2b6cc53715330c))
- _(parser)_ Open messages with non-Latin image names - ([66a9789](https://github.com/szinn/MailKeep/commit/66a97898e04ce7e3e780d98b95347e08833bbf34))
- _(parser)_ Stop processing mail of a deleted account - ([5076952](https://github.com/szinn/MailKeep/commit/5076952164218c2213313cda9b53a4c7d6960a86))
- _(parser)_ Retry a message after a storage or database error - ([9f17a30](https://github.com/szinn/MailKeep/commit/9f17a309f93d3c7e27f8fd1077bb3e32a16752ba))
- _(search)_ Search all text parts of a message - ([5b31603](https://github.com/szinn/MailKeep/commit/5b316039c21e655130dd1a5e788e226190bb08a9))
- _(search)_ Extract text in one pass - ([8affe53](https://github.com/szinn/MailKeep/commit/8affe535c0538f080bbe10465b5b1b99a14285fa))
- _(search)_ Keep trying to rebuild the index after an upgrade - ([2a7004e](https://github.com/szinn/MailKeep/commit/2a7004e58021e42f788ba7ee2d13d1495d291215))
- _(search)_ Keep the index writable after a crash - ([d84ddbf](https://github.com/szinn/MailKeep/commit/d84ddbf06aba610923966a4dc41b969c87215078))
- _(search)_ Recover the index writer after a failed write - ([5412ddd](https://github.com/szinn/MailKeep/commit/5412ddd55e482fc24ae95b4b34d56575ced88615))
- _(search)_ Keep indexing past messages that can't be read - ([5fbd8b7](https://github.com/szinn/MailKeep/commit/5fbd8b7c7f14b0152fabebd636a7476955b31678))
- _(search)_ Rebuild the index to drop deleted users' mail - ([920a3e9](https://github.com/szinn/MailKeep/commit/920a3e908363bd497bb22c1dab151f531d8eba59))
- _(storage)_ Don't create the storage folders again while running - ([3c15540](https://github.com/szinn/MailKeep/commit/3c155401d7517f6e6bf1bb891055ce888edf5990))
- _(storage)_ Replace a stored file that was cut off - ([3a12236](https://github.com/szinn/MailKeep/commit/3a12236c24e689156e544e9b51df104e36615633))
- _(storage)_ Give each write its own temporary file - ([ce0bb7e](https://github.com/szinn/MailKeep/commit/ce0bb7ea5b63d1d4d20b8ce84c44f6ed317b05d9))
- _(storage)_ Report a write that fails at the end - ([6df9f73](https://github.com/szinn/MailKeep/commit/6df9f730c217d969cbdc580394178cb72c0d975f))
- _(storage)_ Count everything in an account's folder - ([043a587](https://github.com/szinn/MailKeep/commit/043a58770000e6576432a36e9e5472dea28d39d0))
- _(storage)_ Report missing storage when removing an account's files - ([4c6712c](https://github.com/szinn/MailKeep/commit/4c6712c1625fd35ca3bd4be2db309778ca990735))

### Refactor

- _(imap)_ Move the batch logic into its own module - ([2273305](https://github.com/szinn/MailKeep/commit/227330514db6e06ed735c3b4e9986f151d4f4bf4))

### Documentation

- _(cli)_ Explain how to restore a database safely - ([2a4b59b](https://github.com/szinn/MailKeep/commit/2a4b59bd813791f561bab22cf526026029e1619c))
- _(database)_ Allow raw SQL in tests - ([12087d9](https://github.com/szinn/MailKeep/commit/12087d9527e69fb15236e095b27b4db16f5acb4a))

### Testing

- _(core)_ Wait for the shutdown request in the drain test - ([fe4cc13](https://github.com/szinn/MailKeep/commit/fe4cc13a5a8320e17ef101162613d658f304dbed))

## [0.1.15](https://github.com/szinn/MailKeep/compare/v0.1.14..v0.1.15) - 2026-12-18

### Features

- _(frontend)_ Show name and mailto: link for message viewer addresses - ([a4225c7](https://github.com/szinn/MailKeep/commit/a4225c7929b85671e4ba86dcd04d737a37f1bf97))

### Bug Fixes

- _(cli)_ Sign release commit before tagging and push tag via jj - ([55e4bb5](https://github.com/szinn/MailKeep/commit/55e4bb5ad8889009ac762e14de10d6007558a3d7))
- _(parser)_ Adapt to mail-parser 1.0 and axum_session 0.22 APIs - ([27ab10f](https://github.com/szinn/MailKeep/commit/27ab10f602be7a741879d3d0c468d3bb31a6a0a1))

### Refactor

- _(database)_ Build archive stats queries with SeaORM - ([b1a4c3c](https://github.com/szinn/MailKeep/commit/b1a4c3c27700449bf8b540d0edc6809e496769dc))

### Documentation

- _(claude)_ Correct stale database, HTTP-method and insights instructions - ([e75f6ed](https://github.com/szinn/MailKeep/commit/e75f6edb0ff77b2e957a53a533f69bf2322b4c75))
- _(claude)_ Refresh agent instructions for MailKeep - ([9e7528a](https://github.com/szinn/MailKeep/commit/9e7528a4fcb5471836f608c98f6c96fd8ca63630))

### Miscellaneous Tasks

- _(ci)_ Enable sccache - ([a8f2ddb](https://github.com/szinn/MailKeep/commit/a8f2ddbeb031a54833866184266a3b0aa2f27424))

## [0.1.14](https://github.com/szinn/MailKeep/compare/v0.1.13..v0.1.14) - 2026-09-21

### Bug Fixes

- _(core,imap)_ Skip a folder missing on the server instead of stalling the whole poll pass - ([02bcf1a](https://github.com/szinn/MailKeep/commit/02bcf1a25a72ef677b84a2460cccff0fd98488c9))

## [0.1.13](https://github.com/szinn/MailKeep/compare/v0.1.12..v0.1.13) - 2026-09-18

### Bug Fixes

- _(core)_ Drop nonexistent argon2 std feature, migrate to 0.6.1 password-hash API - ([b7fd54f](https://github.com/szinn/MailKeep/commit/b7fd54f63397b110b5f72844f5c986bec557119b))
- _(frontend)_ Make OIDC discovery lazy and self-healing - ([d7c4012](https://github.com/szinn/MailKeep/commit/d7c4012d8297e79089107d2715410ceea0426ab5))

### Miscellaneous Tasks

- _(core)_ Fix clippy::assert_is_empty and double_must_use warnings - ([e1bace6](https://github.com/szinn/MailKeep/commit/e1bace6295c7179a8e06db9f84fdd6d4a27f0e7d))
- Remove unused workspace.package description/readme fields - ([fe09346](https://github.com/szinn/MailKeep/commit/fe093462f770bb518f91a6746a50f25b2004bb3b))

## [0.1.12](https://github.com/szinn/MailKeep/compare/v0.1.11..v0.1.12) - 2026-08-23

### Refactor

- _(core)_ Remove mk-utils now that token has moved to alderkit-token - ([acdf3e5](https://github.com/szinn/MailKeep/commit/acdf3e539d71705536995d41c1cde266c36b085b))
- _(core)_ Route domain token declarations through crate::token - ([ca35b48](https://github.com/szinn/MailKeep/commit/ca35b48ce4a597b96b6fbc5ebbde7cd89771a827))
- _(core)_ Add alderkit-token dependency and core::token module - ([d6308a3](https://github.com/szinn/MailKeep/commit/d6308a3079a39e85628c6386a53767395c69d7d2))

### Testing

- _(core)_ Assert MailKeepAlphabet bytes exhaustively, not just two encoded samples - ([5e2159c](https://github.com/szinn/MailKeep/commit/5e2159c6097e22c3c2f228e143e9f648fcb4e6b8))

### Miscellaneous Tasks

- _(core)_ Fix deprecated clippy lint key name - ([f24981f](https://github.com/szinn/MailKeep/commit/f24981fdc2be892527115a75213628819c1500a4))

## [0.1.11](https://github.com/szinn/MailKeep/compare/v0.1.9..v0.1.11) - 2026-08-02

### Features

- _(core)_ Ownership-scoped get_message_with_attachments - ([51dbd17](https://github.com/szinn/MailKeep/commit/51dbd172662f517d7ee869c7030fcb230739117a))
- _(frontend)_ Close message viewer on Escape - ([53a27c3](https://github.com/szinn/MailKeep/commit/53a27c32857792488adb12f688ec40cbcac19915))
- _(frontend)_ Email viewer panel with sandboxed iframe - ([b336ceb](https://github.com/szinn/MailKeep/commit/b336ceb91eebdeb2a0dc6a1357c450405b2e9cbf))
- _(frontend)_ View_message server fn and MessageViewDto - ([938cac5](https://github.com/szinn/MailKeep/commit/938cac5a8f9051857bfd59df7d9bcd75553b8b25))
- _(parser)_ Render_message_for_display with ammonia sanitization - ([5381d7c](https://github.com/szinn/MailKeep/commit/5381d7cfd711c89c51a64969c3f58a5608ccc1f2))

### Bug Fixes

- _(frontend)_ Render email bodies on an opaque light surface - ([068fb28](https://github.com/szinn/MailKeep/commit/068fb28366757570617c8ce68a420fcd11609166))

## [0.1.9](https://github.com/szinn/MailKeep/compare/v0.1.8..v0.1.9) - 2026-07-06

### Bug Fixes

- _(search)_ List folder-only queries from the DB (unbounded, paginated) - ([0ba3c6f](https://github.com/szinn/MailKeep/commit/0ba3c6f6b585f86a33ecbd7f4196594bb00695b4))

## [0.1.8](https://github.com/szinn/MailKeep/compare/v0.1.7..v0.1.8) - 2026-07-05

### Bug Fixes

- _(imap)_ Record folder sync time on every successful scan - ([aaf5c67](https://github.com/szinn/MailKeep/commit/aaf5c6711b594b747bfbcd052357344208f856e2))
- _(search)_ Order search results by sent_date descending - ([eb25594](https://github.com/szinn/MailKeep/commit/eb25594ecb234d7e3bddc8a271f25fb659a18909))
- _(search)_ Folder hint matches path substring case-insensitively - ([6e94a14](https://github.com/szinn/MailKeep/commit/6e94a14bc48f18145f644c9b45168b02017a5bec))

### Miscellaneous Tasks

- Clear pre-existing clippy warnings - ([0a53623](https://github.com/szinn/MailKeep/commit/0a536239a47e4a9da316e2ca83ba9dabee114f7b))

## [0.1.7](https://github.com/szinn/MailKeep/compare/v0.1.6..v0.1.7) - 2026-07-05

### Features

- _(core)_ Add ownership-scoped get_messages_by_ids batch fetch - ([281243a](https://github.com/szinn/MailKeep/commit/281243a34bbd2c91e34cbff5a7b7a484b0ecff04))
- _(frontend)_ Wire HomePage search results panel - ([bfe2e0f](https://github.com/szinn/MailKeep/commit/bfe2e0fd6170496ecfb8a38424bbf1bb0632a208))
- _(frontend)_ Add NavBar search bar - ([bce6fa4](https://github.com/szinn/MailKeep/commit/bce6fa4f44a4e753bc29b6f682763eec2c294f7f))
- _(frontend)_ Add search server fn and results list - ([b8ac8df](https://github.com/szinn/MailKeep/commit/b8ac8df25d49ccc3194761bbe461848103f24f34))
- _(frontend)_ Add client-side search completion helpers - ([98b1d10](https://github.com/szinn/MailKeep/commit/98b1d10d7bad5e7e70dc664632849fc2f3bb228c))

## [0.1.6](https://github.com/szinn/MailKeep/compare/v0.1.5..v0.1.6) - 2026-07-05

### Features

- _(core)_ Wire search_service through CoreServices and start SearchSubsystem - ([819ba05](https://github.com/szinn/MailKeep/commit/819ba05b085228562aac423f1f853bf5f3b16a8e))
- _(core)_ Add hinted search query grammar parser - ([d56235a](https://github.com/szinn/MailKeep/commit/d56235a4ffa57cc647bb714eb5ec545b6fdde7ee))
- _(core)_ Scaffold core::search port and result types - ([8ebbfdb](https://github.com/szinn/MailKeep/commit/8ebbfdbe0a9b1e481c4f505ac41abb859a6d38e8))
- _(database)_ Add messages.indexed watermark and indexer/search repo methods - ([24a83a4](https://github.com/szinn/MailKeep/commit/24a83a41cf1daaaf7fafe830f0ee72d27c7ec93f))
- _(search)_ Add SearchSubsystem indexer with versioned rebuild and idempotent drain - ([2f28fc4](https://github.com/szinn/MailKeep/commit/2f28fc49dbe86d6b24d60e2496a5a71a01417634))
- _(search)_ Implement TantivySearchService query, scoping, and folder post-filter - ([95f6c5d](https://github.com/szinn/MailKeep/commit/95f6c5d91eac940e11de7e176bcd20f8f3637fb4))
- _(search)_ Add Tantivy schema, versioned index, and document mapping - ([cfa1518](https://github.com/szinn/MailKeep/commit/cfa1518e7896bc503d531d7ca5c6f6f208dd50ee))

### Testing

- _(search)_ End-to-end integration coverage + schema-rebuild fix - ([c2c29e1](https://github.com/szinn/MailKeep/commit/c2c29e1bb802bfdcc5ee5b992323196bf94e0737))

## [0.1.5](https://github.com/szinn/MailKeep/compare/v0.1.4..v0.1.5) - 2026-07-04

### Features

- _(frontend)_ Clear account selection from the Home button - ([0c2ce5c](https://github.com/szinn/MailKeep/commit/0c2ce5c1c73bb1dc5a270193a0227288da06e1c5))
- _(frontend)_ Select account to show its message list - ([c14e89a](https://github.com/szinn/MailKeep/commit/c14e89a3272834ff008186705cd43ea35d84e60a))
- _(frontend)_ Add MessageList load-more component - ([d3b06e9](https://github.com/szinn/MailKeep/commit/d3b06e97284d654b1120c76dc1d37a15378e4cc3))
- _(frontend)_ Add list_messages server fn with ownership gate - ([033a25f](https://github.com/szinn/MailKeep/commit/033a25f110ff65891b1097585d7595ced26864ee))
- _(frontend)_ Add shared MessageRowDto and MessageRow component - ([a0e6d65](https://github.com/szinn/MailKeep/commit/a0e6d65e502dc5030db3960a28960a61153028a4))

### Bug Fixes

- _(database)_ Order account message list by sent_date DESC nulls last - ([2998170](https://github.com/szinn/MailKeep/commit/2998170b670ebe12d78623b9fd3d6420db744e70))
- _(frontend)_ Clear stale selection when the selected account disappears - ([901a330](https://github.com/szinn/MailKeep/commit/901a3307360c535dcb4f032c443bcb7e66054557))

## [0.1.4](https://github.com/szinn/MailKeep/compare/v0.1.3..v0.1.4) - 2026-07-03

### Features

- _(core)_ FolderService::last_synced_by_account wrapper - ([a9b820b](https://github.com/szinn/MailKeep/commit/a9b820bc43179193781628b7aa1b194785107bcc))
- _(core,database)_ Add archive stats domain + StatsRepository adapter - ([b795f6c](https://github.com/szinn/MailKeep/commit/b795f6c8209b3dcfe1c71b417b1a710a35fe4ece))
- _(database)_ Grouped query for max folder last-synced per account - ([7db1843](https://github.com/szinn/MailKeep/commit/7db18436e1c918d4101de9713debdc3bc1ff9b96))
- _(frontend)_ Render global archive stats in HomePage right panel - ([dbc6876](https://github.com/szinn/MailKeep/commit/dbc687617d7c04b8e4550e2fc82d69344f278334))
- _(frontend)_ Add archive_stats server fn + ArchiveStatsDto - ([cbc5d76](https://github.com/szinn/MailKeep/commit/cbc5d7603285426e20c0d22eaf0591d13989d1b5))

### Bug Fixes

- _(frontend)_ Show account last-synced derived from folders - ([9a75a19](https://github.com/szinn/MailKeep/commit/9a75a19698b50687a891190fa2970ce5a9248615))

### Refactor

- _(core,imap)_ Show account token/name in logs - ([d70a941](https://github.com/szinn/MailKeep/commit/d70a9419cacbfd43b3d0320afd248041dd74585a))

## [0.1.3](https://github.com/szinn/MailKeep/compare/v0.1.2..v0.1.3) - 2026-07-02

### Bug Fixes

- _(imap)_ Fetch bodies with BODY.PEEK[] so sync doesn't mark mail read - ([f681b1b](https://github.com/szinn/MailKeep/commit/f681b1bfd71511611d717e8ab72cc8c5b26ea433))

### Refactor

- _(core,imap)_ Show account token/name/email in logs - ([55643ac](https://github.com/szinn/MailKeep/commit/55643ac64b5c3c0fcb6a9fa8381dd90960f99ad6))

## [0.1.2](https://github.com/szinn/MailKeep/compare/v0.1.1..v0.1.2) - 2026-06-28

### Features

- _(core)_ Log job completion with duration and QUIET split - ([a0c0544](https://github.com/szinn/MailKeep/commit/a0c05442a7b9470b1f1032fac2292d7bbc409287))
- _(core)_ Log sync stop and reconcile teardown at INFO - ([106bcf6](https://github.com/szinn/MailKeep/commit/106bcf647f00a124b03c1c9d36eea73f9a38f1e4))
- _(core)_ Log account status transitions and lifecycle at INFO - ([266d6d4](https://github.com/szinn/MailKeep/commit/266d6d451af370e3c221fc4b33cd79cb9ada62f3))
- _(frontend)_ Remove redundant account-list Refresh button - ([e757377](https://github.com/szinn/MailKeep/commit/e75737719a8a501afbafbb51443f96bd9027b38a))
- _(imap)_ Per-folder-per-pass sync summary at INFO - ([24e3fe3](https://github.com/szinn/MailKeep/commit/24e3fe3af6880e9cf9144f9c32679b317f59f56f))

## [0.1.1] - 2026-06-28

### Features

- _(cli)_ Wire ImapSubsystem, poll-interval config, 10s shutdown - ([4584627](https://github.com/szinn/MailKeep/commit/458462711b1f52347286ece4a2b21407247e4ea3))
- _(cli)_ Add --verbose to imap command (dump raw LIST entries) - ([d362732](https://github.com/szinn/MailKeep/commit/d3627322e470745802753c418e42e12cf0050fac))
- _(cli)_ Add 'imap' command to inspect a server's folders - ([7e43e3a](https://github.com/szinn/MailKeep/commit/7e43e3a29a1f8a4633ad661b2a350aca50de57e6))
- _(core)_ Publish AccountsChanged on account mutations - ([f8752ef](https://github.com/szinn/MailKeep/commit/f8752ef097552a8207d459a6f72ecc5711234df2))
- _(core)_ Add EventService broadcast bus - ([7a69443](https://github.com/szinn/MailKeep/commit/7a694436d1200cfe6a022737a7e2b02b17d77c78))
- _(core)_ Add ImapPort::tracked_accounts accessor - ([c3d72c6](https://github.com/szinn/MailKeep/commit/c3d72c60dc67408d53f1d1f099e16a24f0050bb5))
- _(core)_ Surface IMAP hierarchy delimiter on RemoteFolder - ([fed02c8](https://github.com/szinn/MailKeep/commit/fed02c88b781c9a7a9cb27e04eff5d21413014ca))
- _(core)_ Implement ImapAccountService lifecycle + status reconciliation - ([a642ff0](https://github.com/szinn/MailKeep/commit/a642ff01d1ecd12ecd733720bef8b91912d8f88a))
- _(core)_ Wire mk-imap adapter into mailkeep startup - ([91c3fb7](https://github.com/szinn/MailKeep/commit/91c3fb702208da4e197546aa0d9b8a3cb7b00354))
- _(core)_ Wire imap_port_factory into ExternalServices and CoreServices - ([e121319](https://github.com/szinn/MailKeep/commit/e121319cf4b154b78046a04a1cfb7d46b46cbb93))
- _(core)_ Add ImapAccountServiceImpl forwarding impl - ([cb17c96](https://github.com/szinn/MailKeep/commit/cb17c96008c52c44908ad7a284bd350c6cf5f102))
- _(core)_ Add imap port types, traits, and special-use mapping - ([1dbf678](https://github.com/szinn/MailKeep/commit/1dbf678139c2f93ecfbc7a121be54695bd9e6f5c))
- _(core)_ Fail jobs terminally on non-transient handler errors - ([c097683](https://github.com/szinn/MailKeep/commit/c0976839efb09d34b4a5f089aff943cadd1ed50e))
- _(core)_ Add ingest service and ParseMessageJob - ([7e24a7b](https://github.com/szinn/MailKeep/commit/7e24a7bb57bcec5e93f03227b3aea87036c5df02))
- _(core)_ JobService enqueue returns JobId - ([08ff833](https://github.com/szinn/MailKeep/commit/08ff8335f507dc6fb71c9b30d93f5deaf5693381))
- _(core)_ Add ContentHash serde and PRIORITY_INGEST constant - ([984e9d1](https://github.com/szinn/MailKeep/commit/984e9d1b5363c165b7701748e0efbd45d9349652))
- _(core)_ Implement MessageServiceImpl::record_parsed_message - ([276417b](https://github.com/szinn/MailKeep/commit/276417be656ffd0584e47f29ad2feab724826078))
- _(core)_ Implement FolderServiceImpl methods - ([765739c](https://github.com/szinn/MailKeep/commit/765739c2adb61b3020808ad29c22e206e8742dd5))
- _(core)_ Add folder domain module, adapter, and schema - ([af1590c](https://github.com/szinn/MailKeep/commit/af1590c62a76bef6d525090ca39b2a6cbf5beb83))
- _(core)_ Wire AccountService into CoreServices - ([1b1c000](https://github.com/szinn/MailKeep/commit/1b1c000d3bec01fd0b22a50167b630d794a29587))
- _(core)_ Add AccountService with envelope encryption - ([bf80c9c](https://github.com/szinn/MailKeep/commit/bf80c9c67ab338bc6f4f68d0cadf227b6308e330))
- _(core)_ Add AccountRepository port trait - ([bdc40f5](https://github.com/szinn/MailKeep/commit/bdc40f50088c6ff311f4907143a2c484c4e37c04))
- _(core)_ Finalise core::imap value types - ([e26682a](https://github.com/szinn/MailKeep/commit/e26682ad85b2412a7d9d8a681de1cb78320bbfb1))
- _(core)_ Add Account model with encrypted-credentials envelope - ([54ebae1](https://github.com/szinn/MailKeep/commit/54ebae10bc9b669e2afbfeed8b71cebe146247bc))
- _(core)_ JobWorker subscribes to wake notify (MK-16 part 2) - ([bd4954b](https://github.com/szinn/MailKeep/commit/bd4954b7521398c4448aafa54aa20a0546aafc18))
- _(core)_ JobService fires wake notify after enqueue commit (MK-16 part 1) - ([b8e985f](https://github.com/szinn/MailKeep/commit/b8e985fbcb90f5c414d2566f6af7e2cbc561d6e2))
- _(core)_ JobWorker subsystem with concurrency from config - ([f6bd539](https://github.com/szinn/MailKeep/commit/f6bd53990fb7c6cda5ad4a04d754c96d7433e6b1))
- _(core)_ Wire job_service into CoreServices via ExternalServices - ([a67df3c](https://github.com/szinn/MailKeep/commit/a67df3c6716da323c5128fa23732ea19029c8a79))
- _(core)_ Add JobService trait, impl, and handler registry - ([118f172](https://github.com/szinn/MailKeep/commit/118f1721d596d9bddfc1b7d53be277a38b5d9bce))
- _(core)_ Add JobRepository port + RepositoryService accessor - ([5bfa82c](https://github.com/szinn/MailKeep/commit/5bfa82c00717216f14f9bc6639a0417036135aec))
- _(core)_ Add jobs module skeleton with Job, JobStatus, JobHandler - ([2417529](https://github.com/szinn/MailKeep/commit/241752956dfd6e8b3072b5bd5b7e0639446d0198))
- _(core)_ Wire cipher + storage through CoreServices and main.rs - ([fb2871d](https://github.com/szinn/MailKeep/commit/fb2871dbf96aee19da113c834261533fcc5c972f))
- _(core)_ Add storage trait defs + Error::BlobNotFound - ([b95ffb8](https://github.com/szinn/MailKeep/commit/b95ffb86981135818ae8e335100f8934055fe671))
- _(core)_ Add crypto module with HKDF master key + ChaCha20-Poly1305 AEAD - ([fc3e06d](https://github.com/szinn/MailKeep/commit/fc3e06d455d8c469b7d70881b470755aa25a6534))
- _(core)_ Add account module stub with AccountId/AccountToken aliases - ([8fb8046](https://github.com/szinn/MailKeep/commit/8fb8046a9c64b1e17c99b8d21a0eda51f3fdf87b))
- _(core)_ Add ContentHash type for content-addressed storage - ([7cecad9](https://github.com/szinn/MailKeep/commit/7cecad904308ad87bec1325b681eac96057e87e2))
- _(core,database)_ Add message domain — models, traits, schema, adapters - ([fb7f56a](https://github.com/szinn/MailKeep/commit/fb7f56a4287131c9bae89739a9195d9a2b7cefd0))
- _(database)_ Create accounts table migration and entity - ([faddcec](https://github.com/szinn/MailKeep/commit/faddcec32678596b076da7d8a83ada4d6f6a3396))
- _(database)_ SeaORM jobs entity + migration + JobRepositoryAdapter - ([57f8b23](https://github.com/szinn/MailKeep/commit/57f8b23ddac1ea79d8284dcbdc76081603a2dbe2))
- _(database,core)_ Add AccountRepositoryAdapter and wire RepositoryService - ([0589bae](https://github.com/szinn/MailKeep/commit/0589baebf6042839f0578a6ecd473854d9124d00))
- _(frontend)_ Live account-status via SSE EventSource - ([52eaf2d](https://github.com/szinn/MailKeep/commit/52eaf2ddfd88a733105feca004d407c7715c5745))
- _(frontend)_ Add auth-gated SSE events endpoint - ([3efddf1](https://github.com/szinn/MailKeep/commit/3efddf12d8210bd8899afb3e12fdc87777662146))
- _(frontend)_ Compact account row with glyph status indicator - ([fee0f62](https://github.com/szinn/MailKeep/commit/fee0f622a71cecaca8451dd8647214275ad06903))
- _(frontend)_ MK-9 edit-folders modal + folder server fns - ([030a891](https://github.com/szinn/MailKeep/commit/030a89170f06e3b49dc548e9afb29f1f84fb7baf))
- _(frontend)_ MK-9 delete account with confirm modal - ([d733ab2](https://github.com/szinn/MailKeep/commit/d733ab2a61ddc1a6513203ba89fedde4dc247289))
- _(frontend)_ MK-9 enable/disable account via kebab menu - ([18ec405](https://github.com/szinn/MailKeep/commit/18ec405b816850e5be7ab1b6e1c4d5b895c2247b))
- _(frontend)_ MK-9 account list status badges + refresh + empty state - ([e50ae2d](https://github.com/szinn/MailKeep/commit/e50ae2dbd9318be22e84fadbb8672483d7777395))
- _(frontend)_ MK-9 account/folder DTOs + display helpers - ([8abead9](https://github.com/szinn/MailKeep/commit/8abead9a6a3fd64fbefe4e2f33108ee7a9b2dd38))
- _(frontend)_ Add home icon to nav bar - ([5d69268](https://github.com/szinn/MailKeep/commit/5d692687cbe21ad8d504e75e13cf5d5e9e2fdb73))
- _(frontend)_ Show total folder count in add-account picker header - ([fec5e7b](https://github.com/szinn/MailKeep/commit/fec5e7b70f62be97043eaa82248f958396413119))
- _(frontend)_ Home shell with account list and add button - ([e4fe725](https://github.com/szinn/MailKeep/commit/e4fe7253fd0bd62dc57a16954a24b9fe978551e6))
- _(frontend)_ Assemble account-add wizard page and route - ([23f43cb](https://github.com/szinn/MailKeep/commit/23f43cbac0f3222496f6573852f906a0701795df))
- _(frontend)_ Add folder picker tree component - ([571e1f9](https://github.com/szinn/MailKeep/commit/571e1f9380f6b1bbb3ed21b64e29a4128d863756))
- _(frontend)_ Add account connection form component - ([43620db](https://github.com/szinn/MailKeep/commit/43620db2d8e2376425720448bdb148a46bf413c7))
- _(frontend)_ Add tri-state folder-tree selection model - ([7c0a995](https://github.com/szinn/MailKeep/commit/7c0a99503c572d14827f1de8787748de38e2cf0b))
- _(frontend)_ Add create-and-start and list-accounts server functions - ([2936543](https://github.com/szinn/MailKeep/commit/2936543cfb0510969931b7c9d3b4a0febc028ee9))
- _(frontend)_ Add IMAP probe server functions for account add - ([8f63541](https://github.com/szinn/MailKeep/commit/8f63541e00449c4e86df080c3c0cc1bd29cbf54d))
- _(frontend)_ Add account-add DTOs and core mapping helpers - ([fbea4d0](https://github.com/szinn/MailKeep/commit/fbea4d0f330c603b44264b3d28bd81e20b9bf636))
- _(imap)_ UIDVALIDITY rollover resets cursor and drops stale locations - ([87c26eb](https://github.com/szinn/MailKeep/commit/87c26eb54d02ebf0b6b2cdd887ed193c10f27dee))
- _(imap)_ IDLE connection with EXISTS handling and backoff reconnect - ([990c2ac](https://github.com/szinn/MailKeep/commit/990c2acd65d15ac906912c55dd02cc25cfd14edb))
- _(imap)_ Poll task syncing non-idle folders on an interval - ([24d42c1](https://github.com/szinn/MailKeep/commit/24d42c1f49191deafd5adf67b802a27a31b1cf2e))
- _(imap)_ Per-account sync task scaffold with batched fetch + checkpoint - ([bb70d4d](https://github.com/szinn/MailKeep/commit/bb70d4dc4d66dd07b5146c98e9d59d6a7912533a))
- _(imap)_ Add IMAP adapter with test_connection and list_folders - ([ca72816](https://github.com/szinn/MailKeep/commit/ca728166d76777f6d5711be7cfb28142b2e3c3ec))
- _(parser)_ Wire handler registration and add end-to-end ingest tests - ([137955f](https://github.com/szinn/MailKeep/commit/137955f5568e2f03feb5ea5a794544a8d562c768))
- _(parser)_ Add ParseMessageHandler and register_handlers - ([ab242c6](https://github.com/szinn/MailKeep/commit/ab242c6f0c4e4e3476046b81a4093bf48186bc81))
- _(parser)_ Add mail-parser pure parsing layer - ([9f8bf5e](https://github.com/szinn/MailKeep/commit/9f8bf5ee2cd86923e0114126652fc292cb402faa))
- _(storage)_ Add mk-storage filesystem adapter crate - ([51c7653](https://github.com/szinn/MailKeep/commit/51c7653cada9a468f49bd905de11ce28059ec6ff))

### Bug Fixes

- _(core)_ Stop_all/reconcile cover tracked-set union - ([4bc87c0](https://github.com/szinn/MailKeep/commit/4bc87c008ee83fe600d78b0b135516ebefecb736))
- _(core)_ Treat SQLite busy/locked as transient so contention can't crash the worker - ([7968af7](https://github.com/szinn/MailKeep/commit/7968af7515f8e68cf6c8ff64b01069672336d16f))
- _(core)_ Deserialize credentials enum in start_one before IMAP login - ([bc88f77](https://github.com/szinn/MailKeep/commit/bc88f77a99013076254eec78a96c8677d8333925))
- _(database)_ Key message identity on content hash, not Message-ID - ([ec81a9d](https://github.com/szinn/MailKeep/commit/ec81a9de9fe540b8024740431affede68b25c9a0))
- _(database)_ Serialize SQLite access through a single pooled connection - ([e30a3ff](https://github.com/szinn/MailKeep/commit/e30a3ff8d6cbd9dc8deacc6420624c3872644842))
- _(frontend)_ Guard change_initial_password on pending forced change - ([d92185d](https://github.com/szinn/MailKeep/commit/d92185db7b30b32f98dfc2d56c1b5c06b7b0c7c9))
- _(frontend)_ Emit anti-flash script once at root, not per-navigation - ([c7e5280](https://github.com/szinn/MailKeep/commit/c7e528042d67d4a3ec49e0272f7422c979d60d1b))
- _(frontend)_ Stop spurious 'connection details changed' after probe - ([1564437](https://github.com/szinn/MailKeep/commit/15644379f725292307e6badef9e1a02c343ebb6d))

### Refactor

- _(core)_ Drain stop_all concurrently to stay within shutdown budget - ([e143701](https://github.com/szinn/MailKeep/commit/e143701ae7b857f5316d28ca1f16adb3977ddc90))
- _(core)_ JobWorker loop respects shutdown and skips inter-job pause (MK-13, MK-17) - ([8da1fa3](https://github.com/szinn/MailKeep/commit/8da1fa35bf70dbdb6606e2ebbdb24501b8bf1248))
- _(core)_ Expose CoreSubsystem; jobs becomes internal child - ([d1eb2f2](https://github.com/szinn/MailKeep/commit/d1eb2f2f39515fa25f736674f454ef6972139be4))
- _(core)_ Hide MasterKey from public crypto API - ([b786bd2](https://github.com/szinn/MailKeep/commit/b786bd2d176a1fc8b3600552567645d90d7444fb))

### Stying

- _(core)_ Resolve clippy lints in imap service (unused_result_ok, manual_let_else, redundant imports) - ([bff4803](https://github.com/szinn/MailKeep/commit/bff48033604b1bf6cf999dab4406e033c599a3c1))

### Testing

- _(core)_ Tighten jobs service test coverage (MK-10, MK-11) - ([c4ca463](https://github.com/szinn/MailKeep/commit/c4ca46327cf27497f812c4dca70a49f508b82635))
- _(database)_ Tighten JobRepository adapter test assertions (MK-12) - ([660499b](https://github.com/szinn/MailKeep/commit/660499bc285dbd77d4a4fb98f50f0d0d8cb3165f))
- _(frontend)_ MK-9 account-lifecycle greenmail integration tests - ([409bef2](https://github.com/szinn/MailKeep/commit/409bef2695fd403422482f919aa98309947787ba))
- _(frontend)_ Greenmail e2e for account add + first sync (shared greenmail harness) - ([c959986](https://github.com/szinn/MailKeep/commit/c959986770c051a262082a762c47cc40ab6ea982))
- _(imap)_ Greenmail integration tests for sync, IDLE, rollover, shutdown - ([a93ae4b](https://github.com/szinn/MailKeep/commit/a93ae4b323f4c1c6eecdef751ebfb28301ac4f24))
- _(imap)_ Self-manage greenmail via testcontainers - ([4a441fe](https://github.com/szinn/MailKeep/commit/4a441fe0776521db91e419b297e8f31ed17c1ab1))
- _(imap)_ Move greenmail integration tests to integration-tests crate - ([34cfa63](https://github.com/szinn/MailKeep/commit/34cfa63d1de4a3a572631eac5c226811a6ec3d1e))
- _(imap)_ Add gated greenmail integration tests - ([9675752](https://github.com/szinn/MailKeep/commit/96757522df098ca97f65bbc1d8c9f0bdf51ebb63))
- _(integration)_ MK-4 folder + message cascade and UIDVALIDITY tests - ([e150935](https://github.com/szinn/MailKeep/commit/e1509356bccf2514924cea52604b501c414b28e9))
- _(integration-tests)_ MK-2 acceptance tests for jobs subsystem - ([ce784b1](https://github.com/szinn/MailKeep/commit/ce784b1f2f7a2074e8006aeb4c489d6f5d904890))
- _(parser)_ Move fixtures out of tests/ into crate-level fixtures/ - ([7c8ff42](https://github.com/szinn/MailKeep/commit/7c8ff421e82b637d64bbdf0a6c4a22d0b62abbda))
- _(storage)_ Inline filesystem tests into the storage crate - ([4e8f6e3](https://github.com/szinn/MailKeep/commit/4e8f6e3849e756b352282d571f627edb151a02d1))

### Miscellaneous Tasks

- _(frontend)_ Resolve clippy warnings - ([eb2dfd3](https://github.com/szinn/MailKeep/commit/eb2dfd34011e6fde310e34444809e78bbe9714c1))
- Resolve non-frontend clippy warnings - ([da66de9](https://github.com/szinn/MailKeep/commit/da66de9ddb128184c7921df6fd0a237d68ccb839))
