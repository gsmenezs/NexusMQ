# Historical benchmark evidence

Raw historical JSON files remain byte-for-byte available in the original Git tags and in the external backup made during the identity cutover. They are not relabeled as new measurements.

| Historical artifact (display name only) | SHA-256 |
|---|---|
| `benchmarks/alpha.2.1/fio/fio-splav-1.json` | `cc0f0966684a7fb7f51ad7e1cbeb180fb129e67381eb12bfc108577b56959fd7` |
| `benchmarks/alpha.2.1/fio/fio-splav-2.json` | `56bcb0e452b25e29cd69d8ecfc4489ca4da01f803affab9facd3deeeacb8d5fb` |
| `benchmarks/alpha.2.1/fio/fio-splav-3.json` | `302c1c39b8071dfa71ed61a69af0edd3ba1abbbde21e1913ecc52ff88ba3b635` |
| `benchmarks/alpha.2.1/splavbench/splavbench-alpha2-group-commit-0us.json` | `e649da2b05f10917063859671d6ab6f441dce64a5bc2ff786f50935b6e533e10` |
| `benchmarks/alpha.2.1/splavbench/splavbench-alpha2-group-commit-1ms.json` | `cc66c56f8708dc575ecf3be79a4c83462b7d2af37f1d69bf14f0b39f8b5bf688` |
| `benchmarks/alpha.2.1/splavbench/splavbench-alpha2-group-commit.json` | `f070ac53f4d14d1628d0de28485f3b1bfd6ba112ecd396f4bbfecfc0748a4494` |
| `benchmarks/alpha.2.1/splavbench/splavbench-alpha2-no-batching.json` | `9e05e01dc8e785e3555f1db26067acb22a18ffe081bb65827479d0b6b6340d73` |
| `benchmarks/alpha.2.1/splavbench/splavbench-alpha2-repeat-1.json` | `3fb974960773411f8e1de37c8737cdd6e619d769dd3ec953d697ee27906eb62b` |
| `benchmarks/alpha.2.1/splavbench/splavbench-alpha2-repeat-2.json` | `57cddc4050be83afd3531d9acd995297ae7158585e487823767a3e42706ed62d` |
| `benchmarks/alpha.2.1/splavbench/splavbench-alpha2-repeat-3.json` | `eafbe1c7212adbecc10cddd56e7e72372dae43feb7879de8daf057eb8bab6a4d` |
| `benchmarks/alpha.2.1/splavbench/splavbench-alpha2-scalability.json` | `78a3a2ad81e9d22e1f4795177deaabb48fe35dc42ddb961899389d378082a6e2` |
| `benchmarks/alpha.2.2/baseline.json` | `ac6dfb88b90972cacfe47faa7b277f4737f1f25b9fc9d479fe056f4670f840f8` |
| `benchmarks/alpha.2.2/comparison-new.json` | `4c9f1bfc4bbeb8d242b1958b27fd4a3dcdf9b5f626f26e265e213a2172668bf2` |
| `benchmarks/alpha.2.2/comparison-old.json` | `a4c2bc32ab657873da5a4d103d3d2addbb2d193047e1746175243b33281b3f87` |
| `benchmarks/alpha.2.3/comparison-new.json` | `28f8de47e6bbc59961cd89deb6d272e557d0ae9cb1815e9310273be8327f59e6` |
| `benchmarks/alpha.2.3/comparison-old.json` | `990397c3439d8eb1340f2833865e1aa6aef7e1a78dffa6d8bbabe0f819149b32` |
| `benchmarks/alpha.2.3/forced-rotation.json` | `bb60a599540943f2e558fb4bc983114fe2209aadb0e9b22dcfcc2be16bbd8392` |
| `benchmarks/alpha.2.3/volume-100k.json` | `91ca61f0b08a90d1cffe8b330d109907cace854cb173585b5e8e44c4b96c15ca` |
| `benchmarks/alpha.2.3/volume-50k.json` | `965300ffc0993221215ba385059dbbc9281dc9c8c289e7a5523a269069816581` |
| `benchmarks/alpha.2.4/batching/a1-old-1k.json` | `285f28f27ca7ae43dd00ff584f77645cb3e1f97e4274ade4b1e360439b1c6d59` |
| `benchmarks/alpha.2.4/batching/a2-new-1k.json` | `a253318d10e0740e0f08676d7d5c7eb39ea0bfa9fb2013ccc9ce568b7ee56323` |
| `benchmarks/alpha.2.4/batching/b1-old-16k.json` | `cf8b92b8f04ab20e8568904674c32d0d6d8dd7d8726092bd35baa4a24f5e6df0` |
| `benchmarks/alpha.2.4/batching/b2-new-16k.json` | `70a756c1ad734c5f15f30ab6b2acc3620fe4aaac51b68c9e5f7788d54fb4dc60` |
| `benchmarks/alpha.2.4/batching/b3-new-16k-budget32k.json` | `2307c30574aa0d765d988035a7aab4a5ff72f6d1df0e04f016df69a2d3565177` |
| `benchmarks/alpha.2.4/batching/c1-old-64k.json` | `8fa4261ea3cee55458399494b4b1ad696cc82511c582dcbfe71ee8dbd26af5eb` |
| `benchmarks/alpha.2.4/batching/c2-new-64k.json` | `97d9028071e5fb4bce3b02424c1624ab21c11ebdf180878d93797292ebcc0d32` |
| `benchmarks/alpha.2.4/batching/d1-forced-byte-closure.json` | `c3afb9c27e51c687cdac9694b8bce55d58d44c5f01deafbd10b7bbf5536d30e8` |
| `benchmarks/alpha.2.4/batching/tuning/default-64k.json` | `036ea9240d9d43022e7f88aac6fd34f40bd2d93ce8ce09a13f03d4dc7254f764` |
| `benchmarks/alpha.2.4/batching/tuning/new-64k-1048576.json` | `7f52be144d2fa2146ed32fb2f62db127927199655e9dcae13a3486b4f6b92b5c` |
| `benchmarks/alpha.2.4/batching/tuning/new-64k-2097152.json` | `75a4eb58590450cbb15ae314ec1a13d3e357ac37a3791d9b9f62d17fb4cf81e3` |
| `benchmarks/alpha.2.4/batching/tuning/new-64k-524288.json` | `0fd353edf50ce68744ce24d47bf181bc24235d128f2114e32a866c92758dae60` |
| `benchmarks/alpha.2.4/batching/tuning/old-64k-final.json` | `9ec193d4e26f36abcf3fa2d450d1329ad63784b2e095e12a1952253ee30ca8f6` |
| `benchmarks/alpha.2.4/batching/tuning/old-64k.json` | `a63f3e6afb5bcd899e0c35fb8c60235488965d19655c6d19c0ca95e30ad1672b` |
| `benchmarks/alpha.2.4/codec/new-1.json` | `b5b113ff2d9588fda7c8a158c66ae4df39ec5a404b8294a3b1b0e746b047374f` |
| `benchmarks/alpha.2.4/codec/new-2.json` | `7c13e6c0a12484efeaf34f68bf0214129d3aa1525461da94fc67d27072012f86` |
| `benchmarks/alpha.2.4/codec/new-3.json` | `66e92ac657fe71c05290ed5e0c8c5a131979d6354e5cf07d8938bbfd2cab5760` |
| `benchmarks/alpha.2.4/codec/old-1.json` | `b115c9fb76af764436a5246f0d8f4071a8e49920a0fdd432875ed71102fc1d1f` |
| `benchmarks/alpha.2.4/codec/old-2.json` | `dcdcb44139736197135f4cec0ccb4b3c1f81e653174f682e84ca19ea03cabb28` |
| `benchmarks/alpha.2.4/codec/old-3.json` | `753cb414d6537d048e9476f1aa83f1fbc84d70bb30e0a4fe332ff312d9c7c471` |
| `benchmarks/alpha.2.4/integrated/publish-ab.json` | `e113b956343fdf2074076115c11da59c0b6362e2a5c335a1b373e208047c2dc6` |
| `benchmarks/alpha.2.4/integrated/volume-100k.json` | `fb491f0da1650e950a830ed11bf0073e5dc8934a8be2a6492d569dfe1d98a1e2` |
| `benchmarks/alpha.2.4/watermarks/new-1.json` | `9e059cead08aaa18973d181be298f9f23729db253dfc5c8a31892c2ae5a43949` |
| `benchmarks/alpha.2.4/watermarks/new-2.json` | `610784a5f2178730f629ede9c065a0905e355210087195ed9dc3bcae2284a834` |
| `benchmarks/alpha.2.4/watermarks/new-3.json` | `32a0e59e8d37873a577409b8cfcc476dd0eb2afd8846de106379c935e13d127e` |
| `benchmarks/alpha.2.4/watermarks/new-64k.json` | `afb2e50c3703d35a132578a23294f904b44632071d0b9e319536287fbb3f735d` |
| `benchmarks/alpha.2.4/watermarks/new-forced-rotation.json` | `7add7ce976de8337c413abe4de2a6dd842faba76a99944ce1b983b80075b9a12` |
| `benchmarks/alpha.2.4/watermarks/old-1.json` | `9143782ec244b82ac4019a41bd0cd7a20f4ffa6eb78ef9348c00e44938afc29b` |
| `benchmarks/alpha.2.4/watermarks/old-2.json` | `1ccec01d4226ce2714daedd8c47d8b2eab59fe4eae99db3e4324217ccf9c977b` |
| `benchmarks/alpha.2.4/watermarks/old-3.json` | `e94c38578e3db8a83b7107732c7c4ad675e0a9c88f3eb81e9a50f5668e56efb2` |
| `benchmarks/alpha.2.4/watermarks/old-64k.json` | `368b5ed8694c5cc27ef63fcc0f13c812196638065697f7d0751882a74e6decc7` |
| `splavbench-baseline.json` | `2a2af6ef6f665cf9afc47c6b3498e21ef6acd12023b25f6e73ea3c86a10a5050` |
